'use strict';
const test=require('node:test');
const assert=require('node:assert/strict');
const {renderVerifiedBundle}=require('../packages/max/sketch/BrowserRenderer');
const {validateRenderProfileV1,createRenderJobV1}=require('../packages/max/sketch/RenderContracts');
const {createSketchArtifactManifestV1,validateSketchArtifactManifestV1,sha256}=require('../packages/max/sketch/ArtifactManifest');
const {runRenderJob,getViewportEvidence}=require('../packages/max/sketch/RenderPipeline');

test('offline browser renders real desktop, tablet and mobile evidence with honest findings',{
  skip:process.env.SKETCH_TEST_OFFLINE_CONTAINER!=='1' && 'requires an isolated offline container',timeout:90000,
},async()=>{
  const puppeteer=require('puppeteer');
  const profile=validateRenderProfileV1({schemaVersion:'sketch.render.profile.v1',profileId:'fixture-1',
    allowedViewports:['desktop','tablet','mobile'],navigationTimeoutMs:10000,jobTimeoutMs:60000,
    maxSourceBytes:200000,maxPages:2,maxScreenshotBytes:5000000,fixtureOnly:true});
  const sourceBytes=Buffer.from(JSON.stringify({schemaVersion:'sketch.render.source.v1',pages:[
    {path:'/',html:`<!doctype html><html lang="en"><head><title>Fixture</title></head><body>
      <h1>Fixture site</h1><a href="/about">About</a><button id="toggle">Toggle</button>
      <form action="https://forbidden.example/submit"><label for="email">Email</label><input id="email" type="email" required value="a@example.com"><button>Submit</button></form>
      <img src="https://forbidden.example/tracker.png" alt="fixture image">
      <script>document.getElementById('toggle').onclick=()=>{document.body.dataset.toggled='yes'};
      fetch('https://forbidden.example/api').catch(()=>{});</script></body></html>`},
    {path:'/about',html:'<!doctype html><html lang="en"><head><title>About</title></head><body><h1>About</h1><a href="/">Home</a></body></html>'},
  ]}));
  const runtime={isolation:{mode:'isolated_offline_container',networkDisabled:true,filesystemReadOnly:true,noTenantSecrets:true},
    launchBrowser:()=>puppeteer.launch({headless:true,executablePath:process.env.SKETCH_TEST_CHROME_PATH,
      args:['--no-sandbox','--disable-setuid-sandbox','--disable-background-networking'],pipe:true})};
  const result=await renderVerifiedBundle({sourceBytes,profile,runtime});
  assert.deepEqual(result.shots.map(x=>x.viewport),['desktop','tablet','mobile']);
  for(const shot of result.shots) assert.equal(shot.bytes.subarray(0,8).toString('hex'),'89504e470d0a1a0a');
  assert.ok(result.browserVersion.includes('Chrome'));
  assert.ok(result.networkBlockedCount>=3);
  assert.ok(result.formsSimulated>=1);
  assert.ok(result.findings.some(x=>x.criterion==='broken_assets'&&x.verdict==='fail'));
  assert.ok(result.findings.some(x=>x.criterion==='form_submission'&&x.verdict==='indeterminate'&&x.simulated));
  assert.ok(result.findings.some(x=>x.criterion==='internal_navigation'&&x.verdict==='pass'));

  // Exercise the completed artifact/read-back path with the actual browser
  // output. Phase 2's PostgreSQL transaction behavior has its own isolated gate.
  const sourceRef={blobId:'source-blob',sha256:sha256(sourceBytes),bytes:sourceBytes.length,mimeType:'application/json'};
  const sourceManifest=createSketchArtifactManifestV1({artifactId:'source-artifact',kind:'source_bundle',tenantId:'tenant-1',
    objectiveId:'objective-1',taskId:'task-1',delegationId:'delegation-1',siteId:'site-1',revisionId:'rev-1',
    parentArtifactId:null,blob:sourceRef,createdAt:'2026-12-09T00:00:00.000Z'});
  const artifacts=new Map([['source-artifact',{manifest:sourceManifest,bytes:sourceBytes}]]);
  const staged=new Map(); const events=new Map();let launches=0;
  const store={
    tx:async fn=>fn({query:async(sql,args)=>{
      if(sql.includes('INSERT INTO sketch_artifact_events')) {if(!events.has(args[3]))events.set(args[3],JSON.parse(args[4]));return {rows:[]};}
      if(sql.includes('SELECT detail FROM sketch_artifact_events')) return {rows:[{detail:events.get(args[2])}]};
      throw new Error(`Unexpected fixture query: ${sql}`);
    }}),
    assertFence:async()=>{},
    getArtifact:async(_auth,{artifactId})=>{
      const item=artifacts.get(artifactId);if(!item){const e=new Error('missing');e.code='sketch_artifact_missing';throw e;}
      validateSketchArtifactManifestV1(item.manifest);
      if(sha256(item.bytes)!==item.manifest.blob.sha256)throw new Error('content mismatch');
      return item;
    },
    stageBlob:async(_auth,{blobId,bytes,mimeType})=>{const ref={blobId,sha256:sha256(bytes),bytes:bytes.length,mimeType};
      staged.set(blobId,{bytes,ref});return ref;},
    commitArtifact:async(_auth,{manifest})=>{const item=staged.get(manifest.blob.blobId);
      assert.equal(sha256(item.bytes),manifest.blob.sha256);
      artifacts.set(manifest.artifactId,{manifest,bytes:item.bytes});return manifest;},
  };
  const job=createRenderJobV1({jobId:'job-1',tenantId:'tenant-1',objectiveId:'objective-1',taskId:'task-1',
    delegationId:'delegation-1',siteId:'site-1',sourceRevisionId:'rev-1',sourceArtifactId:'source-artifact',
    sourceManifestHash:sourceManifest.manifestHash,sourceContentHash:sourceRef.sha256,profileId:'fixture-1',
    fenceEpoch:1,logicalKey:'render-1',createdAt:'2026-12-09T00:00:00.000Z',deadlineAt:'2030-01-01T00:00:00.000Z'});
  const auth={authenticated:true,tenantId:'tenant-1',objectiveId:'objective-1',canRender:true,canWrite:true};
  const pipelineRuntime={...runtime,profileRegistry:new Map([['fixture-1',{approved:true,profile}]]),
    launchBrowser:()=>{launches++;return runtime.launchBrowser();}};
  const evidence=await runRenderJob({job,auth,store,runtime:pipelineRuntime});
  assert.equal(evidence.status,'completed');assert.equal(evidence.screenshots.length,3);
  assert.equal((await runRenderJob({job,auth,store,runtime:pipelineRuntime})).replay,true);assert.equal(launches,1);
  const preview=await getViewportEvidence({store,auth,tenantId:'tenant-1',objectiveId:'objective-1',jobId:'job-1',viewport:'mobile'});
  assert.equal(preview.bytes.subarray(0,8).toString('hex'),'89504e470d0a1a0a');

  const controller=new AbortController();
  const partialRuntime={...pipelineRuntime,launchBrowser:async()=>{
    const browser=await runtime.launchBrowser();
    const createContext=browser.createBrowserContext.bind(browser);
    browser.createBrowserContext=async()=>{
      const context=await createContext();const newPage=context.newPage.bind(context);
      context.newPage=async()=>{
        const page=await newPage();const screenshot=page.screenshot.bind(page);let captures=0;
        page.screenshot=async(...args)=>{const png=await screenshot(...args);if(++captures===1)controller.abort();return png;};
        return page;
      };return context;
    };return browser;
  }};
  const partialJob=createRenderJobV1({...job,jobId:'job-partial',logicalKey:'render-partial'});
  const partial=await runRenderJob({job:partialJob,auth,store,runtime:partialRuntime,signal:controller.signal});
  assert.equal(partial.status,'partial');assert.equal(partial.screenshots.length,1);
  assert.ok(partial.findings.some(x=>x.verdict==='indeterminate'));
  assert.equal((await getViewportEvidence({store,auth,tenantId:'tenant-1',objectiveId:'objective-1',jobId:'job-partial',viewport:'mobile'})).evidence,null);
});
