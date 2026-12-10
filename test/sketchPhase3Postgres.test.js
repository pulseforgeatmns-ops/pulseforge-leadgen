'use strict';
const test=require('node:test');const assert=require('node:assert/strict');const fs=require('node:fs');const path=require('node:path');
const {Pool}=require('pg');
const {SketchArtifactStore,createMemoryPrivateBlobs}=require('../packages/max/sketch/ArtifactStore');
const {createSketchArtifactManifestV1}=require('../packages/max/sketch/ArtifactManifest');
const {createRenderJobV1}=require('../packages/max/sketch/RenderContracts');
const {runRenderJob,getViewportEvidence,getRenderStatus}=require('../packages/max/sketch/RenderPipeline');

const url=process.env.SKETCH_TEST_DATABASE_URL;
test('isolated PostgreSQL: source binding, durable admission, failure evidence and exact replay',{
  skip:!url&&'requires isolated SKETCH_TEST_DATABASE_URL',timeout:120000,
},async()=>{
  assert.ok(['127.0.0.1','localhost'].includes(new URL(url).hostname));
  const db=new Pool({connectionString:url});const blobs=createMemoryPrivateBlobs();
  const store=new SketchArtifactStore({db,privateBlobs:blobs,taskFenceReader:async()=>({tenantId:'tenant-1',
    objectiveId:'objective-1',delegationId:'delegation-1',fenceEpoch:1,active:true})});
  const auth={authenticated:true,tenantId:'tenant-1',objectiveId:'objective-1',actorId:'operator-1',canWrite:true,canRender:true};
  try {
    await db.query(fs.readFileSync(path.join(__dirname,'../migrations/2026-12-09-sketch-artifact-foundation.sql'),'utf8'));
    await store.createSite(auth,{tenantId:'tenant-1',siteId:'site-1',objectiveId:'objective-1'});
    await store.createRevision(auth,{tenantId:'tenant-1',siteId:'site-1',revisionId:'rev-1',parentRevisionId:null,
      objectiveId:'objective-1',taskId:'task-1',delegationId:'delegation-1',fenceEpoch:1,logicalKey:'source',
      inputFingerprint:'a'.repeat(64),expectedPointerVersion:0});
    const source=Buffer.from(JSON.stringify({schemaVersion:'sketch.render.source.v1',pages:[{path:'/',html:'<h1>Fixture</h1>'}]}));
    const ref=await store.stageBlob(auth,{tenantId:'tenant-1',blobId:'source-blob',bytes:source,mimeType:'application/json'});
    const manifest=createSketchArtifactManifestV1({artifactId:'source-artifact',kind:'source_bundle',tenantId:'tenant-1',
      objectiveId:'objective-1',taskId:'task-1',delegationId:'delegation-1',siteId:'site-1',revisionId:'rev-1',
      parentArtifactId:null,blob:ref,createdAt:'2026-12-09T00:00:00.000Z'});
    await store.commitArtifact(auth,{manifest,logicalKey:'source'});
    const job=createRenderJobV1({jobId:'job-1',tenantId:'tenant-1',objectiveId:'objective-1',taskId:'task-1',
      delegationId:'delegation-1',siteId:'site-1',sourceRevisionId:'rev-1',sourceArtifactId:'source-artifact',
      sourceManifestHash:manifest.manifestHash,sourceContentHash:ref.sha256,profileId:'fixture-1',fenceEpoch:1,
      logicalKey:'render-1',createdAt:'2026-12-09T00:00:00.000Z',deadlineAt:'2030-01-01T00:00:00.000Z'});
    let launches=0;
    const runtime={isolation:{mode:'isolated_offline_container',networkDisabled:true,filesystemReadOnly:true,noTenantSecrets:true},
      profileRegistry:new Map([['fixture-1',{approved:true,profile:{schemaVersion:'sketch.render.profile.v1',profileId:'fixture-1',
        allowedViewports:['desktop','tablet','mobile'],navigationTimeoutMs:3000,jobTimeoutMs:5000,
        maxSourceBytes:10000,maxPages:2,maxScreenshotBytes:1000000,fixtureOnly:true}}]]),
      launchBrowser:async()=>{launches++;throw new Error('fixture crash');}};
    await assert.rejects(runRenderJob({job,auth:{...auth,tenantId:'tenant-2'},store,runtime}),{code:'sketch_render_unauthorized'});
    const bad=createRenderJobV1({...job,jobId:'job-2',sourceContentHash:'b'.repeat(64)});
    await assert.rejects(runRenderJob({job:bad,auth,store,runtime}),{code:'sketch_render_source_binding'});
    const stale=createRenderJobV1({...job,jobId:'job-stale',logicalKey:'render-stale',fenceEpoch:2});
    await assert.rejects(runRenderJob({job:stale,auth,store,runtime}),{code:'sketch_stale_fence'});
    const result=await runRenderJob({job,auth,store,runtime});
    assert.equal(result.status,'failed');assert.equal(launches,1);
    assert.equal((await getRenderStatus({store,auth,tenantId:'tenant-1',objectiveId:'objective-1',siteId:'site-1',jobId:'job-1'})).status,'failed');
    assert.ok(result.findings.every(f=>f.verdict==='indeterminate'));
    assert.equal((await runRenderJob({job,auth,store,runtime})).replay,true);assert.equal(launches,1);
    const changed=createRenderJobV1({...job,jobId:'job-2',sourceManifestHash:manifest.manifestHash});
    await assert.rejects(runRenderJob({job:changed,auth,store,runtime}),{code:'sketch_render_replay_conflict'});
    assert.equal((await getViewportEvidence({store,auth,tenantId:'tenant-1',objectiveId:'objective-1',jobId:'job-1',viewport:'desktop'})).evidence,null);
    const events=await store.listEvents(auth,{tenantId:'tenant-1',siteId:'site-1'});
    assert.equal(events.filter(e=>e.event_type==='render_admitted').length,1);
  } finally {await db.end();}
});
