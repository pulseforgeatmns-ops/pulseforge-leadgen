'use strict';
const test=require('node:test');const assert=require('node:assert/strict');
const {renderVerifiedBundle}=require('../packages/max/sketch/BrowserRenderer');
const {validateRenderProfileV1}=require('../packages/max/sketch/RenderContracts');
const {buildGroundedCritique}=require('../packages/max/sketch/CreativeIntelligence');
const {sha256}=require('../packages/max/sketch/ArtifactManifest');
const H='a'.repeat(64);
test('offline rendered screenshots ground creative review; source-only review stays incomplete',{
  skip:process.env.SKETCH_TEST_OFFLINE_CONTAINER!=='1'&&'requires isolated offline browser',timeout:90000,
},async()=>{
  const puppeteer=require('puppeteer');
  const profile=validateRenderProfileV1({schemaVersion:'sketch.render.profile.v1',profileId:'fixture-1',
    allowedViewports:['desktop','tablet','mobile'],navigationTimeoutMs:10000,jobTimeoutMs:60000,
    maxSourceBytes:200000,maxPages:1,maxScreenshotBytes:5000000,fixtureOnly:true});
  const sourceBytes=Buffer.from(JSON.stringify({schemaVersion:'sketch.render.source.v1',pages:[{path:'/',
    html:'<!doctype html><html lang="en"><head><title>Actual fixture</title><style>body{background:#663399;color:#fff;font:24px sans-serif}main{max-width:60ch;margin:4rem auto}</style></head><body><main><h1>Local service</h1><a href="/">Home</a></main></body></html>'}]}));
  const runtime={isolation:{mode:'isolated_offline_container',networkDisabled:true,filesystemReadOnly:true,noTenantSecrets:true},
    launchBrowser:()=>puppeteer.launch({headless:true,executablePath:process.env.SKETCH_TEST_CHROME_PATH,
      args:['--no-sandbox','--disable-setuid-sandbox','--disable-background-networking'],pipe:true})};
  const rendered=await renderVerifiedBundle({sourceBytes,profile,runtime});
  const shots=rendered.shots.map(x=>({viewport:x.viewport,artifactId:`shot-${x.viewport}`,sha256:x.sha256,width:x.width,height:x.height}));
  const evidence={schemaVersion:'sketch.render.evidence.v1',jobId:'job-1',jobFingerprint:H,tenantId:'tenant-1',
    objectiveId:'objective-1',taskId:'task-1',delegationId:'delegation-1',siteId:'site-1',sourceRevisionId:'rev-1',
    sourceArtifactId:'source-1',sourceManifestHash:H,sourceContentHash:sha256(sourceBytes),profileId:'fixture-1',
    rendererVersion:rendered.rendererVersion,browserVersion:rendered.browserVersion,status:'completed',screenshots:shots,
    findings:rendered.findings,networkBlockedCount:rendered.networkBlockedCount,formsSimulated:rendered.formsSimulated,
    startedAt:rendered.startedAt,completedAt:rendered.completedAt};
  const byId=new Map(rendered.shots.map(x=>[`shot-${x.viewport}`,x.bytes]));
  const evaluationBytes=Buffer.from(JSON.stringify(evidence));
  const store={getArtifact:async(_auth,{artifactId})=>artifactId==='render-eval-1'
    ?{manifest:{kind:'evaluation',siteId:'site-1',revisionId:'rev-1',manifestHash:H},bytes:evaluationBytes}
    :{manifest:{kind:'rendered_preview',revisionId:'rev-1'},bytes:byId.get(artifactId)}};
  const identity={tenantId:'tenant-1',objectiveId:'objective-1',taskId:'task-1',delegationId:'delegation-1',
    siteId:'site-1',revisionId:'rev-1',parentRevisionId:null};
  const authority={brandRef:'brand-1',brandHash:H,brandConstraints:['Use approved purple palette'],paigeMessages:[{ref:'copy-1',hash:H}]};
  const provenance={evidenceRefs:[{ref:'observed-1',tenantId:'tenant-1',hash:H,kind:'observed'}],operatorDirectionRef:null};
  const auth={authenticated:true,tenantId:'tenant-1',objectiveId:'objective-1'};
  let inspected=0;
  const visualEvaluator={approved:true,kind:'deterministic_fixture',tenantId:'tenant-1',evaluate:async({verifiedScreenshots})=>{
    inspected=verifiedScreenshots.length;
    for(const shot of verifiedScreenshots)assert.equal(shot.bytes.subarray(0,8).toString('hex'),'89504e470d0a1a0a');
    return [{screenshotArtifactId:'shot-mobile',criterion:'visual_hierarchy',verdict:'indeterminate',
      explanation:'Fixture confirms the mobile image is available; human aesthetic judgment remains pending.'}];
  }};
  const critique=await buildGroundedCritique({store,auth,identity,authority,provenance,
    renderEvidenceArtifactId:'render-eval-1',visualEvaluator});
  assert.equal(inspected,3);assert.equal(critique.content.overallState,'review_required');
  assert.ok(critique.content.findings.some(x=>x.classification==='subjective_judgment'&&x.verdict==='indeterminate'));
  const noJudge=await buildGroundedCritique({store,auth,identity,authority,provenance,renderEvidenceArtifactId:'render-eval-1'});
  assert.equal(noJudge.content.overallState,'incomplete');
});
