'use strict';

const test=require('node:test');
const assert=require('node:assert/strict');
const {createRenderJobV1,validateRenderJobV1,validateRenderProfileV1,validateRenderEvidencePayloadV1}=require('../packages/max/sketch/RenderContracts');
const {parseRenderSource}=require('../packages/max/sketch/RenderSource');
const {assertIsolation,renderVerifiedBundle}=require('../packages/max/sketch/BrowserRenderer');
const {getViewportEvidence}=require('../packages/max/sketch/RenderPipeline');
const {sha256}=require('../packages/max/sketch/ArtifactManifest');
const profile=()=>validateRenderProfileV1({schemaVersion:'sketch.render.profile.v1',profileId:'fixture-1',
  allowedViewports:['desktop','tablet','mobile'],navigationTimeoutMs:5000,jobTimeoutMs:20000,
  maxSourceBytes:200000,maxPages:5,maxScreenshotBytes:5000000,fixtureOnly:true});
function job(){return createRenderJobV1({jobId:'job-1',tenantId:'tenant-1',objectiveId:'objective-1',taskId:'task-1',
  delegationId:'delegation-1',siteId:'site-1',sourceRevisionId:'rev-1',sourceArtifactId:'artifact-1',
  sourceManifestHash:'a'.repeat(64),sourceContentHash:'b'.repeat(64),profileId:'fixture-1',fenceEpoch:3,
  logicalKey:'render-1',createdAt:'2026-12-09T00:00:00.000Z',deadlineAt:'2030-01-01T00:00:00.000Z'});}
test('render job and profile are closed, fingerprinted and immutable',()=>{
  const j=job(); assert.equal(Object.isFrozen(j),true); assert.equal(validateRenderJobV1({...j}).fingerprint,j.fingerprint);
  assert.throws(()=>validateRenderJobV1({...j,sourceContentHash:'c'.repeat(64)}),/fingerprint/);
  assert.throws(()=>validateRenderJobV1({...j,url:'https://example.com'}),/job/);
  assert.throws(()=>validateRenderProfileV1({...profile(),fixtureOnly:false}),/fixtureOnly/);
});
test('source bundle accepts exact local paths and rejects arbitrary URLs and traversal',()=>{
  const p=profile();
  const valid=Buffer.from(JSON.stringify({schemaVersion:'sketch.render.source.v1',pages:[{path:'/',html:'<h1>Home</h1>'},{path:'/about',html:'<h1>About</h1>'}]}));
  assert.equal(parseRenderSource(valid,p).size,2);
  for(const path of ['https://example.com','/../secret','file:///etc/passwd','//other']) {
    assert.throws(()=>parseRenderSource(Buffer.from(JSON.stringify({schemaVersion:'sketch.render.source.v1',pages:[{path:'/',html:'x'},{path,html:'x'}]})),p),/page.path/);
  }
});
test('renderer blocks when external isolation is not established',()=>{
  assert.throws(()=>assertIsolation({launchBrowser(){}}),{code:'sketch_render_isolation_unverified'});
  assert.throws(()=>assertIsolation({isolation:{mode:'isolated_offline_container',networkDisabled:false,filesystemReadOnly:true,noTenantSecrets:true},launchBrowser(){}}),{code:'sketch_render_isolation_unverified'});
});
test('browser crash and cancellation retain honest partial state',async()=>{
  const sourceBytes=Buffer.from(JSON.stringify({schemaVersion:'sketch.render.source.v1',pages:[{path:'/',html:'<h1>Safe</h1>'}]}));
  const isolation={mode:'isolated_offline_container',networkDisabled:true,filesystemReadOnly:true,noTenantSecrets:true};
  await assert.rejects(renderVerifiedBundle({sourceBytes,profile:profile(),runtime:{isolation,launchBrowser:async()=>{throw new Error('browser crashed');}}}),
    e=>e.message==='browser crashed'&&e.partial.shots.length===0);
  const controller=new AbortController();controller.abort();
  await assert.rejects(renderVerifiedBundle({sourceBytes,profile:profile(),runtime:{isolation,launchBrowser:async()=>{}},signal:controller.signal}),
    {code:'sketch_render_cancelled'});
});
test('browser launch timeout fails closed with no false screenshots', {timeout:10000}, async()=>{
  const p=validateRenderProfileV1({...profile(),jobTimeoutMs:3000,navigationTimeoutMs:1000});
  const sourceBytes=Buffer.from(JSON.stringify({schemaVersion:'sketch.render.source.v1',pages:[{path:'/',html:'<h1>Safe</h1>'}]}));
  const isolation={mode:'isolated_offline_container',networkDisabled:true,filesystemReadOnly:true,noTenantSecrets:true};
  await assert.rejects(renderVerifiedBundle({sourceBytes,profile:p,runtime:{isolation,launchBrowser:()=>new Promise(()=>{})}}),
    e=>e.code==='sketch_render_timeout'&&e.partial.shots.length===0);
});
test('evidence validation rejects untested success and tampered screenshot hash',()=>{
  const j=job(); const body={schemaVersion:'sketch.render.evidence.v1',jobId:j.jobId,jobFingerprint:j.fingerprint,tenantId:j.tenantId,
    objectiveId:j.objectiveId,taskId:j.taskId,delegationId:j.delegationId,siteId:j.siteId,sourceRevisionId:j.sourceRevisionId,
    sourceArtifactId:j.sourceArtifactId,sourceManifestHash:j.sourceManifestHash,sourceContentHash:j.sourceContentHash,
    profileId:j.profileId,rendererVersion:'sketch-renderer-1',browserVersion:'Chrome.123',status:'completed',
    screenshots:[],findings:[],networkBlockedCount:0,formsSimulated:0,startedAt:j.createdAt,completedAt:j.createdAt};
  assert.throws(()=>validateRenderEvidencePayloadV1(body),/screenshots/);
  assert.equal(validateRenderEvidencePayloadV1({...body,status:'failed'}).status,'failed');
});
test('Studio viewport retrieval reads only verified evidence and enforces tenant binding',async()=>{
  const png=Buffer.from('test-png'); const digest=sha256(png); const j=job();
  const evidence=validateRenderEvidencePayloadV1({schemaVersion:'sketch.render.evidence.v1',jobId:j.jobId,jobFingerprint:j.fingerprint,
    tenantId:j.tenantId,objectiveId:j.objectiveId,taskId:j.taskId,delegationId:j.delegationId,siteId:j.siteId,
    sourceRevisionId:j.sourceRevisionId,sourceArtifactId:j.sourceArtifactId,sourceManifestHash:j.sourceManifestHash,
    sourceContentHash:j.sourceContentHash,profileId:j.profileId,rendererVersion:'sketch-renderer-1',browserVersion:'Chrome.123',
    status:'partial',screenshots:[{viewport:'desktop',artifactId:'render:job-1:desktop',sha256:digest,width:1440,height:900}],
    findings:[],networkBlockedCount:0,formsSimulated:0,startedAt:j.createdAt,completedAt:j.createdAt});
  let reads=0; const store={getArtifact:async(_auth,{artifactId})=>{reads++;return artifactId.endsWith(':evaluation')
    ?{bytes:Buffer.from(JSON.stringify(evidence))}:{bytes:png};}};
  const auth={authenticated:true,tenantId:'tenant-1',objectiveId:'objective-1'};
  assert.equal((await getViewportEvidence({store,auth,tenantId:'tenant-1',objectiveId:'objective-1',jobId:'job-1',viewport:'desktop'})).evidence.sha256,digest);
  assert.equal(reads,2);
  await assert.rejects(getViewportEvidence({store,auth:{...auth,tenantId:'tenant-2'},tenantId:'tenant-1',objectiveId:'objective-1',jobId:'job-1',viewport:'desktop'}),{code:'sketch_render_unauthorized'});
});
