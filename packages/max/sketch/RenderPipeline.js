'use strict';

const { createSketchArtifactManifestV1, sha256 } = require('./ArtifactManifest');
const { validateRenderJobV1, validateRenderProfileV1, validateRenderEvidencePayloadV1, VIEWPORTS } = require('./RenderContracts');
const { renderVerifiedBundle, assertIsolation, RENDERER_VERSION } = require('./BrowserRenderer');
function denied(code) { const e=new Error(code); e.code=code; throw e; }
const evaluationId=jobId=>`render:${jobId}:evaluation`;
const screenshotId=(jobId,viewport)=>`render:${jobId}:${viewport}`;
function authorize(auth,job) {
  if(!auth || auth.authenticated!==true || auth.canRender!==true || String(auth.tenantId)!==job.tenantId
    || auth.objectiveId!==job.objectiveId) denied('sketch_render_unauthorized');
}
function binding(job,m) {
  if(m.kind!=='source_bundle' || m.tenantId!==job.tenantId || m.objectiveId!==job.objectiveId
    || m.taskId!==job.taskId || m.delegationId!==job.delegationId || m.siteId!==job.siteId
    || m.revisionId!==job.sourceRevisionId || m.artifactId!==job.sourceArtifactId
    || m.manifestHash!==job.sourceManifestHash || m.blob.sha256!==job.sourceContentHash) denied('sketch_render_source_binding');
}
function profileFor(job,runtime) {
  const entry=runtime?.profileRegistry?.get(job.profileId);
  if(!entry || entry.approved!==true) denied('sketch_render_profile_unapproved');
  return validateRenderProfileV1(entry.profile);
}
async function fence(store,job) {
  await store.tx(q=>store.assertFence(q,{tenantId:job.tenantId,objectiveId:job.objectiveId,
    taskId:job.taskId,delegationId:job.delegationId,fenceEpoch:job.fenceEpoch}));
}
async function existingEvidence(store,auth,job) {
  try {
    const {manifest,bytes}=await store.getArtifact(auth,{tenantId:job.tenantId,artifactId:evaluationId(job.jobId)});
    if(manifest.kind!=='evaluation' || manifest.revisionId!==job.sourceRevisionId) denied('sketch_render_replay_conflict');
    const payload=validateRenderEvidencePayloadV1(JSON.parse(bytes.toString('utf8')));
    if(payload.jobId!==job.jobId || payload.jobFingerprint!==job.fingerprint
      || payload.tenantId!==job.tenantId || payload.objectiveId!==job.objectiveId
      || payload.taskId!==job.taskId || payload.delegationId!==job.delegationId || payload.siteId!==job.siteId
      || payload.sourceRevisionId!==job.sourceRevisionId || payload.sourceArtifactId!==job.sourceArtifactId
      || payload.sourceManifestHash!==job.sourceManifestHash || payload.sourceContentHash!==job.sourceContentHash
      || payload.profileId!==job.profileId) denied('sketch_render_replay_conflict');
    return payload;
  } catch(e) { if(e.code==='sketch_artifact_missing') return null; throw e; }
}
async function recordAdmission(store,job) {
  return store.tx(async q=>{
    const key=`render-admission:${job.logicalKey}`;
    await q.query(`INSERT INTO sketch_artifact_events(tenant_id,site_id,revision_id,event_type,event_key,detail)
      VALUES($1,$2,$3,'render_admitted',$4,$5) ON CONFLICT(tenant_id,site_id,event_key) DO NOTHING`,
    [job.tenantId,job.siteId,job.sourceRevisionId,key,JSON.stringify({jobId:job.jobId,fingerprint:job.fingerprint})]);
    const row=(await q.query('SELECT detail FROM sketch_artifact_events WHERE tenant_id=$1 AND site_id=$2 AND event_key=$3',
      [job.tenantId,job.siteId,key])).rows[0];
    if(!row || row.detail.fingerprint!==job.fingerprint || row.detail.jobId!==job.jobId) denied('sketch_render_replay_conflict');
  });
}
async function putArtifact(store,auth,job,kind,artifactId,bytes,mimeType,logicalKey) {
  const ref=await store.stageBlob(auth,{tenantId:job.tenantId,blobId:`blob:${artifactId}`,bytes,mimeType});
  const manifest=createSketchArtifactManifestV1({artifactId,kind,tenantId:job.tenantId,objectiveId:job.objectiveId,
    taskId:job.taskId,delegationId:job.delegationId,siteId:job.siteId,revisionId:job.sourceRevisionId,
    parentArtifactId:job.sourceArtifactId,blob:ref,createdAt:job.createdAt});
  return store.commitArtifact(auth,{manifest,logicalKey});
}
async function persistEvidence(store,auth,job,raw) {
  const shots=[];
  for(const shot of raw.shots) {
    const artifactId=screenshotId(job.jobId,shot.viewport);
    await putArtifact(store,auth,job,'rendered_preview',artifactId,shot.bytes,'image/png',`render:${job.logicalKey}:${shot.viewport}`);
    shots.push({viewport:shot.viewport,artifactId,sha256:shot.sha256,width:shot.width,height:shot.height});
  }
  const payload=validateRenderEvidencePayloadV1({schemaVersion:'sketch.render.evidence.v1',jobId:job.jobId,
    jobFingerprint:job.fingerprint,
    tenantId:job.tenantId,objectiveId:job.objectiveId,taskId:job.taskId,delegationId:job.delegationId,
    siteId:job.siteId,sourceRevisionId:job.sourceRevisionId,sourceArtifactId:job.sourceArtifactId,
    sourceManifestHash:job.sourceManifestHash,sourceContentHash:job.sourceContentHash,profileId:job.profileId,
    rendererVersion:raw.rendererVersion||RENDERER_VERSION,browserVersion:raw.browserVersion||'unknown',
    status:raw.status,screenshots:shots,findings:raw.findings,networkBlockedCount:raw.networkBlockedCount,
    formsSimulated:raw.formsSimulated,startedAt:raw.startedAt,completedAt:raw.completedAt});
  const data=Buffer.from(JSON.stringify(payload));
  await putArtifact(store,auth,job,'evaluation',evaluationId(job.jobId),data,'application/json',`render:${job.logicalKey}:evaluation`);
  // Independent read-back traverses Phase 2 manifest and byte-integrity checks.
  const verified=await existingEvidence(store,auth,job);
  if(!verified || verified.screenshots.length!==shots.length) denied('sketch_render_verification_failed');
  for(const shot of verified.screenshots) {
    const artifact=await store.getArtifact(auth,{tenantId:job.tenantId,artifactId:shot.artifactId});
    if(artifact.manifest.kind!=='rendered_preview' || sha256(artifact.bytes)!==shot.sha256) denied('sketch_render_verification_failed');
  }
  return verified;
}
async function runRenderJob({job:rawJob,auth,store,runtime,signal}) {
  const job=validateRenderJobV1(rawJob);
  authorize(auth,job);
  assertIsolation(runtime); // Never inherit a CI no-sandbox flag as production proof.
  const profile=profileFor(job,runtime);
  if(profile.profileId!==job.profileId) denied('sketch_render_profile_unapproved');
  const existing=await existingEvidence(store,auth,job);
  if(existing) return {...existing,replay:true};
  if(Date.now()>=Date.parse(job.deadlineAt)) denied('sketch_render_deadline');
  await fence(store,job);
  const source=await store.getArtifact(auth,{tenantId:job.tenantId,artifactId:job.sourceArtifactId});
  binding(job,source.manifest);
  await recordAdmission(store,job);
  let raw;
  try { raw={...await renderVerifiedBundle({sourceBytes:source.bytes,profile,runtime,signal}),status:'completed'}; }
  catch(e) {
    const partial=e.partial||{shots:[],findings:[],networkBlockedCount:0,formsSimulated:0,startedAt:new Date().toISOString(),completedAt:new Date().toISOString()};
    const failureFindings=Object.keys(VIEWPORTS).flatMap(viewport=>['render','functional','accessibility'].map(criterion=>({
      viewport,route:'/',criterion,verdict:'indeterminate',detail:`Render interrupted: ${e.code||'browser_failure'}`,simulated:false,
    })));
    raw={...partial,findings:[...partial.findings,...failureFindings],status:partial.shots.length?'partial':'failed',browserVersion:'unknown',rendererVersion:RENDERER_VERSION};
  }
  await fence(store,job); // The task may have lost ownership during browser work.
  return persistEvidence(store,auth,job,raw);
}
async function getViewportEvidence({store,auth,tenantId,objectiveId,jobId,viewport}) {
  if(!VIEWPORTS[viewport] || !auth?.authenticated || String(auth.tenantId)!==tenantId || auth.objectiveId!==objectiveId) denied('sketch_render_unauthorized');
  const {bytes}=await store.getArtifact(auth,{tenantId,artifactId:evaluationId(jobId)});
  const evidence=validateRenderEvidencePayloadV1(JSON.parse(bytes.toString('utf8')));
  if(evidence.jobId!==jobId || evidence.objectiveId!==objectiveId || evidence.tenantId!==tenantId) denied('sketch_render_unauthorized');
  const shot=evidence.screenshots.find(x=>x.viewport===viewport);
  if(!shot) return {status:evidence.status,viewport,evidence:null};
  const artifact=await store.getArtifact(auth,{tenantId,artifactId:shot.artifactId});
  if(sha256(artifact.bytes)!==shot.sha256) denied('sketch_render_verification_failed');
  return {status:evidence.status,viewport,evidence:shot,bytes:artifact.bytes};
}
async function getRenderStatus({store,auth,tenantId,objectiveId,siteId,jobId}) {
  if(!auth?.authenticated || String(auth.tenantId)!==tenantId || auth.objectiveId!==objectiveId) denied('sketch_render_unauthorized');
  const site=(await store.db.query('SELECT objective_id FROM sketch_sites WHERE tenant_id=$1 AND site_id=$2', [tenantId,siteId])).rows[0];
  if(!site || site.objective_id!==objectiveId) denied('sketch_render_unauthorized');
  const event=(await store.db.query(`SELECT 1 FROM sketch_artifact_events WHERE tenant_id=$1 AND site_id=$2
    AND event_type='render_admitted' AND detail->>'jobId'=$3`, [tenantId,siteId,jobId])).rows[0];
  if(!event) return {status:'not_found'};
  try {
    const {bytes}=await store.getArtifact(auth,{tenantId,artifactId:evaluationId(jobId)});
    const evidence=validateRenderEvidencePayloadV1(JSON.parse(bytes.toString('utf8')));
    if(evidence.jobId!==jobId || evidence.objectiveId!==objectiveId) denied('sketch_render_unauthorized');
    return {status:evidence.status,viewportCount:evidence.screenshots.length};
  } catch(e) { if(e.code==='sketch_artifact_missing') return {status:'admitted'}; throw e; }
}
module.exports={runRenderJob,getViewportEvidence,getRenderStatus,recordAdmission,existingEvidence};
