'use strict';

const {test,before,after}=require('node:test');
const assert=require('node:assert/strict');
const crypto=require('node:crypto');
const {execFileSync}=require('node:child_process');
const {Pool}=require('pg');
const F=require('./helpers/maxObjectiveGraphFixtures');
const {createMemoryPrivateBlobs,SketchArtifactStore}=require('../packages/max/sketch/ArtifactStore');
const {createSketchArtifactManifestV1,sha256}=require('../packages/max/sketch/ArtifactManifest');
const {createSketchPublicationCandidateV1,createSketchPublicationApprovalV1,fingerprint,canonical}=require('../packages/max/sketch/PublicationContracts');
const {SketchPublicationReceiptStore,publicationStateFromEvidence}=require('../packages/max/sketch/PublicationReceiptStore');
const {createExternalActionLedger}=require('../services/maxReliability/externalActionLedger');
const {readStudioCanvas}=require('../packages/max/sketch/StudioCanvas');
const {validateSketchPublicationReceiptV1,validateSketchPublicationVerificationEventV1}=require('../packages/max/sketch/PublicationReceiptContracts');

let pool,container,blobs,store,sourceStore,allowPublication=true,allowVerification=true;
const tenant='receipt-tenant',objective='receipt-objective',site='receipt-site',revision='receipt-revision';
const designTask=crypto.randomUUID(),publicationTask=crypto.randomUUID(),verificationTask=crypto.randomUUID();
const designDelegation=crypto.randomUUID(),publicationDelegation=crypto.randomUUID(),verificationDelegation=crypto.randomUUID();
const sourceBytes=Buffer.from(JSON.stringify({schemaVersion:'sketch.render.source.v1',
  pages:[{path:'/',html:'<h1>Fixture</h1>'}]}));
let source,candidate,approval,fields,verificationFields;
const auth={authenticated:true,tenantId:tenant,actorId:'operator-1',fixtureOnly:true};
const fence={ownershipToken:'pub-owner',fenceEpoch:1};
const evidenceFence={ownershipToken:'verify-owner',fenceEpoch:1};
const payload=Buffer.from('{"deploymentId":"fixture-deployment","status":"provider_acknowledged"}');
const evidenceBytes=Buffer.from('{"observed":"fixture-only","checks":{"route":"pass"}}');
const migrations=[...F.BASE,F.C1,F.C2,F.D1,'2026-12-09-sketch-artifact-foundation.sql',
  '2026-12-10-sketch-publication-journal.sql','2026-12-10-sketch-publication-receipts.sql'];
before(async()=>{
  container=`sketch-receipts-${process.pid}`;
  execFileSync('docker',['run','-d','--rm','--name',container,'-e','POSTGRES_PASSWORD=receipt_test',
    '-e','POSTGRES_DB=receipt_test','-p','127.0.0.1::5432','postgres:18-alpine'],{stdio:'ignore'});
  const mapped=execFileSync('docker',['port',container,'5432/tcp'],{encoding:'utf8'}).trim();
  const port=Number(mapped.match(/:(\d+)$/)?.[1]);
  pool=new Pool({connectionString:`postgresql://postgres:receipt_test@127.0.0.1:${port}/receipt_test`,max:12});
  let ready=false;for(let i=0;i<50;i++){try{await pool.query('SELECT 1');ready=true;break;}catch(_){await new Promise(r=>setTimeout(r,100));}}
  if(!ready)throw Error('Disposable PostgreSQL unavailable');
  for(const migration of migrations)await pool.query(F.MIG(migration));
  for(const [id,state,owner,capability,delegation,authority] of [
    [designTask,'completed',null,'site_design',designDelegation,'draft'],
    [publicationTask,'running','pub-owner','approved_publication',publicationDelegation,'execute_after_approval'],
    [verificationTask,'running','verify-owner','visual_evaluation',verificationDelegation,'observe']]){
    await pool.query(`INSERT INTO max_durable_execution_tasks(id,tenant_id,objective_id,logical_key,input_fingerprint,
      specialist,state,ownership_token,fence_epoch,lease_expires_at)
      VALUES($1,$2,$3,$4,$5,'sketch',$6,$7,$8,$9)`,
      [id,tenant,objective,`receipt:${id}`,sha256(id),state,owner,state==='running'?1:0,
        state==='running'?new Date(Date.now()+3600000).toISOString():null]);
    await pool.query(`INSERT INTO specialist_delegations(id,tenant_id,specialist,capability,objective,reason,authority,status)
      VALUES($1,$2,'sketch',$3,$4,'isolated receipt fixture',$5,'authorized')`,
      [delegation,tenant,capability,objective,authority]);
  }
  await pool.query('INSERT INTO sketch_sites(tenant_id,site_id,objective_id) VALUES($1,$2,$3)',[tenant,site,objective]);
  await pool.query(`INSERT INTO sketch_revisions(tenant_id,site_id,revision_id,objective_id,task_id,delegation_id,
    fence_epoch,logical_key,input_fingerprint) VALUES($1,$2,$3,$4,$5,$6,0,'source', $7)`,
    [tenant,site,revision,objective,designTask,designDelegation,sha256('source')]);
  blobs=createMemoryPrivateBlobs();const sourceRef=await blobs.putPrivate({tenantId:tenant,blobId:'source-blob',bytes:sourceBytes});
  source=createSketchArtifactManifestV1({artifactId:'source-artifact',kind:'source_bundle',tenantId:tenant,
    objectiveId:objective,taskId:designTask,delegationId:designDelegation,siteId:site,revisionId:revision,
    parentArtifactId:null,blob:{blobId:'source-blob',sha256:sha256(sourceBytes),bytes:sourceBytes.length,mimeType:'application/json'},
    createdAt:new Date().toISOString()});
  await pool.query(`INSERT INTO sketch_blob_refs(tenant_id,blob_id,sha256,byte_length,mime_type,storage_ref,state)
    VALUES($1,'source-blob',$2,$3,'application/json',$4,'committed')`,[tenant,source.blob.sha256,sourceBytes.length,sourceRef]);
  await pool.query(`INSERT INTO sketch_artifacts(tenant_id,site_id,revision_id,artifact_id,blob_id,kind,
    logical_key,manifest,manifest_hash) VALUES($1,$2,$3,$4,'source-blob','source_bundle','source',$5::jsonb,$6)`,
    [tenant,site,revision,source.artifactId,JSON.stringify(source),source.manifestHash]);
  sourceStore=new SketchArtifactStore({db:pool,privateBlobs:blobs,taskFenceReader:async()=>null});
  candidate=createSketchPublicationCandidateV1({candidateId:'candidate-1',tenantId:tenant,objectiveId:objective,
    siteId:site,operation:'publish',sourceRevisionId:revision,sourceArtifactId:source.artifactId,
    sourceManifestHash:source.manifestHash,sourceContentHash:source.blob.sha256,
    destinationId:'isolated-destination',environmentId:'isolated-test',routes:['/'],
    expectedLiveDeploymentId:null,previousDeploymentId:null,proposedChanges:['Fixture change'],
    paigeMessageRefs:[{id:'copy-1',revision:'1',hash:sha256('copy')}],
    verificationPlan:{routes:['/'],viewports:['desktop','tablet','mobile'],navigation:true,
      safeInteractions:true,assets:true,accessibility:true},knownRisks:[],unresolvedBlockers:[]});
  approval=createSketchPublicationApprovalV1({approvalId:'approval-1',tenantId:tenant,objectiveId:objective,
    siteId:site,actor:{id:'operator-1',role:'admin',tenantId:tenant},operation:'publish',
    candidateHash:candidate.candidateHash,sourceRevisionId:revision,sourceArtifactId:source.artifactId,
    sourceManifestHash:source.manifestHash,sourceContentHash:source.blob.sha256,
    destinationId:candidate.destinationId,environmentId:candidate.environmentId,
    expectedLiveDeploymentId:null,previousDeploymentId:null,taskId:publicationTask,
    delegationId:publicationDelegation,fenceEpoch:1,issuedAt:new Date(Date.now()-60000).toISOString(),
    expiresAt:new Date(Date.now()+3600000).toISOString(),revokedAt:null});
  const claimKey=`sketch:activate:${candidate.candidateHash}`;
  const effectFingerprint=fingerprint({phase:'activate',candidateHash:candidate.candidateHash,
    approvalHash:approval.approvalHash});
  await pool.query(`INSERT INTO max_external_action_claims(tenant_id,idempotency_key,action_kind,
    request_fingerprint,state,task_id,owner_token) VALUES($1,$2,'sketch_activate',$3,'claimed',$4,'fixture-owner')`,
    [tenant,claimKey,effectFingerprint,publicationTask]);
  fields={receiptId:'receipt-1',tenantId:tenant,objectiveId:objective,siteId:site,
    publicationTaskId:publicationTask,publicationDelegationId:publicationDelegation,
    sourceRevisionId:revision,sourceArtifactId:source.artifactId,sourceCreatorTaskId:designTask,
    sourceCreatorDelegationId:designDelegation,sourceManifestHash:source.manifestHash,
    sourceContentHash:source.blob.sha256,candidateHash:candidate.candidateHash,
    candidateEnvelopeHash:fingerprint(candidate),operation:'publish',destinationId:candidate.destinationId,
    environmentId:candidate.environmentId,logicalEffectKey:claimKey,effectFingerprint,
    claimKey,claimFingerprint:effectFingerprint,providerCorrelationId:null,createdAt:new Date().toISOString()};
  verificationFields={eventId:'verification-1',receiptId:fields.receiptId,tenantId:tenant,siteId:site,
    publicationTaskId:publicationTask,verificationTaskId:verificationTask,
    verificationDelegationId:verificationDelegation,verifierId:'independent-fixture',
    logicalVerificationKey:'verification:receipt-1',verdict:'verified',observedAt:new Date().toISOString()};
  store=new SketchPublicationReceiptStore({db:pool,privateBlobs:blobs,sourceStore,
    publicationAuthority:{assertAuthorized:async()=>allowPublication},
    verificationAuthority:{assertAuthorized:async()=>allowVerification}});
});
after(async()=>{if(pool)await pool.end();if(container)execFileSync('docker',['stop',container],{stdio:'ignore'});});
const create=(over={},extra={})=>store.receipt(auth,{fields:{...fields,...over},payloadBytes:payload,candidate,
  candidateEnvelopeBytes:Buffer.from(canonical(candidate)),approval,fence,...extra});
test('closed immutable contracts and separate publication task',()=>{
  assert.throws(()=>validateSketchPublicationReceiptV1({...fields,unexpected:true}),{code:'sketch_receipt_invalid'});
  assert.throws(()=>validateSketchPublicationVerificationEventV1({...verificationFields,unexpected:true}),{code:'sketch_receipt_invalid'});
});
test('status distinguishes claim, attempt, acknowledgement, observed live and uncertainty',()=>{
  assert.equal(publicationStateFromEvidence('claimed',{observedLive:true}),'claimed');
  assert.equal(publicationStateFromEvidence('dispatch_attempted'),'dispatch_attempted');
  assert.equal(publicationStateFromEvidence('provider_acknowledged'),'provider_acknowledged');
  assert.equal(publicationStateFromEvidence('provider_acknowledged',{observedLive:true}),'live_unverified');
  assert.equal(publicationStateFromEvidence('verified',{observedLive:true,verified:true}),'verified');
  assert.equal(publicationStateFromEvidence('outcome_unknown',{observedLive:true}),'uncertain');
  assert.equal(publicationStateFromEvidence('failed_definitive'),'failed');
  assert.equal(publicationStateFromEvidence('dispatch_attempted',{rollbackUnderReview:true}),'rollback_under_review');
});
test('receipt persistence is unavailable outside the isolated fixture context',async()=>{
  const saved=process.env.NODE_TEST_CONTEXT;delete process.env.NODE_TEST_CONTEXT;
  try{await assert.rejects(create(),{code:'sketch_receipt_not_activated'});}
  finally{if(saved===undefined)delete process.env.NODE_TEST_CONTEXT;else process.env.NODE_TEST_CONTEXT=saved;}
});
test('publication-owned receipt binds source, candidate, claim, task and private bytes',async()=>{
  const result=await create();assert.equal(result.replay,false);
  assert.equal(result.receipt.sourceCreatorTaskId,designTask);
  assert.equal(result.receipt.publicationTaskId,publicationTask);
  assert.equal((await store.read(auth,{tenantId:tenant,receiptId:'receipt-1'})).bytes.toString(),payload.toString());
  const sourceRow=(await pool.query('SELECT task_id,delegation_id FROM sketch_revisions WHERE tenant_id=$1 AND revision_id=$2',
    [tenant,revision])).rows[0];
  assert.equal(sourceRow.task_id,designTask);assert.equal(sourceRow.delegation_id,designDelegation);
  await assert.rejects(pool.query('UPDATE sketch_revisions SET task_id=$1 WHERE tenant_id=$2 AND revision_id=$3',
    [publicationTask,tenant,revision]),/immutable/);
  await assert.rejects(pool.query('UPDATE sketch_publication_receipts SET receipt_hash=$1 WHERE tenant_id=$2',
    [sha256('wrong'),tenant]),/append-only/);
  await assert.rejects(store.read({...auth,tenantId:'other'},{tenantId:tenant,receiptId:'receipt-1'}),
    {code:'sketch_receipt_unauthorized'});
});
test('exact and concurrent receipt replay, changed identities and authority fail closed',async()=>{
  const [a,b]=await Promise.all([create(),create()]);assert.equal(a.replay,true);assert.equal(b.replay,true);
  await assert.rejects(create({receiptId:'receipt-conflict'}),{code:'sketch_receipt_replay_conflict'});
  await assert.rejects(create({siteId:'other-site'}),{code:'sketch_receipt_approval_binding'});
  await assert.rejects(create({sourceCreatorTaskId:publicationTask}),{code:'sketch_receipt_invalid'});
  await assert.rejects(create({}, {fence:{...fence,fenceEpoch:2}}),{code:'sketch_receipt_approval_binding'});
  allowPublication=false;await assert.rejects(create(),{code:'sketch_receipt_authority_denied'});allowPublication=true;
  allowPublication=false;
  await assert.rejects(create({receiptId:'unauthorized-new'}),{code:'sketch_receipt_authority_denied'});
  await assert.rejects(blobs.getPrivate({tenantId:tenant,blobId:'receipt:unauthorized-new'}),
    {code:'sketch_blob_missing'});
  allowPublication=true;
  await assert.rejects(create({receiptId:'stale-new'},{fence:{...fence,fenceEpoch:2}}));
  await assert.rejects(blobs.getPrivate({tenantId:tenant,blobId:'receipt:stale-new'}),
    {code:'sketch_blob_missing'});
  await assert.rejects(create({receiptId:'candidate-changed'},
    {candidateEnvelopeBytes:Buffer.from('{}')}),{code:'sketch_receipt_candidate_envelope_invalid'});
  const {candidateHash:ignored,...candidateFields}=candidate;
  const changedCandidate=createSketchPublicationCandidateV1({...candidateFields,
    proposedChanges:['A different fixture change']});
  await assert.rejects(create({receiptId:'candidate-content-changed'},
    {candidate:changedCandidate,candidateEnvelopeBytes:Buffer.from(canonical(changedCandidate))}),
    {code:'sketch_receipt_approval_binding'});
  await assert.rejects(blobs.getPrivate({tenantId:tenant,blobId:'receipt:candidate-content-changed'}),
    {code:'sketch_blob_missing'});
  await assert.rejects(create({}, {approval:{...approval,revokedAt:new Date().toISOString()}}));
});
test('interrupted private staging leaves no readable receipt and unresolved bytes are retained',async()=>{
  const original=store.privateBlobs;
  store.privateBlobs={...blobs,putPrivate:async args=>{await blobs.putPrivate(args);throw Error('fixture_stage_interrupted');}};
  try{await assert.rejects(create({receiptId:'interrupted-new'}),/fixture_stage_interrupted/);}
  finally{store.privateBlobs=original;}
  await assert.rejects(store.read(auth,{tenantId:tenant,receiptId:'interrupted-new'}),
    {code:'sketch_receipt_missing'});
  assert.deepEqual(await store.cleanupEligibility(auth,{tenantId:tenant,blobId:'receipt:interrupted-new',
    taskId:publicationTask,claimKey:fields.claimKey}),{eligible:false,reason:'retain_unresolved'});
  assert.deepEqual(await store.cleanupEligibility(auth,{tenantId:tenant,blobId:'receipt:receipt-1',
    taskId:publicationTask,claimKey:fields.claimKey}),{eligible:false,reason:'retained_reference'});
});
test('independent verifier owns append-only evidence; acknowledgment is not verification',async()=>{
  const first=await store.verify(auth,{fields:verificationFields,evidenceBytes,fence:evidenceFence});
  assert.equal(first.event.verificationTaskId,verificationTask);assert.equal(first.replay,false);
  assert.equal((await store.status(auth,{tenantId:tenant,receiptId:'receipt-1'})).state,'claimed');
  assert.equal((await store.readVerification(auth,{tenantId:tenant,eventId:'verification-1'})).bytes.toString(),evidenceBytes.toString());
  assert.equal((await store.verify(auth,{fields:verificationFields,evidenceBytes,fence:evidenceFence})).replay,true);
  await assert.rejects(store.verify(auth,{fields:{...verificationFields,eventId:'other'},evidenceBytes,
    fence:evidenceFence}),{code:'sketch_receipt_replay_conflict'});
  await assert.rejects(store.verify(auth,{fields:{...verificationFields,verificationTaskId:publicationTask},
    evidenceBytes,fence:evidenceFence}),{code:'sketch_receipt_invalid'});
  allowVerification=false;
  await assert.rejects(store.verify(auth,{fields:verificationFields,evidenceBytes,fence:evidenceFence}),
    {code:'sketch_receipt_verifier_denied'});allowVerification=true;
  await assert.rejects(pool.query('DELETE FROM sketch_publication_verification_events WHERE tenant_id=$1',
    [tenant]),/append-only/);
  blobs.corruptForTest(tenant,'verification:verification-1',Buffer.from('corrupt'));
  await assert.rejects(store.readVerification(auth,{tenantId:tenant,eventId:'verification-1'}),
    {code:'sketch_receipt_content_mismatch'});
  const missingEvidence=await store.status(auth,{tenantId:tenant,receiptId:'receipt-1'});
  assert.equal(missingEvidence.state,'claimed');assert.equal(missingEvidence.evidenceUnavailable,true);
  blobs.corruptForTest(tenant,'verification:verification-1',evidenceBytes);
});
test('corrupted receipt payload and P0 dispatch guard reject false completion',async()=>{
  blobs.corruptForTest(tenant,'receipt:receipt-1',Buffer.from('corrupt'));
  await assert.rejects(store.read(auth,{tenantId:tenant,receiptId:'receipt-1'}),
    {code:'sketch_receipt_content_mismatch'});
  blobs.corruptForTest(tenant,'receipt:receipt-1',payload);
  const ledger=createExternalActionLedger(pool);
  await assert.rejects(ledger.markDispatchAttempted({tenantId:tenant,idempotencyKey:fields.claimKey,
    ownerToken:'fixture-owner',taskFence:{taskId:publicationTask,ownershipToken:'pub-owner',fenceEpoch:1}}),
    {code:'durable_task_fenced'});
  await assert.rejects(pool.query(`UPDATE max_external_action_claims SET state='outcome_unknown',
    dispatch_attempted_at=now() WHERE tenant_id=$1 AND idempotency_key=$2`,[tenant,fields.claimKey]),
    /objective tasks cannot dispatch external actions/);
  assert.equal((await pool.query('SELECT state FROM max_external_action_claims WHERE tenant_id=$1 AND idempotency_key=$2',
    [tenant,fields.claimKey])).rows[0].state,'claimed');
});
test('Studio reads receipt status without elevating a journal acknowledgement',async()=>{
  const selection={schemaVersion:'sketch.canvas.selection.v1',tenantId:tenant,objectiveId:objective,
    siteId:site,revisionId:revision,comparedRevisionId:null,viewport:'desktop',pagePath:'/',scaleMode:'fit'};
  const journal={latest:async()=>({tenantId:tenant,objectiveId:objective,siteId:site,
    sourceRevisionId:revision,candidateHash:candidate.candidateHash,state:'provider_acknowledged'})};
  const view=await readStudioCanvas({store:sourceStore,auth,rawSelection:selection,
    publicationJournal:journal,publicationReceiptReader:store});
  assert.equal(view.publicationReview.state,'claimed');
  assert.equal(view.publicationReview.verified,false);
  assert.equal((await store.latestStatus(auth,{tenantId:tenant,objectiveId:objective,siteId:site,
    sourceRevisionId:revision,candidateHash:candidate.candidateHash})).state,'claimed');
});
test('claim, site, tenant and task identities cannot be substituted',async()=>{
  await assert.rejects(create({claimKey:'sketch:activate:missing',logicalEffectKey:'sketch:activate:missing'}),
    {code:'sketch_receipt_claim_binding'});
  await assert.rejects(create({publicationTaskId:verificationTask}),{code:'sketch_receipt_approval_binding'});
  await assert.rejects(create({tenantId:'other-tenant'}),{code:'sketch_receipt_unauthorized'});
  await assert.rejects(store.verify({...auth,tenantId:'other-tenant'},
    {fields:verificationFields,evidenceBytes,fence:evidenceFence}),{code:'sketch_receipt_unauthorized'});
  await assert.rejects(store.verify(auth,{fields:{...verificationFields,siteId:'wrong-site'},
    evidenceBytes,fence:evidenceFence}),{code:'sketch_receipt_verification_binding'});
  await assert.rejects(store.verify(auth,{fields:verificationFields,evidenceBytes,
    fence:{...evidenceFence,fenceEpoch:0}}),{code:'sketch_receipt_stale_fence'});
});
test('an existing unknown external outcome retains its ledger record and cannot be reassigned',async()=>{
  const unknownKey='sketch:activate:legacy-unknown';
  await pool.query(`INSERT INTO max_external_action_claims(tenant_id,idempotency_key,action_kind,
    request_fingerprint,state,task_id,owner_token,dispatch_attempted_at)
    VALUES($1,$2,'sketch_activate',$3,'outcome_unknown',NULL,'fixture-owner',now())`,
    [tenant,unknownKey,fields.effectFingerprint]);
  await assert.rejects(create({claimKey:unknownKey,logicalEffectKey:unknownKey}),
    {code:'sketch_receipt_claim_binding'});
  const row=(await pool.query(`SELECT state,task_id,request_fingerprint FROM max_external_action_claims
    WHERE tenant_id=$1 AND idempotency_key=$2`,[tenant,unknownKey])).rows[0];
  assert.equal(row.state,'outcome_unknown');assert.equal(row.task_id,null);
  assert.equal(row.request_fingerprint,fields.effectFingerprint);
});
test('rollback requires a separate candidate, approval, claim and publication task',async()=>{
  const rollbackTask=crypto.randomUUID(),rollbackDelegation=crypto.randomUUID();
  await pool.query(`INSERT INTO max_durable_execution_tasks(id,tenant_id,objective_id,logical_key,input_fingerprint,
    specialist,state,ownership_token,fence_epoch,lease_expires_at)
    VALUES($1,$2,$3,$4,$5,'sketch','running','rollback-owner',1,now()+interval '1 hour')`,
    [rollbackTask,tenant,objective,`receipt:${rollbackTask}`,sha256(rollbackTask)]);
  await pool.query(`INSERT INTO specialist_delegations(id,tenant_id,specialist,capability,objective,reason,authority,status)
    VALUES($1,$2,'sketch','approved_publication',$3,'isolated rollback fixture','execute_after_approval','authorized')`,
    [rollbackDelegation,tenant,objective]);
  const {candidateHash:unusedCandidateHash,...candidateFields}=candidate;
  const rollbackCandidate=createSketchPublicationCandidateV1({...candidateFields,operation:'rollback',
    expectedLiveDeploymentId:'current-deployment',previousDeploymentId:'prior-deployment'});
  const {approvalHash:unusedApprovalHash,...approvalFields}=approval;
  const rollbackApproval=createSketchPublicationApprovalV1({...approvalFields,operation:'rollback',
    candidateHash:rollbackCandidate.candidateHash,expectedLiveDeploymentId:'current-deployment',
    previousDeploymentId:'prior-deployment',taskId:rollbackTask,delegationId:rollbackDelegation});
  const rollbackKey=`sketch:activate:${rollbackCandidate.candidateHash}`;
  const rollbackFingerprint=fingerprint({phase:'activate',candidateHash:rollbackCandidate.candidateHash,
    approvalHash:rollbackApproval.approvalHash});
  await pool.query(`INSERT INTO max_external_action_claims(tenant_id,idempotency_key,action_kind,
    request_fingerprint,state,task_id,owner_token) VALUES($1,$2,'sketch_activate',$3,'claimed',$4,'fixture-owner')`,
    [tenant,rollbackKey,rollbackFingerprint,rollbackTask]);
  const result=await store.receipt(auth,{fields:{...fields,receiptId:'rollback-receipt',
    publicationTaskId:rollbackTask,publicationDelegationId:rollbackDelegation,
    candidateHash:rollbackCandidate.candidateHash,candidateEnvelopeHash:fingerprint(rollbackCandidate),
    operation:'rollback',logicalEffectKey:rollbackKey,effectFingerprint:rollbackFingerprint,
    claimKey:rollbackKey,claimFingerprint:rollbackFingerprint},payloadBytes:Buffer.from('{"rollback":"fixture"}'),
    candidate:rollbackCandidate,candidateEnvelopeBytes:Buffer.from(canonical(rollbackCandidate)),
    approval:rollbackApproval,fence:{ownershipToken:'rollback-owner',fenceEpoch:1}});
  assert.equal(result.receipt.operation,'rollback');
  assert.notEqual(result.receipt.publicationTaskId,publicationTask);
  assert.equal((await pool.query('SELECT count(*)::int AS n FROM sketch_publication_receipts WHERE tenant_id=$1',
    [tenant])).rows[0].n,2);
});
test('historical text creator identities remain exact and tenant scoped',async()=>{
  const legacyTask='legacy-task-A',legacyDelegation='legacy-delegation-A',legacyRevision='legacy-revision';
  await pool.query(`INSERT INTO sketch_revisions(tenant_id,site_id,revision_id,objective_id,task_id,delegation_id,
    fence_epoch,logical_key,input_fingerprint) VALUES($1,$2,$3,$4,$5,$6,0,'legacy-source',$7)`,
    [tenant,site,legacyRevision,objective,legacyTask,legacyDelegation,sha256('legacy-source')]);
  const blobId='legacy-source-blob',ref=await blobs.putPrivate({tenantId:tenant,blobId,bytes:sourceBytes});
  const legacySource=createSketchArtifactManifestV1({...source,artifactId:'legacy-source-artifact',
    revisionId:legacyRevision,taskId:legacyTask,delegationId:legacyDelegation,
    blob:{...source.blob,blobId}});
  await pool.query(`INSERT INTO sketch_blob_refs(tenant_id,blob_id,sha256,byte_length,mime_type,storage_ref,state)
    VALUES($1,$2,$3,$4,'application/json',$5,'committed')`,
    [tenant,blobId,legacySource.blob.sha256,sourceBytes.length,ref]);
  await pool.query(`INSERT INTO sketch_artifacts(tenant_id,site_id,revision_id,artifact_id,blob_id,kind,
    logical_key,manifest,manifest_hash) VALUES($1,$2,$3,$4,$5,'source_bundle','legacy-source',$6::jsonb,$7)`,
    [tenant,site,legacyRevision,legacySource.artifactId,blobId,JSON.stringify(legacySource),legacySource.manifestHash]);
  const {candidateHash:unusedCandidateHash,...candidateFields}=candidate;
  const legacyCandidate=createSketchPublicationCandidateV1({...candidateFields,sourceRevisionId:legacyRevision,
    sourceArtifactId:legacySource.artifactId,sourceManifestHash:legacySource.manifestHash});
  const {approvalHash:unusedApprovalHash,...approvalFields}=approval;
  const legacyApproval=createSketchPublicationApprovalV1({...approvalFields,
    candidateHash:legacyCandidate.candidateHash,sourceRevisionId:legacyRevision,
    sourceArtifactId:legacySource.artifactId,sourceManifestHash:legacySource.manifestHash});
  const key=`sketch:activate:${legacyCandidate.candidateHash}`;
  const fp=fingerprint({phase:'activate',candidateHash:legacyCandidate.candidateHash,
    approvalHash:legacyApproval.approvalHash});
  await pool.query(`INSERT INTO max_external_action_claims(tenant_id,idempotency_key,action_kind,
    request_fingerprint,state,task_id,owner_token) VALUES($1,$2,'sketch_activate',$3,'claimed',$4,'fixture-owner')`,
    [tenant,key,fp,publicationTask]);
  const identity={...fields,receiptId:'legacy-receipt',sourceRevisionId:legacyRevision,
    sourceArtifactId:legacySource.artifactId,sourceCreatorTaskId:legacyTask,
    sourceCreatorDelegationId:legacyDelegation,sourceManifestHash:legacySource.manifestHash,
    candidateHash:legacyCandidate.candidateHash,candidateEnvelopeHash:fingerprint(legacyCandidate),
    logicalEffectKey:key,effectFingerprint:fp,claimKey:key,claimFingerprint:fp};
  const result=await store.receipt(auth,{fields:identity,payloadBytes:payload,
    candidate:legacyCandidate,candidateEnvelopeBytes:Buffer.from(canonical(legacyCandidate)),
    approval:legacyApproval,fence});
  assert.equal(result.receipt.sourceCreatorTaskId,legacyTask);
  assert.equal((await store.read(auth,{tenantId:tenant,receiptId:'legacy-receipt'})).receipt.sourceCreatorDelegationId,
    legacyDelegation);
  await assert.rejects(create({...identity,receiptId:'legacy-wrong-task',sourceCreatorTaskId:'other-task'},
    {candidate:legacyCandidate,candidateEnvelopeBytes:Buffer.from(canonical(legacyCandidate)),
      approval:legacyApproval}),{code:'sketch_receipt_source_binding'});
});
