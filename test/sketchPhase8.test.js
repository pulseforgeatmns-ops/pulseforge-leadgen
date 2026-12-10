'use strict';
const {test}=require('node:test');
const assert=require('node:assert/strict');
const fs=require('node:fs');const path=require('node:path');
const {fingerprintSketchRequest}=require('../packages/max/sketch/Contract');
const {createSketchArtifactManifestV1,sha256}=require('../packages/max/sketch/ArtifactManifest');
const {createSketchPublicationApprovalV1,createSketchPublicationCandidateV1}=require('../packages/max/sketch/PublicationContracts');
const {createControlledPublicationAdapter}=require('../packages/max/sketch/ControlledPublicationAdapter');
const {executeControlledPublication,reconcileControlledPublication}=require('../packages/max/sketch/PublicationRehearsal');
const {publicationReview}=require('../packages/max/sketch/PublicationReview');
const {SketchPublicationJournal}=require('../packages/max/sketch/PublicationJournal');
const H='a'.repeat(64),FUTURE='2030-01-01T00:00:00.000Z';
const clone=x=>JSON.parse(JSON.stringify(x));
function writeEvidence(name,value){if(process.env.SKETCH_EVIDENCE_DIR)fs.writeFileSync(path.join(process.env.SKETCH_EVIDENCE_DIR,name),JSON.stringify(value,null,2)+'\n');}
function fixture(options={}) {
 const bytes=Buffer.from('{"schemaVersion":"sketch.render.source.v1","pages":[{"path":"/","html":"<h1>Fixture</h1>"}]}');
 const manifest=createSketchArtifactManifestV1({artifactId:'source-1',kind:'source_bundle',tenantId:'1',objectiveId:'objective-1',
  taskId:'source-task',delegationId:'source-delegation',siteId:'site-1',revisionId:'rev-1',parentArtifactId:null,
  blob:{blobId:'blob-source-1',sha256:sha256(bytes),bytes:bytes.length,mimeType:'application/json'},createdAt:'2026-12-10T00:00:00Z'});
 const candidate=createSketchPublicationCandidateV1({candidateId:'candidate-1',tenantId:'1',objectiveId:'objective-1',siteId:'site-1',operation:options.operation||'publish',
  sourceRevisionId:'rev-1',sourceArtifactId:'source-1',sourceManifestHash:manifest.manifestHash,sourceContentHash:manifest.blob.sha256,
  destinationId:'destination-1',environmentId:'isolated_test',routes:['/'],expectedLiveDeploymentId:options.liveId||null,
  previousDeploymentId:options.previousId||null,proposedChanges:['Replace the controlled fixture page'],
  paigeMessageRefs:[{id:'copy-1',revision:'1',hash:H}],verificationPlan:{routes:['/'],viewports:['desktop','tablet','mobile'],navigation:true,safeInteractions:true,assets:true,accessibility:true},
  knownRisks:[],unresolvedBlockers:[]});
 const approval=createSketchPublicationApprovalV1({approvalId:'approval-1',tenantId:'1',objectiveId:'objective-1',siteId:'site-1',
  actor:{id:'operator-1',role:'admin',tenantId:'1'},operation:candidate.operation,candidateHash:candidate.candidateHash,sourceRevisionId:'rev-1',sourceArtifactId:'source-1',
  sourceManifestHash:manifest.manifestHash,sourceContentHash:manifest.blob.sha256,destinationId:'destination-1',environmentId:'isolated_test',
  expectedLiveDeploymentId:candidate.expectedLiveDeploymentId,previousDeploymentId:candidate.previousDeploymentId,
  taskId:'task-1',delegationId:'delegation-1',fenceEpoch:1,issuedAt:'2026-01-01T00:00:00.000Z',expiresAt:FUTURE,revokedAt:null});
 const request={schemaVersion:'sketch.execution.v1',requestId:'cer_sketch_publish',delegationId:'delegation-1',taskId:'task-1',tenantId:'1',
  objective:{id:'objective-1',contractVersion:1,instruction:'Publish approved site',successPredicateRefs:['predicate-1'],deadlineAt:FUTURE},
  actor:{id:'operator-1',role:'admin',authorizedTenantId:'1'},source:'workspace',capability:'approved_publication',authority:'execute_after_approval',
  target:{siteId:'site-1',canonicalDestinationId:'destination-1',routeSet:['/'],environmentId:'isolated_test'},
  baseline:{siteRevisionId:'rev-1',contentHash:manifest.blob.sha256,parentArtifactId:'source-1'},
  context:{brandSnapshotRef:'brand-1',brandSnapshotHash:H,paigeMessageRefs:[{id:'copy-1',revision:'1',hash:H}],evidenceRefs:[],operatorDirectionRef:null,constraintsRef:'constraints-1'},
  limits:{budgetAuthorizationRef:'budget-1',currency:'USD',maximumChargeMicros:'0',maximumProviderCalls:0,maximumRevisionIterations:0,deadlineAt:FUTURE},
  publication:{operation:candidate.operation,approvalId:approval.approvalId,approvedManifestHash:manifest.manifestHash,
   approvedArtifactHash:manifest.blob.sha256,approvedDestinationId:'destination-1',expiresAt:FUTURE},
  idempotency:{logicalKey:'sketch:publication:1',requestFingerprint:H}};
 request.idempotency.requestFingerprint=fingerprintSketchRequest(request);
 const ledgerRows=new Map(), ledger={dispatches:0,
  async claim({tenantId,idempotencyKey,requestFingerprint}){const key=`${tenantId}:${idempotencyKey}`,prior=ledgerRows.get(key);
   if(prior){if(prior.fingerprint!==requestFingerprint)return {outcome:'blocked',code:'idempotency_key_reused'};
    return prior.state==='verified'||prior.state==='provider_acknowledged'?{outcome:'replay',receipt:clone(prior)}:{outcome:'blocked',code:'external_action_outcome_unknown'};}
   ledgerRows.set(key,{state:'claimed',fingerprint:requestFingerprint});return {outcome:'claimed',ownerToken:'ledger-owner'};},
  async markDispatchAttempted({tenantId,idempotencyKey,taskFence}){assert.equal(taskFence.taskId,'task-1');const row=ledgerRows.get(`${tenantId}:${idempotencyKey}`);assert.equal(row.state,'claimed');row.state='dispatch_attempted';this.dispatches++;},
  async recordProviderResult({tenantId,idempotencyKey},result){assert.equal(result.success,true);ledgerRows.get(`${tenantId}:${idempotencyKey}`).state='provider_acknowledged';},
  async markOutcomeUnknown({tenantId,idempotencyKey}){ledgerRows.get(`${tenantId}:${idempotencyKey}`).state='outcome_unknown';},
  async releaseUndispatched({tenantId,idempotencyKey}){ledgerRows.get(`${tenantId}:${idempotencyKey}`).state='abandoned_not_dispatched';},
  async reconcile({tenantId,idempotencyKey,resolution,evidence}){assert.ok(evidence.evidenceHash);ledgerRows.get(`${tenantId}:${idempotencyKey}`).state=resolution;}};
 const records=new Map(),journal={async get({tenantId,candidateHash}){return records.get(`${tenantId}:${candidateHash}`)||null;},
  async append(record){const saved=Object.freeze(clone(record));records.set(`${record.tenantId}:${record.candidateHash}`,saved);return saved;}};
 let admission=true,actor=true,owner=true,storedApproval=approval;
 const adapter=createControlledPublicationAdapter({tenantId:'1',destinationId:'destination-1',environmentId:'isolated_test',
  initialDeployment:options.initialDeployment||null,historicalDeployments:options.historicalDeployments||[],failure:options.failure||null});
 const deps={request,approval,candidate,fence:{taskId:'task-1',ownershipToken:'task-owner',fenceEpoch:1},adapter,ledger,journal,
  probe:{async inspect({candidate:observedCandidate,deployment}){return {deploymentId:deployment.deploymentId,
    sourceContentHash:observedCandidate.sourceContentHash,routes:[...observedCandidate.routes],viewports:['desktop','tablet','mobile'],
    navigation:options.failure?.verification==='navigation'?'fail':'pass',safeInteractions:'pass',assets:'pass',accessibility:'pass',responsive:'pass',
    screenshotHashes:[H,H,H]};}},
  canonicalAdmission:{async assertAdmitted(){return admission;}},actorAuthority:{async assertAuthorized(){return actor;}},
  approvalStore:{async loadApproval(){return storedApproval;}},
  taskOwner:{async requireOwner(){if(!owner)throw Error('durable_task_fenced');return {id:'task-1',tenantId:'1',objectiveId:'objective-1',fenceEpoch:1,ownershipToken:'task-owner'};}},
  sourceStore:{async getArtifact(){return {manifest,bytes};}}};
 return {deps,adapter,ledger,journal,manifest,setAdmission:x=>admission=x,setActor:x=>actor=x,setOwner:x=>owner=x,
  setStoredApproval:x=>storedApproval=x};
}
const run=f=>executeControlledPublication(f.deps);
test('exact contracts reject expired, revoked, changed source, destination and unknown fields',async()=>{
 const f=fixture();assert.equal(Object.isFrozen(f.deps.approval),true);assert.equal(Object.isFrozen(f.deps.candidate),true);
 for(const [field,change] of [['revoked',a=>{a.revokedAt='2026-12-09T00:00:00Z';}],['source',a=>{a.sourceManifestHash=H;}],['destination',a=>{a.destinationId='other';}],['unknown',a=>{a.extra=true;}]]){
  const a=clone(f.deps.approval);change(a);await assert.rejects(executeControlledPublication({...f.deps,approval:a}),/publication/ ,field);
 }
 await assert.rejects(executeControlledPublication({...f.deps,now:Date.parse(FUTURE)}),/sketch_approval_expired/);
 const {approvalHash:ignoredHash,...approvalFields}=f.deps.approval;
 const wrongSource=createSketchPublicationApprovalV1({...approvalFields,sourceContentHash:H});
 await assert.rejects(executeControlledPublication({...f.deps,approval:wrongSource}),/sketch_publication_binding/);
 const wrongDestination=createSketchPublicationApprovalV1({...approvalFields,destinationId:'other'});
 await assert.rejects(executeControlledPublication({...f.deps,approval:wrongDestination}),/sketch_publication_binding/);
 const revoked=createSketchPublicationApprovalV1({...approvalFields,revokedAt:'2026-12-09T00:00:00Z'});
 await assert.rejects(executeControlledPublication({...f.deps,approval:revoked}),/sketch_approval_revoked/);
 const bad=clone(f.deps.candidate);bad.routes=['https://example.test'];assert.throws(()=>createSketchPublicationCandidateV1(bad),/publication/);
});
test('controlled publish verifies independently, persists review evidence and replays without effects',async()=>{
 const f=fixture();const first=await run(f);
 assert.equal(first.state,'verified');assert.equal(first.verification.state,'verified');assert.equal(f.adapter.metrics().activate,1);
 assert.equal(f.ledger.dispatches,2);
 const view=publicationReview(first,{tenantId:'1',objectiveId:'objective-1',siteId:'site-1',revisionId:'rev-1'});
 assert.equal(view.verified,true);
 const replay=await run(f);assert.equal(replay.replay,true);assert.equal(f.adapter.metrics().activate,1);
 writeEvidence('publication-rehearsal.json',{state:first.state,operation:first.operation,candidateHash:first.candidateHash,
  approvalHash:first.approvalHash,deploymentId:first.deploymentId,receiptHash:first.receiptHash,
  verificationHash:first.verification.evidenceHash,ledgerDispatches:f.ledger.dispatches,adapterCalls:f.adapter.metrics(),replayWithoutNewEffect:replay.replay});
 const tampered=clone(first);tampered.verification.checks.navigation=false;
 assert.equal(publicationReview(tampered,{tenantId:'1',objectiveId:'objective-1',siteId:'site-1',revisionId:'rev-1'}).verified,false);
});
test('canonical admission, actor policy, persisted approval, task fence and source integrity fail closed',async()=>{
 for(const kind of ['admission','actor','owner','approval','source','adapter']){
  const f=fixture();if(kind==='admission')f.setAdmission(false);if(kind==='actor')f.setActor(false);if(kind==='owner')f.setOwner(false);
  if(kind==='approval')f.setStoredApproval({...f.deps.approval,revokedAt:'2026-12-09T00:00:00Z'});
  if(kind==='source')f.deps.sourceStore.getArtifact=async()=>({manifest:f.manifest,bytes:Buffer.from('tampered')});
  if(kind==='adapter')f.deps.adapter={kind:'sketch_controlled_fixture'};
  await assert.rejects(run(f));assert.equal(f.adapter.metrics?.().activate||0,0,kind);
 }
});
test('stale live baseline, duplicate key and concurrent claim block activation',async()=>{
 const f=fixture({initialDeployment:{deploymentId:'other',tenantId:'1',destinationId:'destination-1',environmentId:'isolated_test'}});
 await assert.rejects(run(f),/sketch_stale_baseline/);assert.equal(f.adapter.metrics().activate,0);
 const g=fixture();g.deps.ledger.claim=async()=>({outcome:'blocked',code:'external_action_in_progress'});
 const blocked=await run(g);assert.equal(blocked.state,'uncertain');assert.equal(g.adapter.metrics().stage,0);
 const h=fixture();h.deps.ledger.claim=async()=>({outcome:'blocked',code:'idempotency_key_reused'});
 const conflict=await run(h);assert.equal(conflict.reason,'idempotency_key_reused');assert.equal(h.adapter.metrics().activate,0);
});
test('ambiguous stage and activation never auto-repeat, explicit inspection reconciles activation',async()=>{
 const stage=fixture({failure:{stage:'after_effect'}});const a=await run(stage);assert.equal(a.state,'uncertain');assert.equal(a.phase,'stage');
 const again=await run(stage);assert.equal(again.state,'uncertain');assert.equal(stage.adapter.metrics().stage,1);
 const stageReconciled=await reconcileControlledPublication({candidate:stage.deps.candidate,approval:stage.deps.approval,
  journal:stage.journal,ledger:stage.ledger,adapter:stage.adapter,probe:stage.deps.probe,reconciler:'operator-1',
  reviewAuthority:{async assertReconciliation(){return true;}}});
 assert.equal(stageReconciled.state,'approved');
 const resumed=await run(stage);assert.equal(resumed.state,'verified');assert.equal(stage.adapter.metrics().stage,1);
 const activation=fixture({failure:{activate:'after_effect'}});const b=await run(activation);
 assert.equal(b.state,'uncertain');assert.equal(b.phase,'activate');assert.equal(activation.adapter.metrics().activate,1);
 const replay=await run(activation);assert.equal(replay.state,'uncertain');assert.equal(activation.adapter.metrics().activate,1);
 const reconciled=await reconcileControlledPublication({candidate:activation.deps.candidate,approval:activation.deps.approval,
  journal:activation.journal,ledger:activation.ledger,adapter:activation.adapter,probe:activation.deps.probe,
  reconciler:'operator-1',reviewAuthority:{async assertReconciliation(){return true;}}});
 assert.equal(reconciled.state,'verified');assert.equal(activation.adapter.metrics().activate,1);
 writeEvidence('uncertain-reconciliation.json',{initialState:b.state,phase:b.phase,replayState:replay.state,
  activationCallsBeforeAndAfter:activation.adapter.metrics().activate,reconciledState:reconciled.state,
  evidenceHash:reconciled.verification.evidenceHash});
});
test('independent failure leaves live unverified; rollback needs separate exact approval and restores prior deployment',async()=>{
 const bad=fixture({failure:{verification:'navigation'}});const result=await run(bad);
 assert.equal(result.state,'live_unverified');assert.equal(result.verification.checks.navigation,false);
 assert.equal(publicationReview(result,{tenantId:'1',objectiveId:'objective-1',siteId:'site-1',revisionId:'rev-1'}).verified,false);
 const prior={deploymentId:'old',tenantId:'1',destinationId:'destination-1',environmentId:'isolated_test',sourceRevisionId:'rev-1',
  sourceManifestHash:bad.manifest.manifestHash,sourceContentHash:bad.manifest.blob.sha256,routes:['/'],viewports:['desktop','tablet','mobile'],
  navigation:'pass',safeInteractions:'pass',assets:'pass',accessibility:'pass'};
 const current={...prior,deploymentId:'current',sourceRevisionId:'rev-2'};
 const rollback=fixture({operation:'rollback',liveId:'current',previousId:'old',initialDeployment:current,historicalDeployments:[prior]});
 const restored=await run(rollback);assert.equal(restored.state,'verified');assert.equal(restored.deploymentId,'old');
 assert.equal((await rollback.adapter.inspectDestination(rollback.deps.candidate)).liveDeploymentId,'old');
 writeEvidence('rollback-rehearsal.json',{state:restored.state,operation:restored.operation,expectedBaseline:'current',
  restoredDeploymentId:restored.deploymentId,receiptHash:restored.receiptHash,verificationHash:restored.verification.evidenceHash,
  adapterCalls:rollback.adapter.metrics()});
 const uncertain=fixture({operation:'rollback',liveId:'current',previousId:'old',initialDeployment:current,historicalDeployments:[prior],failure:{activate:'after_effect'}});
 const attempted=await run(uncertain);assert.equal(attempted.state,'uncertain');assert.equal(uncertain.adapter.metrics().activate,1);
 const repeat=await run(uncertain);assert.equal(repeat.state,'uncertain');assert.equal(uncertain.adapter.metrics().activate,1);
});
test('missing independent browser probe cannot mark provider acknowledgement verified',async()=>{
 const f=fixture();f.deps.probe=null;const outcome=await run(f);
 assert.equal(outcome.state,'live_unverified');assert.equal(outcome.verification.checks.responsive,false);
});
test('cross-tenant approval and source are refused before controlled destination effects',async()=>{
 const f=fixture();const a=clone(f.deps.approval);a.tenantId='2';
 await assert.rejects(executeControlledPublication({...f.deps,approval:a}));assert.equal(f.adapter.metrics().activate,0);
 const g=fixture();g.deps.sourceStore.getArtifact=async()=>({manifest:{...g.manifest,tenantId:'2'},bytes:Buffer.from('x')});
 await assert.rejects(run(g));assert.equal(g.adapter.metrics().stage,0);
});
test('append-only journal read is tenant scoped and detects altered evidence',async()=>{
 const rows=[];const db={async query(sql,params){if(sql.includes('INSERT INTO')){rows.push({detail:JSON.parse(params[7]),detail_hash:params[8],event_id:rows.length+1});return {rows:[{event_id:rows.length}]};}
  return {rows:rows.length?[rows.at(-1)]:[]};}};
 const journal=new SketchPublicationJournal(db),f=fixture();
 const record={tenantId:'1',objectiveId:'objective-1',siteId:'site-1',sourceRevisionId:'rev-1',candidateHash:f.deps.candidate.candidateHash,
  approvalHash:f.deps.approval.approvalHash,state:'prepared'};
 await journal.append(record);
 assert.equal((await journal.get({tenantId:'1',candidateHash:record.candidateHash})).state,'prepared');
 assert.equal((await journal.latest({tenantId:'1',objectiveId:'objective-1',siteId:'site-1',sourceRevisionId:'rev-1'})).state,'prepared');
 await assert.rejects(journal.get({tenantId:'2',candidateHash:record.candidateHash}),/integrity/);
 rows[0].detail.state='verified';
 await assert.rejects(journal.get({tenantId:'1',candidateHash:record.candidateHash}),/integrity/);
 await assert.rejects(journal.latest({tenantId:'1',objectiveId:'objective-1',siteId:'site-1',sourceRevisionId:'rev-1'}),/integrity/);
});
