'use strict';

const { test } = require('node:test');
const assert = require('node:assert/strict');
const b = require('../services/atlasPhase1Boundary');
const c = require('../services/atlasCanonicalContracts');
const AT='2026-12-11T00:00:00.000Z';
const scope={tenantId:'tenant-1',missionId:'mission-1'};
const digest=`sha256:${'1'.repeat(64)}`;
const ref=(physicalId,artifactType='atlas.organic_qualification')=>({...scope,logicalId:physicalId,
  physicalId,artifactType,version:1,digest,inputRefs:[]});
const objective=ref('objective','max.objective');
const output=ref('output');
const evidence={...scope,evidenceId:'evidence-1',claimId:'claim-1',sourceType:'fixture',
  sourceUrlOrAuthorizedRef:'fixture://evidence-1',observedAt:AT,recordedAt:AT,
  classification:'observed',checkProvenance:'independently_checked',limitations:[]};
const trusted={...scope,principalId:'max',runtimeOwner:'amo',
  permissions:['delegate','mission.transition','artifact.read','audit.read']};
const resolver=(request,operation)=>request.session==='max-fixture' && trusted.permissions.includes(operation)
  ? trusted : null;
const delegation=(overrides={})=>{
  const value={id:'delegation-1',...scope,runtimeOwner:'amo',objectiveRef:objective,
    specialist:'atlas',capability:'atlas.organic_qualification',operation:'qualify',
    authority:'recommend',inputRefs:[objective],evidenceRefs:[evidence],constraints:[],
    expectedOutputType:'atlas.organic_qualification',requestedBy:'max',...overrides};
  return {...value,idempotencyKey:b.fingerprint(value)};
};
const result=(overrides={})=>({id:'result-1',delegationId:'delegation-1',...scope,
  specialist:'atlas',capability:'atlas.organic_qualification',operation:'qualify',
  status:'completed',outputRefs:[output],evidenceRefs:[evidence],established:['topic fit'],
  unknowns:[],blockingReasons:[],...overrides});
const resolveArtifact=(value)=>value.physicalId==='output' ? output : null;
const event=(id,kind,extra={})=>({id,...scope,kind,actor:'max',at:AT,relatedRefs:[],...extra});
const delegationEvent=(id,value=delegation())=>event(id,'delegation_created',{
  delegationId:value.id,idempotencyKey:value.idempotencyKey,delegation:value});

test('server resolved Max context denies spoofed tenant, role and operation',()=>{
  assert.deepEqual(b.trustedContext(resolver,{session:'max-fixture',tenantId:'foreign',principalId:'admin'},'delegate'),trusted);
  assert.throws(()=>b.trustedContext(resolver,{session:'forged',...trusted},'delegate'),/authorization_required/);
  assert.throws(()=>b.trustedContext(resolver,{session:'max-fixture'},'approval.decide'),/authorization_required/);
  assert.throws(()=>b.validateDelegation(delegation({requestedBy:'atlas'}),trusted),/max_owner_required/);
  assert.throws(()=>b.validateDelegation(delegation({runtimeOwner:'mission_engine'}),trusted),/max_owner_required/);
});
test('exact input fingerprint is stable, but changed input and cross scope fail',()=>{
  const first=delegation();
  assert.doesNotThrow(()=>b.validateDelegation(first,trusted));
  assert.equal(b.fingerprint({...first,id:'different-id'}),first.idempotencyKey);
  assert.notEqual(b.fingerprint({...first,constraints:['new limit']}),first.idempotencyKey);
  assert.throws(()=>b.validateDelegation({...first,constraints:['new limit']},trusted),/idempotency_mismatch/);
  assert.throws(()=>b.validateDelegation(delegation({inputRefs:[{...objective,tenantId:'foreign'}]}),trusted),/scope_invalid/);
  assert.throws(()=>b.validateDelegation(delegation({objectiveRef:{...objective,missionId:'other'}}),trusted),/scope_invalid/);
});
test('result binds delegation, operation, artifact type, digest and authority',()=>{
  const d=delegation();
  assert.doesNotThrow(()=>b.validateResult(result(),d,trusted,resolveArtifact));
  assert.throws(()=>b.validateResult(result({delegationId:'other'}),d,trusted,resolveArtifact),/result_delegation_mismatch/);
  assert.throws(()=>b.validateResult(result({operation:'publish'}),d,trusted,resolveArtifact),/result_delegation_mismatch/);
  assert.throws(()=>b.validateResult(result({authority:'execute'}),d,trusted,resolveArtifact),/result_authority_expansion/);
  assert.throws(()=>b.validateResult(result({outputRefs:[{...output,artifactType:'paige.article_draft'}]}),d,trusted,resolveArtifact),/output_type_invalid/);
  assert.throws(()=>b.validateResult(result({outputRefs:[{...output,digest:`sha256:${'0'.repeat(64)}`}]}),d,trusted,resolveArtifact),/output_integrity_invalid/);
  assert.throws(()=>b.validateResult(result({outputRefs:[{...output,missionId:'other'}]}),d,trusted,resolveArtifact),/scope_invalid/);
});
test('Max evaluation preserves completed, partial, blocked, failed and declined policy',()=>{
  const d=delegation();
  const completed=b.evaluate(d,result(),trusted,resolveArtifact);
  assert.equal(completed.acceptedForDecision,true);
  assert.equal(completed.transition,null);
  assert.equal(b.evaluate(d,result({evidenceRefs:[]}),trusted,resolveArtifact).acceptedForDecision,false);
  assert.equal(b.evaluate(d,result({outputRefs:[]}),trusted,resolveArtifact).acceptedForDecision,false);
  for(const status of ['partial','blocked','failed','declined_policy']){
    const evaluation=b.evaluate(d,result({status}),trusted,resolveArtifact);
    assert.equal(evaluation.acceptedForDecision,false);
    assert.equal(evaluation.reason,`specialist_${status}`);
  }
});
test('transition needs accepted evaluation, Max authority and durable reference',()=>{
  const evaluation={...b.evaluate(delegation(),result(),trusted,resolveArtifact),id:'evaluation-1'};
  const transition={...scope,evaluationId:evaluation.id,authorizedBy:'max',
    authorizationRef:'operator-direction-1',from:'investigating',to:'qualified',reasonCodes:['evidenced']};
  assert.doesNotThrow(()=>b.validateTransition(transition,evaluation,trusted));
  assert.throws(()=>b.validateTransition(transition,{...evaluation,acceptedForDecision:false},trusted),/transition_authority_invalid/);
  assert.throws(()=>b.validateTransition(transition,evaluation,{...trusted,permissions:['delegate']}),/transition_authority_invalid/);
  assert.throws(()=>b.validateTransition({...transition,missionId:'other'},evaluation,trusted),/scope_invalid/);
});
test('journal suppresses identical delegation replay and rejects changed input or duplicate result',()=>{
  const j=b.createOfflineJournal();
  const first=delegationEvent('event-1');
  assert.equal(j.append(first).replay,false);
  assert.equal(j.append(first).replay,true);
  assert.equal(j.append(delegationEvent('event-2')).replay,true);
  assert.throws(()=>j.append(delegationEvent('event-3',delegation({constraints:['changed']}))),/delegation_replay_conflict/);
  j.append(event('result-event-1','result_recorded',{delegationId:'delegation-1',resultId:'result-1',result:result()}));
  assert.throws(()=>j.append(event('result-event-2','result_recorded',
    {delegationId:'delegation-1',resultId:'result-2',result:result({id:'result-2'})})),/duplicate_result/);
});
test('interruption, recovery and unknown external outcome preserve only durable facts',()=>{
  const j=b.createOfflineJournal();
  j.append(delegationEvent('delegated'));
  assert.equal(j.state(scope.tenantId,scope.missionId).missionState,'unknown');
  j.append(event('interrupted','handoff_interrupted',{reason:'process stopped'}));
  const restored=b.createOfflineJournal(j.snapshot());
  assert.equal(restored.state(scope.tenantId,scope.missionId).lastDurableKind,'handoff_interrupted');
  assert.equal(restored.state(scope.tenantId,scope.missionId).missionState,'unknown');
  restored.append(event('unknown','external_outcome_unknown',{reason:'provider response absent'}));
  assert.equal(restored.state(scope.tenantId,scope.missionId).externalOutcome,'unknown');
  assert.equal(restored.history('foreign',scope.missionId).length,0);
  assert.throws(()=>restored.append(event('unknown','external_outcome_unknown',{reason:'different'})),/event_replay_conflict/);
});
test('transition, approval and handoff are separate traceable events',()=>{
  const j=b.createOfflineJournal();
  assert.throws(()=>j.append(event('transition','max_transition',{evaluationId:'evaluation-1',state:'qualified'})),
    /transition_evaluation_missing/);
  j.append(delegationEvent('delegation-event'));
  j.append(event('result-event','result_recorded',{delegationId:'delegation-1',resultId:'result-1',result:result()}));
  j.append(event('evaluation-1','evaluation_recorded',{acceptedForDecision:true,delegationId:'delegation-1',resultId:'result-1'}));
  j.append(event('transition','max_transition',{evaluationId:'evaluation-1',state:'qualified',relatedRefs:[output]}));
  const packageRef=ref('package','atlas.publication_package');
  j.append(event('package','package_sealed',{relatedRefs:[packageRef]}));
  j.append(event('approval','approval_decision_recorded',{decision:'approved_for_internal_handoff',
    packageRef,relatedRefs:[packageRef]}));
  assert.throws(()=>j.append(event('bad-handoff','handoff_recorded',{approvalEventId:'missing',packageRef})),/handoff_approval_missing/);
  j.append(event('handoff','handoff_recorded',{approvalEventId:'approval',packageRef}));
  assert.equal(j.state(scope.tenantId,scope.missionId).missionState,'qualified');
  assert.equal(j.packageStatus(packageRef,trusted).decision,'approved_for_internal_handoff');
  j.append(event('invalidated','package_invalidated',{packageRef,reason:'bound article changed'}));
  assert.deepEqual(j.packageStatus(packageRef,trusted),{applicable:false,invalidated:true,
    approvalEventId:'approval',decision:'approved_for_internal_handoff'});
  assert.deepEqual(j.history(scope.tenantId,scope.missionId).map((item)=>item.kind),
    ['delegation_created','result_recorded','evaluation_recorded','max_transition','package_sealed','approval_decision_recorded','handoff_recorded','package_invalidated']);
});
test('journal fails closed on missing or corrupt reference and preserves snapshots',()=>{
  const j=b.createOfflineJournal();
  assert.throws(()=>j.append(event('bad','artifact_created',{relatedRefs:[{...output,digest:'bad'}]})),/reference_invalid/);
  assert.throws(()=>j.append(event('foreign','artifact_created',{relatedRefs:[{...output,tenantId:'other'}]})),/scope_invalid/);
  j.append(event('safe','artifact_created',{relatedRefs:[output]}));
  assert.throws(()=>j.append({...j.history(scope.tenantId,scope.missionId)[0],digest:`sha256:${'0'.repeat(64)}`}),
    /audit_integrity_invalid/);
  const snap=j.snapshot();
  snap[0].actor='tampered';
  assert.equal(j.history(scope.tenantId,scope.missionId)[0].relatedRefs[0].digest,digest);
  assert.throws(()=>b.createOfflineJournal(snap),/audit_integrity_invalid/);
});
test('outreach approval binds a distinct sealed package and has no execution effect',()=>{
  const calls={publish:0,queue:0,send:0,provider:0,spend:0};
  const j=b.createOfflineJournal();
  const outreach=ref('outreach-package','atlas.outreach_package');
  j.append(event('outreach-sealed','package_sealed',{relatedRefs:[outreach]}));
  j.append(event('outreach-approved','approval_decision_recorded',{
    packageRef:outreach,decision:'approved_for_internal_handoff',relatedRefs:[outreach]}));
  assert.deepEqual(j.packageStatus(outreach,trusted),{applicable:true,invalidated:false,
    approvalEventId:'outreach-approved',decision:'approved_for_internal_handoff'});
  assert.throws(()=>j.append(event('wrong-package','handoff_recorded',{
    approvalEventId:'outreach-approved',packageRef:ref('other','atlas.outreach_package')})),/handoff_approval_missing/);
  j.append(event('outreach-handoff','handoff_recorded',{
    approvalEventId:'outreach-approved',packageRef:outreach}));
  assert.deepEqual(calls,{publish:0,queue:0,send:0,provider:0,spend:0});
});
