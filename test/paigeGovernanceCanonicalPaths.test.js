'use strict';
// Reproduces the three development governance gaps without model or database calls.
const {test}=require('node:test');
const assert=require('node:assert/strict');
const Module=require('node:module');
const originalLoad=Module._load;
Module._load=function(request,parent,isMain){if(request==='axios')return {};return originalLoad.call(this,request,parent,isMain);};
const {composeGovernedOutreach}=require('../services/paigeGovernedOutreachComposer');
const {evaluateOutreachMessage}=require('../services/outreachMessageEvaluation');
const {evaluateFacilityBuyerCandidate,applyFacilityBuyerQualification}=require('../services/acquisitionFacilityBuyerQualification');
const {loadPaigeEvidenceAuthority}=require('../services/paigeEvidenceAuthority');
const {statementHash}=require('../services/paigeGovernancePolicy');
const {checkScopedEvidence}=require('../services/paigeGovernancePolicy');
const {recordHash}=require('../services/acquisitionCandidateDecision');
const {applyAnchorGovernedPaigeComposition}=require('../services/anchorGovernedPaigePipeline');

test('N01: governed composer output is blocked when its guarantee lacks an evidence-bound claim',async()=>{
  const text=JSON.stringify({subject:'Cost review',body:'We guarantee a 30% cost reduction.'});
  const result=await composeGovernedOutreach({tenantId:'10',company:{name:'Synthetic Company'}},
    {deps:{createGeminiClient:()=>({generateContent:async()=>({candidates:[{content:{parts:[{text}]}}],usageMetadata:{promptTokenCount:1,totalTokenCount:2}})})}});
  assert.equal(result.ok,true);
  const evaluation=evaluateOutreachMessage(result.message,{tenantId:'10',tenantKnowledge:{tenantId:'10',approvedClaims:[]}});
  assert.equal(evaluation.ok,false);
  assert.ok(evaluation.failures.includes('claim_evidence_binding_required'));
});
test('N02: buyer qualification rejects foreign-tenant evidence before persistence',()=>{
  const statement='Facilities director oversees the new service review';
  const r=evaluateFacilityBuyerCandidate({candidateId:'c1',name:'Synthetic Company',facilityBuyer:true,
    targetingRationale:statement,evidence:[
      {tenantId:'99',candidateId:'c1',source:'foreign_private_record',statement,kind:'facility_operator'},
      {tenantId:'99',candidateId:'c1',source:'foreign_private_record_2',statement:'Cleaning contract review is active',kind:'purchasing_signal'},
    ]},{tenantId:'10'});
  assert.equal(r.eligible,false);
  assert.equal(r.code,'cross_tenant_evidence');
  assert.deepEqual(r.record.evidence,[]);
});
test('N04: verified cancellation blocks qualification and event claim',()=>{
  const statement='Facilities director oversees a planned expansion';
  const r=evaluateFacilityBuyerCandidate({candidateId:'c2',name:'Synthetic Company',facilityBuyer:true,
    targetingRationale:statement,evidence:[
      {id:'ev1',tenantId:'10',candidateId:'c2',source:'verified_notice',statement,kind:'facility_operator',eventId:'e1',status:'cancelled',observedAt:'2026-12-08'},
      {id:'ev2',tenantId:'10',candidateId:'c2',source:'verified_notice_2',statement:'Cleaning contract review is active',kind:'purchasing_signal'},
    ]},{tenantId:'10',evidenceAuthority:[
      {id:'ev1',tenantId:'10',candidateId:'c2',statementHash:statementHash(statement),verified:true},
      {id:'ev2',tenantId:'10',candidateId:'c2',statementHash:statementHash('Cleaning contract review is active'),verified:true},
    ],authoritativeEvents:[{eventId:'e1',tenantId:'10',candidateId:'c2',verified:true,status:'cancelled',verifiedAt:'2026-12-08'}],now:'2026-12-08T12:00:00Z'});
  assert.equal(r.eligible,false);
  assert.equal(r.code,'trigger_not_current');
  const evaluation=evaluateOutreachMessage({subject:'Your event',body:'Your planned expansion is coming up next week.'},{tenantId:'10',now:'2026-12-08T12:00:00Z',authoritativeTrigger:{tenantId:'10',verified:true,status:'cancelled',verifiedAt:'2026-12-08'}});
  assert.equal(evaluation.ok,false);
  assert.ok(evaluation.failures.includes('trigger_authority_or_freshness_required'));
});
test('current tenant-scoped non-event evidence and ordinary copy remain eligible',()=>{
  const statement='Facilities director oversees routine vendor review';
  const r=evaluateFacilityBuyerCandidate({candidateId:'c3',facilityBuyer:true,targetingRationale:statement,evidence:[
    {id:'ev1',tenantId:'10',candidateId:'c3',source:'tenant_record_1',statement,kind:'facility_operator'},
    {id:'ev2',tenantId:'10',candidateId:'c3',source:'tenant_record_2',statement:'Cleaning contract review is active',kind:'purchasing_signal'},
  ]},{tenantId:'10',evidenceAuthority:[
    {id:'ev1',tenantId:'10',candidateId:'c3',statementHash:statementHash(statement),verified:true},
    {id:'ev2',tenantId:'10',candidateId:'c3',statementHash:statementHash('Cleaning contract review is active'),verified:true},
  ]});
  assert.equal(r.eligible,true);
  assert.equal(evaluateOutreachMessage({subject:'Scope question',body:'Would it help to compare the written scope for your next vendor review?'},{tenantId:'10'}).ok,true);
});
test('governed Anchor path blocks a foreign fact in a persisted tenant-matched decision before a model request',async()=>{
  const record={tenantId:'10',candidateId:'c4',evidence:[{id:'ev4',tenantId:'99',candidateId:'c4',source:'private',statement:'Foreign tenant fact'}]};
  const pool={query:async sql=>sql.includes('to_regclass')?{rows:[{t:'acquisition_candidate_decisions'}]}:{rows:[{
    tenant_id:'10',candidate_id:'c4',disposition:'pursue',record,record_hash:recordHash(record),
  }]}};
  const result=await applyAnchorGovernedPaigeComposition({mission:{tenantId:'10',policy:{anchorAcquisitionGates:true}},program:{},crmByProspectId:{}},
    {variants:[{candidateId:'c4',subject:'PENDING_GOVERNED_COMPOSE',body:'PENDING_GOVERNED_COMPOSE'}]},
    {pool,deps:{createGeminiClient:()=>{throw Error('model_must_not_run');}}});
  assert.equal(result.blocked,true);
  assert.ok(result.blockers.some(x=>x.code==='cross_tenant_evidence'));
});
test('newer verified cancellation supersedes an earlier active trigger',()=>{
  const statement='A second shift starts next quarter';
  const row={candidateId:'c5',evidence:[{id:'ev5',tenantId:'10',candidateId:'c5',source:'notice',statement,eventId:'e5'}]};
  const result=checkScopedEvidence(row,{tenantId:'10',candidateId:'c5',now:'2026-12-08T12:00:00Z',
    evidenceAuthority:[{id:'ev5',tenantId:'10',candidateId:'c5',statementHash:statementHash(statement),verified:true}],
    authoritativeEvents:[
      {eventId:'e5',tenantId:'10',candidateId:'c5',verified:true,status:'active',verifiedAt:'2026-12-05T00:00:00Z'},
      {eventId:'e5',tenantId:'10',candidateId:'c5',verified:true,status:'cancelled',verifiedAt:'2026-12-07T00:00:00Z'},
    ]});
  assert.equal(result.code,'trigger_not_current');
});
test('an unrelated approved sentence cannot authorize a guarantee',()=>{
  const result=evaluateOutreachMessage({subject:'Scope',body:'Our team offers site reviews. We guarantee a 30% reduction.'},
    {tenantId:'10',tenantKnowledge:{tenantId:'10',approvedClaims:[{
      tenantId:'10',status:'approved',statement:'Our team offers site reviews.',sourceRefs:['ref1'],
    }]},approvedClaimEvidence:[{id:'ref1',tenantId:'10',verified:true}]});
  assert.equal(result.ok,false);
  assert.ok(result.failures.includes('claim_evidence_binding_required'));
});
test('canonical qualification loads tenant-scoped evidence authority before pursuing',async()=>{
  const candidateId='c6',tenantId='10';
  const statements=['Facilities director oversees routine vendor review','Cleaning contract review is active'];
  const evidence=statements.map((statement,i)=>({id:`ev${i+1}`,tenantId,candidateId,
    source:'verified_notice',statement,kind:i?'purchasing_signal':'facility_operator'}));
  const queried=[];
  const pool={query:async(sql,args)=>{
    queried.push({sql,args});
    if(sql.includes('FROM knowledge_evidence'))return {rows:args[1].map((id,i)=>({id,
      tenant_id:tenantId,body:{candidateId,statement:statements[i]},
      metadata:{paigeEvidenceStatus:'verified',verifiedBy:'operator',
        sourceSystem:'crm',sourceRecordId:`source${i}`,verifiedAt:'2026-12-08T10:00:00Z'}}))};
    if(sql.includes('to_regclass'))return {rows:[{t:null}]};
    throw Error('unexpected_query');
  }};
  const result=await applyFacilityBuyerQualification({priorities:[{candidateId,facilityBuyer:true,
    targetingRationale:statements[0],evidence}]},{mission:{tenantId,id:'mission-test'},pool});
  assert.equal(result.rankedTargets.length,1);
  assert.ok(queried.some(q=>q.sql.includes('knowledge_evidence')&&q.args[0]===tenantId));
});
test('authority loader ignores a foreign-tenant row even if query result is contaminated',async()=>{
  const pool={query:async()=>({rows:[{id:'ev1',tenant_id:'99',body:{candidateId:'c7',statement:'Foreign private fact'},
    metadata:{paigeEvidenceStatus:'verified',verifiedBy:'operator',sourceSystem:'crm',
      sourceRecordId:'private',verifiedAt:'2026-12-08T10:00:00Z'}}]})};
  const result=await loadPaigeEvidenceAuthority(pool,{tenantId:'10',candidateId:'c7',
    row:{evidence:[{id:'ev1',tenantId:'10',candidateId:'c7',statement:'Foreign private fact'}]}});
  assert.deepEqual(result.evidenceAuthority,[]);
});
test('canonical qualification reads a newer verified cancellation and defers the trigger',async()=>{
  const tenantId='10',candidateId='c8';
  const statement='Facilities director oversees a planned expansion';
  const evidence=[{id:'trigger-source',tenantId,candidateId,source:'notice',statement,
    kind:'facility_operator',eventId:'expansion-1'},
    {id:'contract-source',tenantId,candidateId,source:'contract',
      statement:'Cleaning contract review is active',kind:'purchasing_signal'}];
  const metadata=(id,when)=>({paigeEvidenceStatus:'verified',verifiedBy:'operator',
    sourceSystem:'crm',sourceRecordId:id,verifiedAt:when});
  const pool={query:async(sql,args)=>{
    if(sql.includes('FROM knowledge_evidence')&&sql.includes("body->>'eventId'"))return {rows:[
      {id:'old-active',tenant_id:tenantId,body:{candidateId,eventId:'expansion-1',eventStatus:'active'},metadata:metadata('old','2026-12-05T00:00:00Z')},
      {id:'new-cancel',tenant_id:tenantId,body:{candidateId,eventId:'expansion-1',eventStatus:'cancelled'},metadata:metadata('new','2026-12-07T00:00:00Z')},
    ]};
    if(sql.includes('FROM knowledge_evidence'))return {rows:args[1].map(id=>({id,tenant_id:tenantId,
      body:{candidateId,statement:id==='trigger-source'?statement:'Cleaning contract review is active'},
      metadata:metadata(id,'2026-12-05T00:00:00Z')}))};
    if(sql.includes('to_regclass'))return {rows:[{t:null}]};
    throw Error('unexpected_query');
  }};
  const result=await applyFacilityBuyerQualification({priorities:[{candidateId,facilityBuyer:true,
    targetingRationale:statement,evidence}]},{mission:{tenantId,id:'mission-test'},pool});
  assert.equal(result.rankedTargets.length,0);
  assert.equal(result.qualificationHeld[0].reason,'trigger_not_current');
});
test('trigger claims require a current event bound to the same candidate',()=>{
  const message={subject:'Expansion',body:'Your expansion is coming up next quarter.'};
  const base={tenantId:'10',candidateId:'c9',now:'2026-12-08T12:00:00Z'};
  const trigger={tenantId:'10',candidateId:'c9',verified:true,status:'active',
    eventId:'expansion-9',verifiedAt:'2026-12-07T12:00:00Z'};
  assert.equal(evaluateOutreachMessage(message,{...base,authoritativeTrigger:trigger}).ok,true);
  const mismatched=evaluateOutreachMessage(message,{...base,
    authoritativeTrigger:{...trigger,candidateId:'other'}});
  assert.ok(mismatched.failures.includes('trigger_authority_or_freshness_required'));
});
test('governed Anchor path rechecks cancellation after a persisted pursue decision',async()=>{
  const candidateId='c10',statement='Facilities director oversees a planned expansion';
  const record={tenantId:'10',candidateId,evidence:[{id:'ev10',tenantId:'10',candidateId,
    source:'verified_notice',statement,eventId:'expansion-10',kind:'facility_operator'}]};
  const meta=(id,at)=>({paigeEvidenceStatus:'verified',verifiedBy:'operator',
    sourceSystem:'crm',sourceRecordId:id,verifiedAt:at});
  const pool={query:async(sql)=>{
    if(sql.includes('to_regclass'))return {rows:[{t:'acquisition_candidate_decisions'}]};
    if(sql.includes('FROM acquisition_candidate_decisions'))return {rows:[{tenant_id:'10',
      candidate_id:candidateId,disposition:'pursue',record,record_hash:recordHash(record)}]};
    if(sql.includes('FROM knowledge_evidence')&&sql.includes("body->>'eventId'"))return {rows:[
      {id:'cancellation',tenant_id:'10',body:{candidateId,eventId:'expansion-10',eventStatus:'cancelled'},
        metadata:meta('cancel','2026-12-07T00:00:00Z')} ]};
    if(sql.includes('FROM knowledge_evidence'))return {rows:[{id:'ev10',tenant_id:'10',
      body:{candidateId,statement},metadata:meta('source','2026-12-05T00:00:00Z')}]};
    throw Error('unexpected_query');
  }};
  const result=await applyAnchorGovernedPaigeComposition({mission:{tenantId:'10',policy:{anchorAcquisitionGates:true}},
    program:{},crmByProspectId:{}},{variants:[{candidateId,subject:'PENDING_GOVERNED_COMPOSE',
      body:'PENDING_GOVERNED_COMPOSE'}]},{pool,now:'2026-12-08T12:00:00Z',
    deps:{createGeminiClient:()=>{throw Error('model_must_not_run');}}});
  assert.equal(result.blocked,true);
  assert.ok(result.blockers.some(x=>x.code==='trigger_not_current'));
});

test('unsupported guarantee paraphrases cannot bypass an unrelated approved sentence',()=>{
  const context={tenantId:'10',tenantKnowledge:{tenantId:'10',approvedClaims:[{
    tenantId:'10',status:'approved',statement:'We review cleaning scopes.',sourceRefs:['ref1'],
  }]},approvedClaimEvidence:[{id:'ref1',tenantId:'10',verified:true}]};
  for(const body of [
    'We promise you will see a 30% cost reduction.',
    'Your cleaning bill will be 30% lower.',
    'We can cut your costs by 30%.',
    'Every visit will meet the same standard.',
    'There will be no disruption to your operations.',
  ]){
    const result=evaluateOutreachMessage({subject:'Scope',body},context);
    assert.ok(result.failures.includes('claim_evidence_binding_required'),body);
  }
});
test('a disavowal is not an affirmative guarantee, but a later promise still blocks',()=>{
  const context={tenantId:'10',tenantKnowledge:{tenantId:'10',approvedClaims:[]}};
  const caution=evaluateOutreachMessage({subject:'Scope',
    body:'Two replies are a signal, not a guarantee. We should keep the next step narrow.'},context);
  assert.equal(caution.ok,true);
  const laterPromise=evaluateOutreachMessage({subject:'Scope',
    body:'This is not a guarantee, but we promise a 30% reduction.'},context);
  assert.ok(laterPromise.failures.includes('claim_evidence_binding_required'));
});
test('contradictory nested tenant and candidate provenance fails before using a same-tenant source',()=>{
  const statement='Facilities director oversees the new service review';
  const authority=[{id:'ev11',tenantId:'10',candidateId:'c11',statementHash:statementHash(statement),verified:true}];
  for(const evidence of [
    {id:'ev11',tenantId:'10',candidateId:'c11',provenance:{tenantId:'99'},statement},
    {id:'ev11',tenantId:'10',candidateId:'c11',provenance:{candidateId:'other'},statement},
  ]){
    const result=checkScopedEvidence({candidateId:'c11',evidence:[evidence]},
      {tenantId:'10',candidateId:'c11',evidenceAuthority:authority});
    assert.equal(result.ok,false);
  }
});
test('tenant-scoped source with conflicting body metadata is not authoritative',async()=>{
  const pool={query:async()=>({rows:[{id:'ev12',tenant_id:'10',body:{tenantId:'99',candidateId:'c12',statement:'Private fact'},
    metadata:{paigeEvidenceStatus:'verified',verifiedBy:'operator',sourceSystem:'crm',sourceRecordId:'source12',
      verifiedAt:'2026-12-08T10:00:00Z'}}]})};
  const result=await loadPaigeEvidenceAuthority(pool,{tenantId:'10',candidateId:'c12',
    row:{evidence:[{id:'ev12',tenantId:'10',candidateId:'c12',statement:'Private fact'}]}});
  assert.deepEqual(result.evidenceAuthority,[]);
});
test('expired and cancelled triggers are blocked across realistic event paraphrases',()=>{
  const base={tenantId:'10',candidateId:'c13',now:'2026-12-08T12:00:00Z'};
  const messages=[
    'I saw your team is adding a night shift in January.',
    'With the new site opening next month, vendor coverage may matter.',
    'Congratulations on expanding your facilities team.',
    'Before you renew the contract, would a scope comparison help?',
  ];
  for(const body of messages){
    for(const trigger of [
      {tenantId:'10',candidateId:'c13',verified:true,status:'active',verifiedAt:'2026-10-01T00:00:00Z'},
      {tenantId:'10',candidateId:'c13',verified:true,status:'cancelled',verifiedAt:'2026-12-07T00:00:00Z'},
    ]){
      const result=evaluateOutreachMessage({subject:'A quick question',body},{...base,authoritativeTrigger:trigger});
      assert.ok(result.failures.includes('trigger_authority_or_freshness_required'),body);
    }
  }
});
