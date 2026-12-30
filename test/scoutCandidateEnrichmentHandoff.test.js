'use strict';
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const { premisesKey, VERSION } = require('../services/scoutCandidateMaturity');
const { makeRecord, buildRetainedImport } = require('../services/scoutCandidateMaturityImport');
const { routeCandidate, POLICY_VERSION } = require('../services/scoutCandidateRouting');
const { OWNERSHIP_KINDS } = require('../services/outboundInventory');
const H = require('../services/scoutCandidateEnrichmentHandoff');
const { _test: agentPolicy } = require('../scoutUnenrichedEnrichmentAgent');
const paths = { snapshotPath: '/workspace/work/scout-p0-032a-private/snapshot.txt',
  sourcePlanPath: '/workspace/work/scout-p0-033c-private/reconciled-source-plan.json',
  receiptPath: '/workspace/work/scout-p0-033d-private/state.json' };
const observedAt = '2026-12-14T00:00:00Z';
function candidate() { return { id: 500, tenant_id: '10', research_mission_id: 'mission-test',
  company: 'Granite Distribution', domain:'granite.example', location: '100 Commerce Dr, Nashua, NH',
  notes: '| facility_decision: {"procurement":{"facilityId":"site:500"}}' }; }
function row(c, dimension, payload) { return makeRecord({ tenant_id: '10', research_candidate_id: String(c.id),
  premises_key: premisesKey(c), kind: 'evidence', dimension, finding: 'supported',
  source_ref: 'https://granite.example/facility', source_observed_at: observedAt,
  assessment_version: null, evidence_record_ids: [], conflict_record_ids: [], payload }); }
function fixture() {
  const c = candidate();
  const records = [row(c,'facility_identity',{applicablePremises:['site:500']}),
    row(c,'facility_category',{category:'warehouse'}), row(c,'geography',{city:'Nashua',state:'NH'})];
  records.push(makeRecord({ tenant_id: '10', research_candidate_id: '500', premises_key: premisesKey(c),
    kind: 'assessment', dimension: 'target_profile_fit', finding: 'supported', source_ref: null,
    source_observed_at: null, assessment_version: VERSION, evidence_record_ids: records.map(x=>x.id),
    conflict_record_ids: [], payload: {} }));
  return { c, records };
}
function authority(kind,c,a,patch={}) { return { id:`${kind}-1`,kind,tenantId:'10',candidateId:c.id,
  premisesKey:premisesKey(c), routingPolicyVersion:POLICY_VERSION,maturityVersion:VERSION,
  routingAssessmentRef:a.routingAssessmentRef,maturityAssessmentRef:a.maturityAssessmentRef,
  executionRef:'TEST-APPROVAL', expiresAt:'2099-01-01T00:00:00Z',
  objectives:['professional_role'],providers:['synthetic'],sourceTypes:['official_website'],
  maxRequests:1,maxSpendUsd:0,providerCostUsd:{synthetic:0},missionId:'mission-test',queueId:'queue-1',planHash:'a'.repeat(64),...patch }; }
function assessment(extra={}) { const {c,records}=fixture(); return {c,records,a:H.assessEnrichmentEligibility({candidate:c,records,
  ownership:{kind:OWNERSHIP_KINDS.CLEAR},suppression:false,contactRestriction:false,
  policy:{tenantId:'10',routingPolicyVersion:POLICY_VERSION,status:'allowed'},
  reconciliation:{reconciledAt:observedAt,queueId:'queue-1'},queue:{id:'queue-1',eligibility:'eligible_now'},...extra})}; }
function store() { const claimed=new Set(),events=[]; return {claimed,events,
  async claim(receipt){if(claimed.has(receipt.authorityId))return false;claimed.add(receipt.authorityId);events.push(receipt);return true},
  async reserve(){return true},
  async append(id,event){events.push({authorityId:id,...event})} }; }
const contact = (c,override={}) => ({tenantId:'10',candidateId:c.id,premisesKey:premisesKey(c),
  sourceRef:'https://granite.example/team',sourceType:'official_website',observedAt,
  statement:'Operations director listed for Granite Distribution',professionalRole:'Operations director',
  organizationAffiliation:c.company,contactVerification:'unverified',...override});

test('relationship review allows unknown buyer; current policy and ownership remain prerequisites',()=>{
  const {c,records,a}=assessment(); assert.equal(a.enrichmentReviewEligible,true);
  assert.equal(a.executionAuthority,'authority_missing_or_wrong_kind');
  assert.equal(a.executionPermitted,false);assert.equal(a.purchasingAuthority,'unresolved');
  assert.equal(a.buyingIntent,'unverified');
  assert.equal(H.assessEnrichmentEligibility({candidate:c,records}).enrichmentReviewEligible,true);
  assert.equal(assessment({ownership:{kind:OWNERSHIP_KINDS.VALID_COLLISION}}).a.conflicts[0],
    'ownership:valid_ownership_collision');
  assert.equal(assessment({prospect:{id:'crm-1'}}).a.conflicts[0],'existing_crm_prospect');
  assert.equal(assessment({suppression:true}).a.executionPermitted,false);
  assert.equal(assessment({reconciliation:{reconciledAt:observedAt,queueId:'other'}}).a.conflicts[0],
    'reconciliation_queue_identity');
  assert.equal(assessment({currentRoutingRef:'stale'}).a.enrichmentReviewEligible,false);
  assert.throws(()=>H.assessEnrichmentEligibility({candidate:{...c,tenant_id:'11'},records}),/candidate_scope/);
});
test('authority kinds, scope, expiration, consumption and bounded provider policy fail closed',()=>{
  const {c,a}=assessment();
  for(const patch of [{tenantId:'11'},{candidateId:501},{premisesKey:'other'},
    {routingPolicyVersion:'old'},{expiresAt:'2020-01-01T00:00:00Z'},{consumed:true},
    {maxRequests:0},{objectives:['outbound']},{providers:[]},{maxSpendUsd:-1},
    {providerCostUsd:{synthetic:1}}])
    assert.equal(H.validateAuthority(authority('enrichment',c,a,patch),'enrichment',c,premisesKey(c),false).valid,false);
  assert.equal(H.validateAuthority(authority('reconciliation',c,a),'enrichment',c,premisesKey(c),false).valid,false);
});
test('trigger-only pathway is review eligible; conflicting and excluded facility evidence is not',()=>{
  const {c,records}=fixture();
  const trigger={candidateId:500,premisesKey:premisesKey(c),applicablePremises:[premisesKey(c)],
    organizationName:c.company,facilityLocation:'Nashua, NH',vertical:'warehouse',
    primaryTriggerCategory:'opening_or_expansion',discoveryChannel:'public_business_data',
    evidenceUrl:'https://granite.example/news',eventDate:'2026-12-14',observedAt,
    observedFacts:['Granite Distribution opened a new warehouse at 100 Commerce Dr in Nashua, NH on 2026-12-14.'],
    sourceInvestigation:{status:'retrieved',evidenceAuthority:'source_page_excerpt',
      finalUrl:'https://granite.example/news',freshness:'fresh'}};
  const event=makeRecord({tenant_id:'10',research_candidate_id:'500',premises_key:premisesKey(c),
    kind:'evidence',dimension:'trigger_event',finding:'supported',source_ref:'https://granite.example/news',
    source_observed_at:observedAt,assessment_version:null,evidence_record_ids:[],conflict_record_ids:[],
    payload:{triggerCandidate:trigger}});
  const both=H.assessEnrichmentEligibility({candidate:c,records:[...records,event]});
  assert.equal(both.pathway,'both');assert.equal(both.enrichmentReviewEligible,true);
  const triggerOnly=H.assessEnrichmentEligibility({candidate:c,records:[records[1],
    makeRecord({...records[3],finding:'unknown',evidence_record_ids:[]}),event]});
  assert.equal(triggerOnly.pathway,'trigger_only');assert.equal(triggerOnly.enrichmentReviewEligible,true);
  const conflict=makeRecord({...records[1],finding:'conflicted',conflict_record_ids:[records[1].id]});
  const blocked=H.assessEnrichmentEligibility({candidate:c,records:[...records,conflict]});
  assert.equal(blocked.enrichmentReviewEligible,false);
  const excluded=makeRecord({...records[1],payload:{category:'restaurant_boh'}});
  assert.equal(H.assessEnrichmentEligibility({candidate:c,records:[records[0],excluded,records[2],records[3]]})
    .enrichmentReviewEligible,false);
});
test('isolated enrichment checkpoints, normalizes contact dimensions and never implies purchasing authority',async()=>{
  const {c,records,a}=assessment(); const auth=authority('enrichment',c,a); const s=store();
  const authorized=H.assessEnrichmentEligibility({candidate:c,records,authority:auth,
    ownership:{kind:OWNERSHIP_KINDS.CLEAR},suppression:false,contactRestriction:false,
    policy:{tenantId:'10',routingPolicyVersion:POLICY_VERSION,status:'allowed'},
    reconciliation:{reconciledAt:observedAt,queueId:'queue-1'},queue:{id:'queue-1',eligibility:'eligible_now'}});
  assert.equal(authorized.executionPermitted,true);
  let calls=0;const provider={async request(){calls++;return {provider:'synthetic',sourceType:'official_website',spendUsd:0,
    findings:[contact(c)]}}};
  const result=await H.executeEnrichment({candidate:c,records,assessment:authorized,authority:auth,queue:{id:'queue-1',eligibility:'eligible_now'},
    provider,receiptStore:s,isolated:true});
  assert.equal(calls,1);assert.equal(result.requests,1);assert.equal(result.spendUsd,0);
  assert.equal(result.findings[0].confirmedPurchasingAuthority,'unknown');
  assert.equal(result.findings[0].buyingIntent,'unknown');
  assert.deepEqual(s.events.map(e=>e.status),['claimed','request_checkpoint','response','completed']);
  await assert.rejects(H.executeEnrichment({candidate:c,records,assessment:authorized,authority:auth,
    queue:{id:'queue-1',eligibility:'eligible_now'},provider,receiptStore:s,isolated:true}),/authority_consumed/);
  assert.equal(calls,1);
  const handoff=H.buildHandoff({candidate:c,assessment:authorized,contactEvidence:[contact(c)],
    reconciliation:{queueId:'queue-1'},suppression:false,contactRestriction:false});
  assert.equal(handoff.activation,'none');assert.equal(handoff.crmProspectId,null);
  assert.ok(handoff.executionRestrictions.includes('outbound_authority_required'));
  assert.equal(handoff.definitiveQualification,'unchanged');
  assert.throws(()=>H.normalizeContactEvidence(c,premisesKey(c),contact(c,{confirmedPurchasingAuthority:'confirmed'})),
    /unsupported_purchasing_authority/);
  assert.throws(()=>H.normalizeContactEvidence(c,premisesKey(c),contact(c,{candidateId:501})),/contact_source_provenance/);
  assert.throws(()=>H.normalizeContactEvidence(c,premisesKey(c),contact(c,{professionalRole:'Patient'})),
    /professional_contact_scope/);
  assert.throws(()=>H.normalizeContactEvidence(c,premisesKey(c),contact(c,{statement:'Family contact list'})),
    /professional_contact_scope/);
  assert.throws(()=>H.normalizeContactEvidence(c,premisesKey(c),contact(c,{contactRoute:'person@gmail.com'})),
    /business_contact_route_required/);
  assert.equal(H.normalizeContactEvidence(c,premisesKey(c),contact(c,{contactRoute:'ops@granite.example'}))
    .contactRoute,null);
});
test('email-specific suppression removes the contact route while preserving provider accounting',async()=>{
  const {c,records,a}=assessment();const auth=authority('enrichment',c,a,{id:'suppressed-contact'});
  const authorized=H.assessEnrichmentEligibility({candidate:c,records,authority:auth,
    ownership:{kind:OWNERSHIP_KINDS.CLEAR},suppression:false,contactRestriction:false,
    policy:{tenantId:'10',routingPolicyVersion:POLICY_VERSION,status:'allowed'},
    reconciliation:{reconciledAt:observedAt,queueId:'queue-1'},queue:{id:'queue-1',eligibility:'eligible_now'}});
  const s=store();let checks=0;
  const result=await H.executeEnrichment({candidate:c,records,assessment:authorized,authority:auth,
    queue:{id:'queue-1',eligibility:'eligible_now'},isolated:true,receiptStore:s,
    provider:{async request(){return{provider:'synthetic',sourceType:'official_website',spendUsd:0,
      findings:[contact(c,{contactRoute:'ops@granite.example'})]}}},
    suppressContact:async finding=>{checks++;assert.equal(finding.contactRoute,'ops@granite.example');return 'suppressed';}});
  assert.equal(checks,1);assert.equal(result.requests,1);assert.equal(result.spendUsd,0);
  assert.equal(result.findings[0].contactRoute,null);
  assert.equal(result.findings[0].postContactSuppression,'suppressed');
  assert.deepEqual(s.events.map(x=>x.status),['claimed','request_checkpoint','response','completed']);
  assert.equal(s.events[2].findings[0].contactRoute,null);
  const handoff=H.buildHandoff({candidate:c,assessment:authorized,contactEvidence:result.findings});
  assert.equal(handoff.contactEvidence[0].contactRoute,null);
  assert.ok(handoff.executionRestrictions.includes('outbound_authority_required'));
});
test('one-time reconciliation requires exact mission-wide plan and durable claim',async()=>{
  const {c,records,a}=assessment();const auth=authority('reconciliation',c,a);const s=store();
  let applied=0;const port={async previewReconciliation(){return {candidateIds:['500'],planHash:'a'.repeat(64),blockers:[]}},
    async applyReconciliation(){applied++;return {queued:1,prospectsCreated:0,sent:0}}};
  const result=await H.executeReconciliation({candidate:c,records,assessment:a,authority:auth,missionId:'mission-test',
    pool:{},receiptStore:s,reconciliation:port,isolated:true});
  assert.equal(result.status,'completed');assert.equal(result.result.queued,1);
  assert.deepEqual(s.events.map(e=>e.status),['claimed','completed']);
  await assert.rejects(H.executeReconciliation({candidate:c,records,assessment:a,authority:auth,missionId:'mission-test',
    pool:{},receiptStore:s,reconciliation:port,isolated:true}),/authority_consumed/);assert.equal(applied,1);
  const many={...port,async previewReconciliation(){return {candidateIds:['500','501'],planHash:'a'.repeat(64),blockers:[]}}};
  const fresh=store();await assert.rejects(H.executeReconciliation({candidate:c,records,assessment:a,authority:auth,
    missionId:'mission-test',pool:{},receiptStore:fresh,reconciliation:many,isolated:true}),/mission_wide_reconciliation_scope/);
  assert.equal(fresh.claimed.size,0);
});
test('a failed durable reservation prevents provider invocation and records a failure receipt',async()=>{
  const {c,records,a}=assessment();const auth=authority('enrichment',c,a);
  const authorized=H.assessEnrichmentEligibility({candidate:c,records,authority:auth,
    ownership:{kind:OWNERSHIP_KINDS.CLEAR},suppression:false,contactRestriction:false,
    policy:{tenantId:'10',routingPolicyVersion:POLICY_VERSION,status:'allowed'},
    reconciliation:{reconciledAt:observedAt,queueId:'queue-1'},queue:{id:'queue-1',eligibility:'eligible_now'}});
  const s=store();s.reserve=async()=>false;let calls=0;
  await assert.rejects(H.executeEnrichment({candidate:c,records,assessment:authorized,authority:auth,
    queue:{id:'queue-1',eligibility:'eligible_now'},provider:{async request(){calls++}},
    receiptStore:s,isolated:true}),/request_or_spend_ceiling/);
  assert.equal(calls,0);assert.deepEqual(s.events.map(x=>x.status),['claimed','failed']);
});
test('retained cohort has four review eligible, 21 identity review, no execution authority',{
  skip:!Object.values(paths).every(p=>fs.existsSync(p))},()=>{
  const bundle=buildRetainedImport(paths);const report=bundle.results.map(({candidate,evidence,assessment})=>{
    const records=[...evidence,assessment];const route=routeCandidate(candidate,records);
    return H.assessEnrichmentEligibility({candidate,records, currentRoutingRef:H.routeRef(candidate,route)});
  });
  assert.equal(report.length,25);assert.deepEqual(report.filter(x=>x.enrichmentReviewEligible).map(x=>x.candidateId),[90,93,103,110]);
  assert.equal(report.filter(x=>!x.enrichmentReviewEligible).length,21);
  const allowedVerticals=require('../utils/replenishmentVertical').ENRICHABLE_SCOUT_VERTICALS;
  assert.deepEqual(bundle.results.filter(x=>report.find(r=>r.candidateId===x.candidate.id)?.enrichmentReviewEligible)
    .map(x=>({id:x.candidate.id,vertical:x.candidate.vertical,queuePolicyEligible:allowedVerticals.includes(x.candidate.vertical)})),
  [{id:90,vertical:'medical',queuePolicyEligible:false},{id:93,vertical:'medical',queuePolicyEligible:false},
    {id:103,vertical:'school',queuePolicyEligible:false},{id:110,vertical:'school',queuePolicyEligible:false}]);
  assert.ok(report.every(x=>x.executionPermitted===false && x.executionAuthority==='authority_missing_or_wrong_kind'));
  assert.ok(report.every(x=>x.definitiveQualification==='unchanged'));
});
test('governed facility exception requires matching verified category and current assessment',()=>{
  const c={...candidate(),vertical:'medical'};
  const base=[row(c,'facility_identity',{applicablePremises:['site:500']}),
    row(c,'facility_category',{category:'medical'}),row(c,'geography',{city:'Nashua',state:'NH'})];
  const assessed=makeRecord({tenant_id:'10',research_candidate_id:'500',premises_key:premisesKey(c),
    kind:'assessment',dimension:'target_profile_fit',finding:'supported',source_ref:null,
    source_observed_at:null,assessment_version:VERSION,evidence_record_ids:base.map(x=>x.id),
    conflict_record_ids:[],payload:{}});
  assert.ok(agentPolicy.governedVerticals(c,[...base,assessed]).includes('medical'));
  assert.ok(!agentPolicy.ANCHOR_PRIORITY_VERTICALS.includes('medical'));
  assert.ok(!agentPolicy.governedVerticals({...c,vertical:'school'},[...base,assessed]).includes('school'));
  assert.throws(()=>agentPolicy.governedVerticals(c,base),/maturity_assessment_reference_required/);
  const wrongTenant={...c,tenant_id:'11'};
  assert.throws(()=>agentPolicy.governedVerticals(wrongTenant,[...base,assessed]),/candidate_identity/);
});

const quarantine=require("../services/anchorEmailQuarantine");
const { GovernedOutboundStore }=require("../services/governedOutboundStore");
const identity={candidateId:'90',queueId:'queue-90',premisesKey:'site:90',
  company:'Lamprey Health Care',domain:'lampreyhealth.org',website:'https://lampreyhealth.org/'};
const decision={tenantId:'10',itemId:'item-1',envelopeId:'envelope-1',programId:'program-1',
  missionId:'mission-1',canonicalId:'canonical-1',attemptToken:'2026-12-14 12:00:00+00',
  recipientEmail:'person@other.org',prospectId:'prospect-1',companyId:'company-1',
  candidateId:'91',expectedRevision:'1',companyNameKey:'otherorganization',
  companyDomain:'other.org',expectedStatus:'uncertain',expectedReason:'uncertain',approvalRef:'approval-1'};
function quarantineRow(overrides={}){
  const d={...decision,...overrides};const digest=quarantine.decisionHash(d);
  const row={id:`quarantine_${digest}`,decision_hash:digest,item_id:d.itemId,
    envelope_id:d.envelopeId,program_id:d.programId,mission_id:d.missionId,
    canonical_id:d.canonicalId,attempt_token:d.attemptToken,recipient_email:d.recipientEmail,
    prospect_id:d.prospectId,company_id:d.companyId,candidate_id:d.candidateId,
    expected_revision:d.expectedRevision,company_name_key:d.companyNameKey,
    company_domain:d.companyDomain,expected_status:d.expectedStatus,
    expected_reason:d.expectedReason,approval_ref:d.approvalRef,tenant_id:d.tenantId};
  return row;
}
function db(quarantines=[],lifecycles=[]){return{async query(sql){
  if(sql.includes('FROM anchor_email_quarantines'))return{rows:quarantines};
  if(sql.includes('FROM acquisition_outbound_lifecycle'))return{rows:lifecycles};
  throw Error('unexpected_sql');
}};}
test('pre-contact identity clears applicable holds without treating unknown email as cleared',async()=>{
  const store=new GovernedOutboundStore(db(), '10');
  assert.equal(await store.preContactSuppression(identity),null);
  const result=await quarantine.assertPreContactNotQuarantined(db(),{tenantId:'10',
    candidateId:identity.candidateId,queueId:identity.queueId,premisesKey:identity.premisesKey,
    companyName:identity.company,companyDomain:identity.domain,website:identity.website});
  assert.equal(result.emailSpecific,'unknown');
});
test('candidate, company, domain and canonical alias quarantine holds remain effective',async()=>{
  for(const patch of [{candidateId:'90'},{companyNameKey:'lampreyhealthcare'},
    {companyDomain:'lampreyhealth.org'}]){
    const store=new GovernedOutboundStore(db([quarantineRow(patch)]),'10');
    assert.equal(await store.preContactSuppression(identity),'anchor_email_quarantined_company_alias');
  }
  const store=new GovernedOutboundStore(db([], [{state:'suppressed',name:'Other Organization',
    domain:'lampreyhealth.org',website:'https://lampreyhealth.org/'}]),'10');
  assert.equal(await store.preContactSuppression(identity),'suppressed');
  for(const row of [{state:'candidate_hold',candidate_id:'90'},
    {state:'premises_hold',premises_key:'site:90'}])
    assert.equal(await new GovernedOutboundStore(db([],[row]),'10').preContactSuppression(identity),row.state);
});
test('missing or ambiguous identity and unavailable or invalid suppression evidence fail closed',async()=>{
  assert.equal(await new GovernedOutboundStore(db(),'10').preContactSuppression({...identity,queueId:''}),
    'anchor_quarantine_candidate_identity_required');
  assert.equal(await new GovernedOutboundStore(db(),'10').preContactSuppression({...identity,
    website:'https://different.org/'}),'anchor_quarantine_company_identity_unknown');
  assert.equal(await new GovernedOutboundStore(db([{...quarantineRow(),decision_hash:'0'.repeat(64)}]),'10')
    .preContactSuppression(identity),'anchor_quarantine_invalid_record');
  assert.equal(await new GovernedOutboundStore({async query(){throw Error('database_unavailable')}},'10')
    .preContactSuppression(identity),'pre_contact_suppression_unavailable');
});

function monidFixture(t, { known = false, people, price = 0, email = 'lee@granite.example',
  verified = true, status = 200, blocked = false, duplicate = false, lateHold = false,
  responseCost = 0, recent = 0, daily = 0, http = 200, staleReceipt = false, paused = true, changed = false, runStatus = 'COMPLETED' } = {}) {
  const { c, records, a } = assessment();
  Object.assign(c, { reconciled_at:observedAt, reconciled_queue_id:'queue-1',
    website_url:'https://granite.example',vertical:'commercial_office' });
  const person = { name:'Lee Ames', title:'Facilities Manager', company:c.company, location:'Nashua, NH' };
  const auth = authority('enrichment', c, a, { providers:['monid'], providerCostUsd:{monid:0},
    sourceTypes:['provider_api'], objectives:known ? ['business_contact_route'] : ['professional_role','business_contact_route'],
    maxRequests:known ? 1 : 2, ...(known ? { knownContact:{name:person.name,title:person.title} } : {}) });
  const requests = [], events = [];
  const env = { ANCHOR_MONID_ENABLED:'true', ANCHOR_MONID_API_KEY:'monid_live_' + 'x'.repeat(24),
    ANCHOR_RESEARCH_PROVIDERS_PAUSED:String(paused) };
  for (const [key,value] of Object.entries(env)) {
    const prior = process.env[key];
    t.after(() => { if (prior == null) delete process.env[key]; else process.env[key] = prior; });
    process.env[key] = value;
  }
  let claimed = false;
  const db = { async connect() {
    return {release(){},async query(sql) {
      if(sql.includes('FROM agent_log'))return {rows:[{recent,daily}]};
      if(sql.includes('INSERT INTO agent_log'))return {rowCount:1};
      assert.match(sql,/^(BEGIN|COMMIT|ROLLBACK|SELECT pg_advisory_xact_lock|SET LOCAL)/);
    }};
  }, async query(sql, args) {
    const rows = list => ({ rows:list,rowCount:list.length });
    if (/FROM scout_research_candidates/.test(sql)) return rows([c]);
    if (/FROM scout_candidate_maturity_records/.test(sql)) return rows(records);
    if (/SELECT u.id FROM scout_unenriched/.test(sql)) return rows(changed ? [] : [{id:auth.queueId}]);
    if (/FROM scout_unenriched/.test(sql)) return rows([{ ...c, id:'queue-1', source:'governed_research_reconciliation',
      eligibility:'eligible_now',snapshot:{} }]);
    if (/INSERT INTO scout_candidate_execution_receipts/.test(sql)) {
      if (claimed) return rows([]);
      claimed = true;
      return rows([{}]);
    }
    if (/UPDATE scout_candidate_execution_receipts/.test(sql)) {
      if (sql.includes('monidRequest')) return rows(staleReceipt ? [] : [{}]);
      if (sql.includes('jsonb_set')) events.push(JSON.parse(args[1]));
      return rows([{}]);
    }
    if (/SELECT 1 FROM prospects WHERE lower/.test(sql) && duplicate) return rows([{}]);
    if (/FROM acquisition_outbound_lifecycle l/.test(sql) && (blocked || (lateHold && requests.length)))
      return rows([{state:'held',candidate_id:String(c.id)}]);
    assert.match(sql.trim(), /^SELECT/i);
    return rows([]);
  }};
  t.mock.method(globalThis, 'fetch', async (url, options) => {
    const data = JSON.parse(options.body);
    requests.push({url,data,redirect:options.redirect});
    const card = { provider:'sft',endpoint:data.endpoint,price:{type:'PER_CALL',amount:{currency:'USD',value:price}} };
    if (url.endsWith('/inspect')) return Response.json(card);
    if (http !== 200) return new Response('upstream body omitted', { status:http });
    const output = data.endpoint.endsWith('/enrich') ? { email,verified,employer:null } : { people:people ?? [person] };
    return Response.json({ ...card, status:runStatus, runId:'run-' + requests.length,
      providerResponse:{httpStatus:status},billing:{reportedCost:{currency:'USD',value:responseCost}},output });
  });
  const run = () => require('../scoutUnenrichedEnrichmentAgent').runGovernedCandidate({ db, authority:auth });
  return { auth, requests, events, run,db };
}

test('Anchor Monid binds both zero-cost runs to the existing one-use receipt and leaves Bouncer pending',async t=>{
  const x = monidFixture(t);
  const r = await x.run();
  assert.equal(r.requests,2);
  assert.equal(r.spendUsd,0);
  assert.equal(r.findings[1].contactRoute,'lee@granite.example');
  assert.equal(r.findings[1].contactVerification,'unverified');
  assert.equal(r.findings[1].confirmedPurchasingAuthority,'unknown');
  assert.ok(r.restrictions.includes('no_outbound'));
  assert.deepEqual(x.requests.map(x=>x.url),['inspect','run','inspect','run'].map(p=>'https://api.monid.ai/v1/'+p));
  assert.ok(x.requests.every(x=>x.redirect==='error' && x.data.provider==='sft'));
  assert.deepEqual(x.requests[3].data.input.body,{firstName:'Lee',lastName:'Ames',companyDomain:'granite.example'});
  assert.equal(x.events.at(-1).status,'completed');
  await assert.rejects(x.run(),{code:'authority_consumed'});
  assert.equal(x.requests.length,4);
});
test('known decision maker uses only the free name and domain lookup',async t=>{
  const x=monidFixture(t,{known:true});
  assert.equal((await x.run()).requests,1);
  assert.equal(x.requests[1].data.endpoint,'/free/people/enrich');
});
for (const [name,params,count] of [
  ['wrong employer',{people:[{name:'Lee Ames',company:'Other',title:'Director',location:'Nashua, NH'}]},0],
  ['wrong city',{people:[{name:'Lee Ames',company:'Granite Distribution',title:'Director',location:'Bedford, NH'}]},0],
  ['ambiguous',{people:['Lee Ames','Pat West'].map(name=>({name,title:'Director',location:'Nashua, NH',company:'Granite Distribution'}))},2],
]) test('Monid skips email enrichment when '+name,async t=>{
  const x=monidFixture(t,params);
  const r=await x.run();
  assert.equal(r.findings.length,count);
  assert.equal(x.requests.length,2);
});
for (const [name,params,calls] of [
  ['receipt mismatch',{staleReceipt:true},0],
  ['HTTP 503',{http:503},2],['HTTP 429',{http:429},2],
  ['minute limit',{recent:'3'},1],['daily limit',{daily:'30'},1],
  ['nonzero quote',{price:1},1],['nonzero billing',{responseCost:1},2],
  ['pre-contact hold',{blocked:true},0],['late hold',{lateHold:true},2],
  ['source drift',{changed:true},0],['provider outage',{status:503},2],
  ['wrong domain',{known:true,email:'lee@other.example'},2],
  ['shared mailbox',{known:true,email:'info@granite.example'},2],
  ['malformed verification',{known:true,verified:'false'},2],
  ['shared unverified',{known:true,verified:false,email:'events@granite.example'},2],
  ['unverified wrong domain',{known:true,verified:false,email:'lee@fake.example'},2],['failed run',{runStatus:'FAILED'},2],
]) test('Monid stops without retry or fallback on '+name,async t=>{
  const x=monidFixture(t,params);
  await assert.rejects(x.run());
  assert.equal(x.requests.length,calls);
  assert.ok(!x.events.some(e=>e.status==='completed'));
});
test('Monid negative verification retains only a pending suppression-checked work route',async t=>{
  const x=monidFixture(t,{known:true,verified:false});
  const r=await x.run();
  assert.equal(r.findings.length,1);
  const [contact]=r.findings;
  assert.equal(contact.contactRoute,'lee@granite.example');
  assert.equal(contact.contactVerification,'unverified');
  assert.equal(contact.postContactSuppression,'clear');
  assert.ok(r.restrictions.includes('no_outbound') && r.restrictions.includes('no_crm_creation'));
  assert.equal(x.requests.length,2);
  await assert.rejects(x.run(),{code:'authority_consumed'});
});
test('Monid strips duplicate email before recording the response',async t=>{
  const x=monidFixture(t,{known:true,duplicate:true});
  assert.equal((await x.run()).findings[0].contactRoute,null);
  assert.ok(!JSON.stringify(x.events).includes('lee@'));
});
test('Monid denies unapproved budgets, providers, scopes and disabled operation',async t=>{
  const x=monidFixture(t);
  const initial=structuredClone(x.auth);
  for (const change of [{tenantId:'21'},{maxSpendUsd:1},{maxRequests:3},{providerCostUsd:{monid:1}},
    {providers:['monid','hunter']},{objectives:['professional_role','contact_verification']},{expiresAt:observedAt}]) {
    Object.assign(x.auth,initial,change);
    await assert.rejects(x.run());
  }
  Object.assign(x.auth,initial);
  delete process.env.ANCHOR_MONID_API_KEY;
  await assert.rejects(x.run(),{code:'monid_key_unavailable'});
  process.env.ANCHOR_MONID_ENABLED='false';
  await assert.rejects(x.run(),{code:'monid_disabled'});
  assert.equal(x.requests.length,0);
});
test('A provider no-match produces no address and never makes another run',async t=>{
  const x=monidFixture(t,{known:true,status:404});
  const receipt=await x.run();
  assert.deepEqual(receipt.findings,[]);
  assert.equal(x.requests.length,2);
});
test('Anchor pause stays armed before and after approved Monid calls and denies forged permits',async t=>{
  const x=monidFixture(t);
  const gate=require('../utils/anchorResearchProviderPause');
  const denied=()=>assert.throws(()=>gate.assertResearchProviderAllowed('monid','10',{}),
    {code:'anchor_research_provider_paused'});
  denied();
  await x.run();
  denied();
  assert.equal(gate.armed(),true);
  assert.throws(()=>gate.withResearchProviderScope('10',()=>{},'monid'),{code:'anchor_research_provider_paused'});
});

test('independent preflight never claims, debits or calls Monid and cannot clear a hold',async t=>{
  const x=monidFixture(t,{known:true});
  const agent=require('../scoutUnenrichedEnrichmentAgent');
  const preview=await agent.previewGovernedMonidCandidate(x.db,x.auth);
  assert.equal(preview.eligible,true);
  assert.equal(x.events.length,0);
  assert.equal(x.requests.length,0);
  assert.equal((await x.run()).requests,1);
});
test('preflight preserves contact suppression',async t=>{
  const x=monidFixture(t,{known:true,blocked:true});
  await assert.rejects(require('../scoutUnenrichedEnrichmentAgent').previewGovernedMonidCandidate(x.db,x.auth),
    {code:'governed_eligibility_blocked'});
  assert.equal(x.events.length+x.requests.length,0);
});
