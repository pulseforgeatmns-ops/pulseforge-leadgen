'use strict';
const {test}=require('node:test');
const assert=require('node:assert/strict');
const fs=require('node:fs');
const vm=require('node:vm');
const {createRequire}=require('node:module');
const file=require.resolve('../scripts/emmettOneVerification.cjs');
const read=path=>fs.readFileSync(path,'utf8');
const guard=require.resolve('../utils/anchorResearchProviderPause');

function fixture(fault) {
  const cli={exports:{}},policy={exports:{}};
  const counts={calls:0,writes:0,reserved:0};
  const env={ANCHOR_RESEARCH_PROVIDERS_PAUSED:'true',BOUNCER_ENABLED:'true',BOUNCER_API_KEY:'dummy'};
  const email='ops@example.invalid';
  const crm={id:'p',company_id:'c',email,company:'Fixture',first_name:'Ops',last_name:'Example',job_title:'Integrator'};
  const evidence=[{kind:'facility_operator',statement:'Fixture location',sourceUrl:'https://example.invalid'}];
  const digest=x=>require('node:crypto').createHash('sha256').update(JSON.stringify(x)).digest('hex');
  const prev={priorId:'prior',priorHash:'hash',release:'2ee9686be54368ecfaa092d2be7ff68813e61282',request:'EMMETT-P0 Final Josh Canary Authorization'};
  const decision={id:'d',candidate_id:'c',prospect_id:'p',company_id:'c',record_hash:'hash',record:{policyVersions:{reassessment:prev},evidence}};
  let settled=false;
  const db={async query(sql) {
    if(sql.includes('WITH unresolved'))return {rows:[{attempts:20,unknown:fault==='drift'?19:20,failed:1,definitive:1,live_schedules:0}]};
    if(sql.includes('UNION ALL SELECT 1 FROM email_events'))return {rowCount:fault==='prior'?1:0};
    if(sql.includes('SELECT d.*'))return {rows:[decision]};
    if(sql.includes('SELECT record FROM'))return {rows:[{record:{disqualifiers:['misclassified_office_interiors_without_buyer_evidence']}}]};
    if(sql.includes('SELECT p.*'))return {rows:[fault==='other'?{...crm,email:'different@example.invalid'}:crm]};
    if(sql.includes('advisory'))return {};
    if(sql.includes('JOIN api_spend_policies'))return {rowCount:1};
    if(sql.includes('FROM api_usage_events'))return {rowCount:sql.includes("status='ok'")?Number(settled):counts.reserved};
    if(sql.includes('INSERT INTO verifier_call_log'))return {};
    if(sql.includes('UPDATE prospects')){counts.writes++;return {rowCount:1,rows:[{fresh:true}]};}
    throw Error('Unexpected SQL');
  }};
  const mocks={
    '../services/acquisitionCandidateDecision':{recordHash:()=> 'hash'},
    '../services/acquisitionFacilityBuyerQualification':{canonicalQualificationForCandidate:async()=>({ok:fault!=='reject',decision})},
    '../services/paigeEvidenceAuthority':{loadPaigeEvidenceAuthority:async()=>({})},
    '../services/paigeGovernancePolicy':{checkScopedEvidence:()=>({ok:fault!=='evidence'})},
    '../services/governedOutboundStore':{GovernedOutboundStore:class {async suppression(){return fault==='hold'}}},
    '../utils/replenishmentPaidVerification':{replenishmentPaidVerificationGate:()=>({allowed:true})},
    '../utils/emailVerificationFreshness':{evaluateEmailVerificationFreshness:r=>({eligible:r.fresh,code:'verification_stale'})},
    '../services/scoutBoundedAcquisitionBudget':{transaction:(_,fn)=>fn(db)},
    '../utils/anchorResearchProviderPause':policy.exports,
    '../scripts/emmettOneVerification.cjs':cli.exports,
    '../utils/apiSpendControl':{async reserveApiCall(){if(fault==='budget')throw Error('budget');counts.reserved++;return 'r'},
      async settleApiCall(_,o){settled=o.status==='ok'&&fault!=='unsettled'}},
    '../utils/emailVerifier':{mapBouncerResponse:r=>({valid:r.status==='deliverable',status:'valid'})}
  };
  function load(path,mod,source){
    const local=createRequire(path);
    const req=k=>mocks[k]||local(k);
    vm.runInNewContext(source,{module:mod,require:req,process:{env},URL,AbortSignal,console:{log(){}},
      fetch:async(url,opts)=>{
        counts.calls++;
        assert.equal(opts.redirect,'error');
        assert.equal(new URL(url).searchParams.get('email'),email);
        if(fault==='timeout')throw Error('timeout');
        return {ok:true,status:200,json:async()=>({email,status:fault==='invalid'?'undeliverable':'deliverable'})};
      }});
  }
  load(guard,policy,read(guard));
  mocks['../utils/anchorResearchProviderPause']=policy.exports;
  const src=read(file).replace(/const binding = '[a-f0-9]+'/, "const binding = '"+digest(['p','c',email,crm.company,crm.first_name,crm.last_name,crm.job_title])+"'")
    .replace(/const sourceDigest = '[a-f0-9]+'/, "const sourceDigest = '"+digest(evidence.map(x=>[x.kind,x.statement,x.sourceUrl]))+"'");
  load(file,cli,src+'\nmodule.exports.testRun=run;');
  return {counts,run:()=>cli.exports.testRun(db,'d'),guard:policy.exports};
}

test('only one metered request, ordinary calls stay paused',async()=>{
  const f=fixture();
  const paused=()=>assert.throws(()=>f.guard.assertResearchProviderAllowed('bouncer','10',{}),/paused/);
  paused();await f.run();paused();
  await assert.rejects(f.run(),e=>e.stop==='already_reserved');
  assert.deepEqual(f.counts,{calls:1,reserved:1,writes:1});
});
for(const code of ['drift','prior','other','reject','hold','evidence','budget'])test(code+' blocks before transport',async()=>{
  const f=fixture(code);await assert.rejects(f.run());assert.equal(f.counts.calls,0);assert.equal(f.counts.writes,0);
});
for(const code of ['timeout','unsettled','invalid'])test(code+' consumes the attempt without promotion or retry',async()=>{
  const f=fixture(code);await assert.rejects(f.run());await assert.rejects(f.run(),e=>e.stop==='already_reserved');
  assert.deepEqual(f.counts,{calls:1,reserved:1,writes:0});
});
