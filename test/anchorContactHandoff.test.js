'use strict';
const test=require('node:test'),assert=require('node:assert/strict');
const policy=require('../services/anchorContactPolicy');
const job={domain:'manchester.unh.edu',employer:'unh.edu',city:'Manchester',company:'University of New Hampshire at Manchester'};
const person={name:'Jane Doe',title:'Director of Facilities',company:job.company,location:'Manchester, NH'};
const email='jdoe@unh.edu';
const proof={email,status:'deliverable',domain:{acceptAll:'no',disposable:'no'},account:{role:'no'}};
test('require a unique relevant professional at the local employer',()=>{
  assert.equal(policy.select(job,[person]).name,person.name);
  for(const override of [{location:'Manchester, CT'},{company:'Other School'},{title:'Director of Athletics'},{title:'Former Facilities Director'}])
    assert.equal(policy.select(job,[{...person,...override}]),null);
  assert.equal(policy.select(job,[person,{...person,name:'Jan Doe'}]),null);
  assert.equal(policy.employerFor('locations.carrabbas.com'),'carrabbas.com');
  assert.equal(policy.employerFor('manchester.unh.edu'),'unh.edu');
});
test('no guessing, shared inboxes, cross-company or catch-all verification',()=>{
  assert.equal(policy.address(job,person,{email,verified:false}),email);
  for(const address of ['admin@unh.edu','jdoe@other.org','other@unh.edu',null])
    assert.equal(policy.address(job,person,{email:address,verified:true}),null);
  assert.equal(policy.deliverable(proof,email),true);
  for(const override of [{status:'unknown'},{reason:'accept_all'},{domain:{acceptAll:'yes'}},{account:{role:'yes'}},{email:'unbound'}])
    assert.equal(policy.deliverable({...proof,...override},email),false);
});
function harness(trinity=false){
  const job=trinity?{domain:'trinity-hs.org',company:'Trinity High School'}:{domain:'manchester.unh.edu',company:'University of New Hampshire at Manchester'};
  const email=trinity?'tmanager@trinity-hs.org':'jdoe@unh.edu';
  const log=new Map(),calls=[];
  const row={id:'row',company:job.company,client_id:10,location:'Manchester, NH'};
  const hash=x=>JSON.stringify(x);
  const id=hash([hash(['k','benchmark',0]),'anchor_search_result']);
  const p={to:'rev',inventoryEnd:new Date(Date.now()+600000).toISOString(),rampEnd:new Date(Date.now()+600000).toISOString()};
  const db={query:async(sql,args)=>{
    if(sql.includes('INSERT INTO acquisition_outbound_events')){
      if(log.has(args[0]))return {rowCount:0};
      log.set(args[0],args[2]);
      return {rowCount:1};
    }
    if(sql.includes('SELECT id FROM acquisition_outbound_events'))return {rows:[...log.keys()].map(id=>({id}))};
    if(sql.includes('AS recent'))return {rows:[{recent:0,daily:0}]};
    if(sql.includes('INSERT INTO'))return {rowCount:1};
    return {rowCount:0,rows:[]};
  }};
  const state={calls,log,db,price:0,block:false};
  const deps={
    './anchorContactPolicy':policy,
    './anchorOfficialDirectory':{read:async()=>({source:{digest:'directory'},assessment:state.ambiguous?null:
      {person:{name:'Test Manager',title:'Facilities Manager'},decisions:[]}})},
    './anchorBuyerRole':require('../services/anchorBuyerRole'),
    './anchorDirectoryGrant':{runs:{[job.domain]:'saved'},targets:[job.domain],domains:[job.domain],key:'k',receipt:async()=>p},
    './anchorThirtyReview':{cohort:async()=>[row],fingerprint:()=>state.stale?2:1},
    './anchorReleaseTransfer':{receipt:async()=>({rows:[1]})},
    './anchorSearchEvidence':{list:async()=>({contactResearch:[{id,domain:job.domain}]})},
    './scoutFacilityBuyerEvidenceCompletion':{readPendingContactResolution:()=>state.pending},
    './governedOutboundStore':{GovernedOutboundStore:class {async suppression(){return state.block;}async preContactSuppression(){return false;}}},
    './scoutBoundedAcquisitionBudget':{transaction:(db,fn)=>fn(db)},
    '../packages/acquisition-mission/DailyOutboundPolicy':{hash},
    '../utils/anchorResearchProviderPause':{assertResearchProviderAllowed:()=>{}},
    './anchorTriggerEventResearchBudget':{getResearchBudgetScope:()=>null},
    '../utils/canonicalEmailEligibility':{resolveOfficialEnrichmentDomain:()=>job.domain,isPersonalEmailProviderDomain:()=>false,isHostedBuilderDomain:()=>false},
    '../utils/emailGuard':{invalidOutreachEmailReason:()=>false},
    '../utils/apiSpendControl':{},
    '../utils/bouncerSpend':{meteredBouncerEmailVerify:async o=>{
      await o.fetchImpl('verifier',{});return {response:{ok:true},raw:{...proof,email}};
    }}
  };
  const simulated=async(url,opt)=>{
    if(url==='verifier'){calls.push('verify');return {};}
    if(opt.method==='GET'){
      assert.ok(url.endsWith('/runs/saved'));
      return {status:200,json:async()=>({provider:'sft',endpoint:'/free/people/search-by-description',
        input:{body:{description:'facilities or operations manager at '+job.company+' in Manchester, NH',limit:2}},
        runId:'saved',createdAt:new Date().toISOString(),status:'COMPLETED',providerResponse:{httpStatus:200},
        cost:{value:0,currency:'USD'},output:{people:[person]}})};
    }
    const {endpoint,input}=JSON.parse(opt.body);
    if(input){
      if(trinity)assert.deepEqual(input.body,{firstName:'Test',lastName:'Manager',companyDomain:'trinity-hs.org'});
      calls.push(endpoint);
      assert.equal(JSON.parse(opt.body).maxCost,0);
      assert.ok(opt.headers['Idempotency-Key']);
      if(endpoint.endsWith('description'))assert.equal(input.body.limit,2);
      if(state.error)return {status:408,json:async()=>({status:'TIMED_OUT',runId:'timeout-1',message:'sensitive text'})};
    }
    return {status:200,json:async()=>({provider:'sft',endpoint,price:{type:'PER_CALL',amount:state.price,currency:'USD'},
      billing:{actualCost:0,currency:'USD'},runId:'fixture',status:'COMPLETED',providerResponse:{httpStatus:200},
      output:endpoint.endsWith('enrich')?{email,verified:false}:{people:[person]}})};
  };
  const m={};
  const src=require('node:fs').readFileSync(require.resolve('../services/anchorMonidCandidate'),'utf8');
  new Function('module','require','fetch','process',src)(m,n=>deps[n]||require(n),simulated,{env:{
    RENDER_GIT_COMMIT:'rev',ANCHOR_MONID_API_KEY:'monid_live_'+('x'.repeat(20)),ANCHOR_MONID_ENABLED:'true',BOUNCER_ENABLED:'true',BOUNCER_API_KEY:'test'}});
  return {...{state},run:()=>m.exports.runFit(db)};
}
test('a retry cannot re-spend and only verified proof creates a pending admission',async()=>{
  const {run,state}=harness();
  await run();await run();
  assert.deepEqual(state.calls,['/free/people/enrich','verify']);
  assert.equal([...state.log.values()].at(-1).status,'verified_pending_admission');
});
test('nonzero quote stops before submission and suppression stops before Bouncer',async()=>{
  const a=harness();a.state.price=1;await a.run();assert.equal(a.state.calls.length,0);
  const b=harness();b.state.block=true;await b.run();assert.equal(b.state.calls.length,1);
  assert.equal([...b.state.log.values()].at(-1).status,'monid_suppression');
});

test('a retained address must match an independently researched identity',async()=>{
  const a=harness();a.state.pending={email};await a.run();
  assert.equal(a.state.calls.at(-1),'verify');
  const b=harness();b.state.pending={email:'different@unh.edu'};await b.run();
  assert.equal(b.state.calls.length,1);
  assert.equal([...b.state.log.values()].at(-1).status,'retained_address_conflict');
});
test('a changed fit is recorded once and leaves the selection path',async()=>{
  const a=harness();a.state.stale=true;await a.run();await a.run();
  assert.equal(a.state.calls.length,0);
  assert.equal(a.state.log.size,2);
  assert.equal([...a.state.log.values()].at(-1).status,'monid_fit_changed');
});
test('timeout records a sanitized diagnostic without retry or verification',async()=>{
  const a=harness();a.state.error=true;await a.run();await a.run();
  assert.equal(a.state.calls.length,1);
  const receipt=[...a.state.log.values()].at(-1);
  assert.deepEqual(receipt.diagnostic,{stage:'submit',http:408,runId:'timeout-1',state:'TIMED_OUT'});
  assert.equal(receipt.status,'monid_run_timeout');
});

test('directory conflict consumes nothing and unique resolution is attempted once',async()=>{
  const a=harness(true);a.state.ambiguous=true;await a.run();
  assert.deepEqual(a.state.calls,[]);
  assert.equal([...a.state.log.values()].at(-1).status,'directory_unresolved');
  const b=harness(true);await b.run();await b.run();
  assert.deepEqual(b.state.calls,['/free/people/enrich','verify']);
  assert.equal([...b.state.log.values()].at(-1).status,'verified_pending_admission');
});
