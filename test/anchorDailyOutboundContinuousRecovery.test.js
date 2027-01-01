'use strict';
const test=require('node:test'),assert=require('node:assert/strict');
const {hash}=require('../packages/acquisition-mission/DailyOutboundPolicy');
const {contactAction,diagnostic,safeInspectRetry,improvesContact}=require('../services/anchorContinuousWorker');
const {stageCounts}=require('../services/anchorContinuousProjection');
const now=Date.parse('2026-12-31T15:00:00Z'),r={id:hash('research')};
const ev=(type,payload,at=now)=>({id:hash([type,payload]),event_type:'anchor_continuous_'+type,payload:{candidate:'test-candidate',...payload},created_at:new Date(at).toISOString()});
test('unknown or ambiguous claims never POST again; known runs allow one read-only resume',()=>{
  assert.deepEqual(contactAction(r,{},now),{attempt:r.id,kind:'submit'});
  const claim=ev('contact_claim',{researchId:r.id});
  const state={anchor_continuous_contact_claim:claim};
  assert.equal(contactAction(r,state,now),null);
  const unknown=ev('contact_failure',{researchId:r.id,attempt:r.id,reason:'monid_http_error',diagnostic:{stage:'submit',http:500}},now-600000);
  assert.equal(contactAction(r,{...state,anchor_continuous_contact_failure:unknown},now),null);
  const run=ev('monid_run',{researchId:r.id,runId:'saved'});
  assert.deepEqual(contactAction(r,{...state,anchor_continuous_monid_run:run},now),{attempt:r.id,kind:'resume',runEvent:run.id});
  assert.equal(contactAction(r,{...state,anchor_continuous_monid_run:run,anchor_continuous_contact_resume_claim:ev('contact_resume_claim',{runEvent:run.id})},now),null);
});
test('only a proven transient inspect failure before POST permits one delayed retry',()=>{
  const claim=ev('contact_claim',{researchId:r.id,attempt:r.id});
  const failure=ev('contact_failure',{researchId:r.id,attempt:r.id,reason:'monid_rate_limited',diagnostic:{stage:'inspect',http:429}},now-300000);
  const state={anchor_continuous_contact_claim:claim,anchor_continuous_contact_failure:failure};
  assert.equal(contactAction(r,state,now-1),null);
  const next=contactAction(r,state,now);
  assert.equal(next.kind,'submit');assert.notEqual(next.attempt,r.id);
  assert.equal(contactAction(r,{...state,anchor_continuous_contact_claim:ev('contact_claim',{researchId:r.id,attempt:next.attempt})},now),null);
  assert.equal(safeInspectRetry({reason:'monid_http_error',diagnostic:{stage:'submit',http:400}}),false);
  assert.deepEqual(diagnostic({details:{stage:'inspect',http:503,token:'secret',body:'email',runId:'run',errorCode:'SERVER_ERROR'}}),
    {stage:'inspect',http:503,errorCode:'SERVER_ERROR'});
});
test('only improved qualified official contact evidence replaces earlier evidence',()=>{
  const p={business:'qualified',contact:{person:'Jane Sample',title:'Principal'}};
  assert.equal(improvesContact(p,{business:'qualified',contact:{...p.contact,email:'jsample@example.test'}}),true);
  assert.equal(improvesContact(p,{business:'qualified',contact:{person:'Other Person',title:'Principal',email:'other@example.test'}}),false);
  assert.equal(improvesContact(p,{business:'hold',contact:{...p.contact,email:'jsample@example.test'}}),false);
  assert.equal(improvesContact({business:'qualified'},{business:'qualified',contact:{person:'Jane Sample'}},{name:'Other Person'}),false);
});
test('projection separates business qualification evidence and pending contacts from genuine holds',()=>{
  const q=ev('research_result',{business:'qualified',reason:'Official site confirms a real facility',contact:{person:'Jane Sample'}},now-3000);
  const pending=stageCounts([q]);
  assert.equal(pending.qualified,1);assert.equal(pending.identified,1);
  assert.deepEqual(pending.holds,{});assert.equal(pending.pending.direct_address_missing,1);
  const f=ev('contact_failure',{researchId:q.id,reason:'monid_http_error'},now-2000);
  assert.equal(stageCounts([q,f]).holds.monid_http_error,1);
  const contact=ev('contact_result',{researchId:q.id,person:'Jane Sample',email:'jsample@example.test'},now-1000);
  const recovered=stageCounts([q,f,contact]);
  assert.deepEqual(recovered.holds,{});assert.equal(recovered.pending.verification_pending,1);
  const rejected=stageCounts([ev('research_result',{business:'hold',reason:'branch_not_corroborated'})]);
  assert.equal(rejected.holds.branch_not_corroborated,1);
});
test('known Monid run recovery polls with GET, checks original input and zero costs, never POSTs',async t=>{
  const fs=require('node:fs'),vm=require('node:vm'),{createRequire}=require('node:module');
  const filename=require.resolve('../services/anchorMonidCandidate'),local=createRequire(filename),mod={exports:{}};
  const env={ANCHOR_MONID_ENABLED:'true',ANCHOR_MONID_API_KEY:'monid_live_synthetic_only_0123456789'};
  for(const [k,v] of Object.entries(env)){const old=process.env[k];process.env[k]=v;t.after(()=>old===undefined?delete process.env[k]:process.env[k]=old);}
  const body={description:'synthetic',limit:2},endpoint='/free/people/search-by-description';
  let calls=0;let response={runId:'known-run',provider:'sft',endpoint,input:{body},status:'COMPLETED',price:{type:'PER_CALL',amount:0,currency:'USD'},billing:{actualCost:0,currency:'USD'},providerResponse:{httpStatus:200},output:{people:[]}};
  const fetch=async(url,opts)=>{calls++;assert.equal(url,'https://api.monid.ai/v1/runs/known-run');assert.equal(opts.method,'GET');return {status:200,json:async()=>response};};
  vm.runInNewContext(fs.readFileSync(filename,'utf8')+'\nmodule.exports.testLookup=lookup;',{
    module:mod,exports:mod.exports,process,AbortSignal,fetch,Date,
    require(id){if(id==='../utils/anchorResearchProviderPause')return {assertResearchProviderAllowed(){}};if(id==='./anchorTriggerEventResearchBudget')return {getResearchBudgetScope:()=>null};return local(id);}
  },{filename});
  const blocked=()=>assert.fail('no reservation or new submission allowed');
  const expiry=new Date(Date.now()+60000).toISOString();
  assert.equal((await mod.exports.testLookup(endpoint,body,expiry,{query:blocked},async()=>{}, {resume:'known-run',save:blocked})).id,'known-run');
  response={...response,input:{body:{description:'changed'}}};
  await assert.rejects(mod.exports.testLookup(endpoint,body,expiry,{query:blocked},async()=>{}, {resume:'known-run',save:blocked}),{code:'monid_resume_mismatch'});
  response={...response,input:{body},billing:{actualCost:1,currency:'USD'}};
  await assert.rejects(mod.exports.testLookup(endpoint,body,expiry,{query:blocked},async()=>{}, {resume:'known-run',save:blocked}),{code:'monid_cost_mismatch'});
  assert.equal(calls,3);
});

test('completed bound Monid search 404 is an empty candidate result, not an outage; ordinary 404 remains held',async()=>{
  const fs=require('node:fs'),vm=require('node:vm'),{createRequire}=require('node:module');
  const filename=require.resolve('../services/anchorMonidCandidate'),local=createRequire(filename),mod={exports:{}};
  const endpoint='/free/people/search-by-description',body={description:'practice manager at Example Dental in Bedford, NH',limit:2};
  const price={type:'PER_CALL',amount:{currency:'USD',value:0}};
  const receipt={runId:'known-no-match',provider:'sft',endpoint,input:{body},status:'COMPLETED',price,
    cost:{currency:'USD',value:0},providerResponse:{httpStatus:404,error:{error:{code:'not_found'}}},output:null};
  let response=receipt,calls=0,reservations=0,saveCount=0,posts=0,gets=0;
  let initialSummary={...receipt,input:undefined},getStatus=200;
  const fetch=async(url,opts)=>{
    calls++;
    if(url.endsWith('/inspect'))return {status:200,json:async()=>({provider:'sft',endpoint,price})};
    if(url.endsWith('/run')){
      assert.equal(opts.method,'POST');
      assert.equal(JSON.parse(opts.body).maxCost,0);
      posts++;return {status:404,json:async()=>initialSummary};
    }
    assert.equal(url,'https://api.monid.ai/v1/runs/known-no-match');assert.equal(opts.method,'GET');
    assert.equal(saveCount,1,'GET must follow durable checkpoint');
    gets++;return {status:getStatus,json:async()=>response};
  };
  const db={query:async(sql)=>{
    if(sql.includes('count(*)'))return {rows:[{recent:0,daily:0}]};
    if(sql.includes('INSERT INTO agent_log'))reservations++;
    return {rowCount:1};
  }};
  vm.runInNewContext(fs.readFileSync(filename,'utf8')+'\nmodule.exports.testLookup=lookup;',{
    module:mod,exports:mod.exports,process:{env:{ANCHOR_MONID_ENABLED:'true',ANCHOR_MONID_API_KEY:'monid_live_synthetic_only_0123456789'}},
    AbortSignal,fetch,Date,require(id){
      if(id==='../utils/anchorResearchProviderPause')return {assertResearchProviderAllowed(){}};
      if(id==='./anchorTriggerEventResearchBudget')return {getResearchBudgetScope:()=>null};
      if(id==='./scoutBoundedAcquisitionBudget')return {transaction:async(pool,fn)=>fn(pool)};
      return local(id);
    }
  },{filename});
  const expiry=new Date(Date.now()+60000).toISOString();
  const result=await mod.exports.testLookup(endpoint,body,expiry,db,async()=>{}, {key:'synthetic',save:async id=>{assert.equal(id,receipt.runId);saveCount++;}});
  assert.equal(result.noMatch,true);assert.equal(result.output.people.length,0);assert.equal(reservations,1);assert.equal(saveCount,1);assert.equal(calls,3);assert.equal(posts,1);assert.equal(gets,1);
  const resume=()=>mod.exports.testLookup(endpoint,body,expiry,db,async()=>{}, {resume:receipt.runId});
  assert.equal((await resume()).noMatch,true);
  response={...receipt,cost:{currency:'USD',value:1}};
  await assert.rejects(resume(),{code:'monid_cost_mismatch'});
  response={...receipt,cost:undefined};
  await assert.rejects(resume(),{code:'monid_missing_cost'});
  response={...receipt,input:{body:{description:'other',limit:2}}};
  await assert.rejects(resume(),{code:'monid_resume_mismatch'});
  response={...receipt,input:undefined};
  await assert.rejects(resume(),{code:'monid_resume_mismatch'});
  response={...receipt,runId:'other'};
  await assert.rejects(resume(),{code:'monid_run_identity'});
  response={...receipt,billing:{actualCost:1,currency:'USD'}};
  await assert.rejects(resume(),{code:'monid_cost_mismatch'});
  response={...receipt,providerResponse:{httpStatus:200},output:{people:[]}};
  assert.equal((await resume()).id,receipt.runId);
  response={...receipt,providerResponse:{httpStatus:404,error:{error:{code:'unknown'}}}};
  await assert.rejects(resume(),{code:'monid_provider_error'});
  getStatus=404;response={status:'COMPLETED',providerResponse:{httpStatus:404}};
  await assert.rejects(resume(),{code:'monid_http_error'});
  assert.equal(reservations,1);assert.equal(posts,1);
});
test('new searches use a short vertical-specific query',()=>{
  const {continuousSearchDescription}=require('../services/anchorMonidCandidate');
  assert.equal(continuousSearchDescription({row:{vertical:'dental'},company:'Example Dental',city:'Bedford'}),'practice manager at Example Dental in Bedford, NH');
  assert.equal(continuousSearchDescription({row:{vertical:'restaurant'},company:'Example Cafe',city:'Merrimack'}),'general manager at Example Cafe in Merrimack, NH');
});
