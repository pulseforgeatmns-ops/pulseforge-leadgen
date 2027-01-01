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
