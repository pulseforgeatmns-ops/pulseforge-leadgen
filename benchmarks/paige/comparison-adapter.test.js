'use strict';
const {test}=require('node:test');
const assert=require('node:assert/strict');
const fs=require('node:fs'),os=require('node:os'),path=require('node:path');
const {Budget,verifyAccountAccess,generate,returnedModelMatches}=require('./comparison-adapter');
test('returned model identity rejects a related but different cohort',()=>{
  assert.equal(returnedModelMatches('gpt-6.2-sol','gpt-6.2-sol-extra'),false);
  assert.equal(returnedModelMatches('gpt-6.2-sol','gpt-6.2-sol'),true);
  assert.equal(returnedModelMatches('gemini-3.8-flash','gemini-3.8-flash-001'),true);
  assert.equal(returnedModelMatches('gemini-3.8-flash','gemini-3.8-flashlite'),false);
});
test('reservation fails closed before transport',async()=>{
  const b=new Budget({maxRequests:1,maxInputTokens:2000,maxOutputTokens:20,maxUsd:0.001});
  let calls=0;
  const mock=async()=>{calls++;return {ok:true,json:async()=>({modelVersion:'gemini-3.1-flash-lite',usageMetadata:{promptTokenCount:50,totalTokenCount:55},candidates:[{content:{parts:[{text:'Draft'}]}}]})};};
  const first=await generate({model:'gemini-3.1-flash-lite',system:'S',user:'U',outputCap:10,budget:b,env:{PAIGE_BENCHMARK_GEMINI_API_KEY:'synthetic'},fetchFn:mock});
  assert.equal(first.text,'Draft');assert.equal(first.usage.outputTokens,5);
  await assert.rejects(generate({model:'gemini-3.1-flash-lite',system:'S',user:'U',outputCap:10,budget:b,env:{PAIGE_BENCHMARK_GEMINI_API_KEY:'synthetic'},fetchFn:mock}),{code:'budget_exhausted'});
  assert.equal(calls,1);
});
test('unpriced model and missing credentials make no transport call',async()=>{
  let calls=0;const mock=async()=>{calls++;throw Error('should not call');};
  const b=new Budget();
  await assert.rejects(generate({model:'unknown',system:'S',user:'U',budget:b,env:{},fetchFn:mock}),{code:'budget_or_model_missing'});
  await assert.rejects(generate({model:'gpt-6.2-sol',system:'S',user:'U',budget:b,env:{},fetchFn:mock}),{code:'credential_missing'});
  assert.equal(calls,0);
});
test('model-list preflight checks exact account availability without generation',async()=>{
  const seen=[];const mock=async(url,request)=>{seen.push([url,request.method]);return {ok:true,json:async()=>url.includes('openai')?{data:[{id:'gpt-6.1-terra'},{id:'gpt-6.2-sol'}]}:{models:[{name:'models/gemini-3.1-flash-lite'},{name:'models/gemini-3.8-flash'},{name:'models/gemini-3.1-pro-preview'}]}};};
  const x=await verifyAccountAccess({PAIGE_BENCHMARK_GEMINI_API_KEY:'synthetic',PAIGE_BENCHMARK_OPENAI_API_KEY:'synthetic'},mock);
  assert.equal(x.ready,true);assert.deepEqual(seen.map(x=>x[1]),['GET','GET']);
  assert.equal(seen.some(x=>x[0].includes('synthetic')),false);
});
test('unknown provider outcome leaves a durable reservation and blocks restart',async()=>{
  const dir=fs.mkdtempSync(path.join(os.tmpdir(),'paige-budget-'));
  const ledgerPath=path.join(dir,'ledger.json');
  try{
    const b=new Budget({ledgerPath,maxRequests:1,maxInputTokens:2000,maxOutputTokens:20,maxUsd:1});
    await assert.rejects(generate({model:'gemini-3.1-flash-lite',system:'S',user:'U',outputCap:10,budget:b,env:{PAIGE_BENCHMARK_GEMINI_API_KEY:'synthetic'},fetchFn:async()=>({ok:false,status:503})}),{code:'provider_http_503'});
    assert.equal(JSON.parse(fs.readFileSync(ledgerPath)).pending.length,1);
    b.close();
    assert.throws(()=>new Budget({ledgerPath}),{code:'unsettled_request_requires_reconciliation'});
  }finally{fs.rmSync(dir,{recursive:true,force:true});}
});
