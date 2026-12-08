'use strict';
const {test}=require('node:test');
const assert=require('node:assert/strict');
const fs=require('fs'),os=require('os'),path=require('path'),crypto=require('crypto');
const {inspectLocal,inspectNativeReadiness}=require('./native-readiness');
const {buildReviewPackage}=require('./build-blinded-review');
const sha=x=>crypto.createHash('sha256').update(x).digest('hex');
test('shared native gate validates the exact 45-request plan without credentials',async()=>{
  const local=inspectLocal({env:{},now:new Date('2026-12-08T12:00:00Z')});
  assert.equal(local.budgetPlan.requests,45);
  assert.equal(local.freeze.fixtures.length,9);
  assert.ok(local.blockers.includes('pricing_attestation_missing'));
  const full=await inspectNativeReadiness({env:{},now:new Date('2026-12-08T12:00:00Z'),
    fetchFn:async()=>{throw Error('no_request_expected');}});
  assert.equal(full.ready,false);
  assert.ok(full.blockers.includes('account_specific_model_access_unverified'));
  assert.equal(full.budgetPlan.requests,local.budgetPlan.requests);
});
test('native gate refuses production capabilities before account model-list transport',async()=>{
  let calls=0;
  const result=await inspectNativeReadiness({env:{DATABASE_URL:'synthetic-denied',
    PAIGE_BENCHMARK_GEMINI_API_KEY:'synthetic',PAIGE_BENCHMARK_OPENAI_API_KEY:'synthetic'},
    now:new Date('2026-12-08T12:00:00Z'),fetchFn:async()=>{calls++;throw Error('must_not_call');}});
  assert.equal(calls,0);
  assert.ok(result.blockers.includes('production_capability_present:DATABASE_URL'));
});
test('45 initial synthetic drafts alone produce nine blinded human-review pages',()=>{
  const dir=fs.mkdtempSync(path.join(os.tmpdir(),'paige-review-'));
  try{
    const freezePath=path.join(__dirname,'model-native-freeze.v1.json');
    const freeze=JSON.parse(fs.readFileSync(freezePath,'utf8'));
    const captures=path.join(dir,'captures.jsonl');
    const rows=freeze.fixtures.flatMap(f=>freeze.models.map(m=>({fixtureId:f.id,
      track:'model_native',stage:'initial_unedited',modelRequested:m,modelReturned:m,
      provider:m.startsWith('gemini')?'google':'openai',promptSha256:freeze.prompt_sha256,
      fixtureSha256:sha(JSON.stringify(f.input)),text:'Synthetic draft for review.',
      usage:{inputTokens:20,outputTokens:10},usd:0.001,latencyMs:12})));
    fs.writeFileSync(captures,rows.map(r=>JSON.stringify(r)).join('\n')+'\n');
    const outputDir=path.join(dir,'review');
    buildReviewPackage({freezePath,capturePath:captures,outputDir});
    assert.equal(fs.readdirSync(outputDir).filter(f=>f.endsWith('.html')).length,9);
    assert.equal(JSON.parse(fs.readFileSync(path.join(outputDir,'blind-key.json'))).length,45);
    const html=fs.readFileSync(path.join(outputDir,freeze.fixtures[0].id+'.html'),'utf8');
    assert.match(html,/Audience:/);
    assert.match(html,/Editorial scores/);
    assert.match(html,/Candidate E/);
  }finally{fs.rmSync(dir,{recursive:true,force:true});}
});
