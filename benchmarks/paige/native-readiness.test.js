'use strict';
const {test}=require('node:test');
const assert=require('node:assert/strict');
const fs=require('fs'),os=require('os'),path=require('path'),crypto=require('crypto');
const {inspectLocal,inspectNativeReadiness,LIMITS,BILLING_RISK_TEXT}=require('./native-readiness');
const {Budget}=require('./comparison-adapter');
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
test('fresh exact pricing attestation works after the committed review day',()=>{
  const dir=fs.mkdtempSync(path.join(os.tmpdir(),'paige-attestation-'));
  const pricingAttestationPath=path.join(dir,'pricing.json');
  try{
    const template=JSON.parse(fs.readFileSync(path.join(__dirname,'stage1-pricing-attestation.example.json')));
    template.checkedAt='2026-12-09';
    template.reviewer='Synthetic test reviewer';
    template.billingRiskAcknowledgment={accepted:true,text:BILLING_RISK_TEXT,
      acknowledgedBy:template.reviewer,acknowledgedAt:'2026-12-09T12:00:00Z'};
    fs.writeFileSync(pricingAttestationPath,JSON.stringify(template));
    const options={env:{},now:new Date('2026-12-09T12:00:00Z'),pricingAttestationPath};
    assert.deepEqual(inspectLocal(options).blockers,[]);
    for(const provider of ['google','openai'])template.providerSpendingControls[provider]={
      state:'enforced',accountOrProject:'synthetic-benchmark-project',hardCapUsd:11,
      reason:'hard_cap_confirmed'};
    fs.writeFileSync(pricingAttestationPath,JSON.stringify(template));
    assert.deepEqual(inspectLocal(options).blockers,[]);
    template.providerSpendingControls.google.hardCapUsd=12;
    fs.writeFileSync(pricingAttestationPath,JSON.stringify(template));
    assert.ok(inspectLocal(options).blockers.includes('pricing_or_provider_controls_attestation_invalid'));
    template.providerSpendingControls.google.hardCapUsd=11;
    template.providerSpendingControls.google.configured=true;
    fs.writeFileSync(pricingAttestationPath,JSON.stringify(template));
    assert.ok(inspectLocal(options).blockers.includes('pricing_or_provider_controls_attestation_invalid'));
    delete template.providerSpendingControls.google.configured;
    template.googleSource='https://unapproved.example/prices';
    fs.writeFileSync(pricingAttestationPath,JSON.stringify(template));
    assert.ok(inspectLocal(options).blockers.includes('pricing_or_provider_controls_attestation_invalid'));
    template.googleSource='https://aistudio.google.com/docs/pricing';
    template.checkedAt='2026-12-08';
    fs.writeFileSync(pricingAttestationPath,JSON.stringify(template));
    assert.ok(inspectLocal(options).blockers.includes('pricing_or_provider_controls_attestation_invalid'));
  }finally{fs.rmSync(dir,{recursive:true,force:true});}
});
test('unenforced controls require an explicit billing-risk acknowledgment',async()=>{
  const dir=fs.mkdtempSync(path.join(os.tmpdir(),'paige-attestation-'));
  const pricingAttestationPath=path.join(dir,'pricing.json');
  try{
    const row=JSON.parse(fs.readFileSync(path.join(__dirname,'stage1-pricing-attestation.example.json')));
    row.checkedAt='2026-12-09';row.reviewer='Synthetic reviewer';
    row.billingRiskAcknowledgment={accepted:true,text:BILLING_RISK_TEXT,
      acknowledgedBy:row.reviewer,acknowledgedAt:'2026-12-09T12:00:00Z'};
    const inspect=()=>{fs.writeFileSync(pricingAttestationPath,JSON.stringify(row));
      return inspectLocal({env:{},now:new Date('2026-12-09T12:00:00Z'),pricingAttestationPath}).blockers;};
    assert.deepEqual(inspect(),[]);
    const access=await inspectNativeReadiness({
      env:{PAIGE_BENCHMARK_GEMINI_API_KEY:'synthetic-google',PAIGE_BENCHMARK_OPENAI_API_KEY:'synthetic-openai'},
      now:new Date('2026-12-09T12:00:00Z'),pricingAttestationPath,
      fetchFn:async url=>({ok:true,json:async()=>url.includes('openai')
        ?{data:[{id:'gpt-6.1-terra'},{id:'gpt-6.2-sol'}]}
        :{models:[{name:'models/gemini-3.1-flash-lite'},
          {name:'models/gemini-3.8-flash'},{name:'models/gemini-3.1-pro-preview'}]}}),
    });
    assert.equal(access.ready,true);
    assert.equal(access.budgetPlan.requests,45);
    row.billingRiskAcknowledgment.accepted=false;
    assert.ok(inspect().includes('pricing_or_provider_controls_attestation_invalid'));
    row.billingRiskAcknowledgment.accepted=true;
    delete row.providerSpendingControls.google.state;
    assert.ok(inspect().includes('pricing_or_provider_controls_attestation_invalid'));
    row.providerSpendingControls.google.state='unenforced';
    row.providerSpendingControls.google.hardCapUsd=11;
    assert.ok(inspect().includes('pricing_or_provider_controls_attestation_invalid'));
    row.providerSpendingControls.google.hardCapUsd=null;
    row.billingRiskAcknowledgment.text='Billing is guaranteed to stay within estimate.';
    assert.ok(inspect().includes('pricing_or_provider_controls_attestation_invalid'));
    row.billingRiskAcknowledgment.text=BILLING_RISK_TEXT;
    delete row.applicationExecutionBudget;
    assert.ok(inspect().includes('pricing_or_provider_controls_attestation_invalid'));
  }finally{fs.rmSync(dir,{recursive:true,force:true});}
});
test('first-pass budget refuses a 46th request',()=>{
  const budget=new Budget(LIMITS);
  for(let i=0;i<45;i++)budget.reserve('gemini-3.1-flash-lite','synthetic',1);
  assert.throws(()=>budget.reserve('gemini-3.1-flash-lite','synthetic',1),{code:'budget_exhausted'});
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
