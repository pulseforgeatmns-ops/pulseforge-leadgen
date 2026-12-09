'use strict';
const {test}=require('node:test'),assert=require('node:assert/strict');
const fs=require('node:fs'),os=require('node:os'),path=require('node:path'),crypto=require('node:crypto');
const {Budget}=require('./comparison-adapter');
const {appendCapture,verifyReturnedModel}=require('./model-native-stage1');
const {inspectRun,planContinuation}=require('./stage1-recovery');
const sha=x=>crypto.createHash('sha256').update(x).digest('hex');
function fixtureRun({settleSecond=false}={}){
  const dir=fs.mkdtempSync(path.join(os.tmpdir(),'paige-recovery-'));
  const freeze=JSON.parse(fs.readFileSync(path.join(__dirname,'model-native-freeze.v1.json')));
  const f=freeze.fixtures[0],ledgerPath=path.join(dir,'stage1-budget.json');
  const budget=new Budget({ledgerPath,maxRequests:45,maxInputTokens:1620000,
    maxOutputTokens:1105920,maxUsd:11,developmentMaxUsd:22});
  const input=JSON.stringify({system:freeze.prompt,user:JSON.stringify(f.input)});
  const first=budget.reserve(freeze.models[0],input,2048);
  const cost=budget.settle(first,{inputTokens:300,outputTokens:116});
  appendCapture(path.join(dir,'stage1-native-captures.jsonl'),{
    fixtureId:f.id,modelRequested:freeze.models[0],modelReturned:freeze.models[0],
    provider:'google',track:'model_native',stage:'initial_unedited',
    promptSha256:freeze.prompt_sha256,fixtureSha256:sha(JSON.stringify(f.input)),
    text:'Synthetic draft only',usage:{inputTokens:300,outputTokens:116},usd:cost,latencyMs:12});
  const second=budget.reserve(freeze.models[1],input,2048);
  if(settleSecond)budget.settle(second,{inputTokens:500,outputTokens:200});
  budget.close();
  return {dir,second};
}
test('interrupted run is counted without exposing draft bodies',()=>{
  const {dir,second}=fixtureRun();
  try{
    const report=inspectRun({dir});
    assert.equal(report.status,'consistent_local_artifacts');
    assert.equal(report.capturedCount,1);assert.equal(report.ledger.requests,2);
    assert.equal(report.pending[0].reservationId,second.id);
    assert.equal(report.pending[0].model,'gemini-3.8-flash');
    assert.equal(report.providerOutcome,'unknown');
    assert.equal(report.settledWithoutCapture,null);
    assert.ok(Math.abs(report.ledger.usd-0.0108465)<1e-12);
    assert.ok(!JSON.stringify(report).includes('Synthetic draft only'));
    assert.throws(()=>planContinuation(report,{reservationId:second.id,outcome:'unknown'}),
      /approval_and_evidence_required/);
    const plan=planContinuation(report,{reservationId:second.id,outcome:'unknown',
      evidenceRef:'synthetic-usage-review',approvedBy:'synthetic-operator',approvedAt:'2026-12-09'});
    assert.equal(plan.pendingSlotReplayAllowed,false);
    assert.equal(plan.requestSlotsRemaining,43);
    assert.equal(plan.completeDraftsPossible,false);
    assert.equal(plan.otherSlotsEligible,43);
  }finally{fs.rmSync(dir,{recursive:true,force:true});}
});
test('settled response without durable capture has its own state and no invented draft',()=>{
  const {dir}=fixtureRun({settleSecond:true});
  try{
    const report=inspectRun({dir});
    assert.equal(report.status,'settled_capture_missing');
    assert.deepEqual(report.issues,['settled_response_without_durable_capture']);
    assert.equal(report.providerOutcome,'response_accounted_no_capture');
    assert.equal(report.capturedCount,1);
    assert.equal(report.pending.length,0);
    assert.equal(report.settledWithoutCapture.slot,2);
    assert.equal(report.settledWithoutCapture.fixtureId,'P2-01-R');
    assert.equal(report.settledWithoutCapture.model,'gemini-3.8-flash');
    assert.deepEqual(report.settledWithoutCapture.usage,{inputTokens:500,outputTokens:200});
    assert.equal(report.settledWithoutCapture.draftRecovered,false);
    assert.equal(report.unobservedProviderBilling,'unknown');
    assert.throws(()=>planContinuation(report,{}),/artifacts_not_reconciled/);
  }finally{fs.rmSync(dir,{recursive:true,force:true});}
});
test('settled gap with inconsistent model cost fails closed',()=>{
  const {dir}=fixtureRun({settleSecond:true});
  try{
    const file=path.join(dir,'stage1-budget.json');
    const row=JSON.parse(fs.readFileSync(file));
    row.ledger.usd+=0.001;
    fs.writeFileSync(file,JSON.stringify(row));
    const report=inspectRun({dir});
    assert.equal(report.status,'incomplete');
    assert.ok(report.issues.includes('unexplained_request_and_ledger_gap'));
    assert.equal(report.settledWithoutCapture,null);
  }finally{fs.rmSync(dir,{recursive:true,force:true});}
});
test('explicitly reconciled pre-submission failure is eligible for a separate approved recovery patch',()=>{
  const {dir,second}=fixtureRun();
  try{
    const report=inspectRun({dir});
    const plan=planContinuation(report,{reservationId:second.id,outcome:'confirmed_not_submitted',
      evidenceRef:'synthetic-transport-trace',approvedBy:'synthetic-operator',approvedAt:'2026-12-09'});
    assert.equal(plan.completeDraftsPossible,true);
    assert.equal(plan.pendingSlotReplayAllowed,false);
    assert.throws(()=>planContinuation(report,{reservationId:'wrong',outcome:'unknown',
      evidenceRef:'x',approvedBy:'x',approvedAt:'x'}),/pending_identity_mismatch/);
  }finally{fs.rmSync(dir,{recursive:true,force:true});}
});
test('duplicate capture and budget mismatch fail closed',()=>{
  const {dir}=fixtureRun();
  try{
    const file=path.join(dir,'stage1-native-captures.jsonl');
    fs.appendFileSync(file,fs.readFileSync(file));
    const report=inspectRun({dir});
    assert.equal(report.status,'incomplete');
    assert.ok(report.issues.some(x=>x.startsWith('duplicate_capture:')));
    assert.throws(()=>planContinuation(report,{}),/artifacts_not_reconciled/);
  }finally{fs.rmSync(dir,{recursive:true,force:true});}
});
test('capture failure and returned-model mismatch are separately diagnosed',()=>{
  const row={fixtureId:'SYNTHETIC',modelRequested:'gpt-6.2-sol',modelReturned:'gpt-6.1-terra',
    provider:'openai',reservationId:'synthetic-ticket',text:'synthetic'};
  assert.throws(()=>verifyReturnedModel(row),e=>e.diagnostic.failureKind==='returned_model_mismatch');
  assert.throws(()=>appendCapture('/nonexistent-paige-recovery-dir/capture.jsonl',row),
    e=>e.diagnostic.failureKind==='capture'&&
      e.diagnostic.outcome==='response_received_capture_failed');
});
