'use strict';
// Read-only audit and pure continuation planning. This tool never generates or edits run files.
const fs=require('node:fs'),path=require('node:path'),crypto=require('node:crypto');
const {MODELS,returnedModelMatches}=require('./comparison-adapter');
const {EXPECTED_FREEZE_SHA,LIMITS}=require('./native-readiness');
const sha=x=>crypto.createHash('sha256').update(x).digest('hex');
const slots=freeze=>freeze.fixtures.flatMap(f=>freeze.models.map(model=>({fixtureId:f.id,model})));
function inspectRun({dir=path.join(__dirname,'runs'),freezePath=path.join(__dirname,'model-native-freeze.v1.json')}={}){
  const issues=[];
  const freezeBytes=fs.readFileSync(freezePath);
  const freeze=JSON.parse(freezeBytes);
  if(sha(freezeBytes)!==EXPECTED_FREEZE_SHA)issues.push('freeze_hash_changed');
  const ledgerBytes=fs.readFileSync(path.join(dir,'stage1-budget.json'));
  const captureBytes=fs.readFileSync(path.join(dir,'stage1-native-captures.jsonl'));
  const budget=JSON.parse(ledgerBytes);
  const lines=captureBytes.toString('utf8').split('\n');
  if(lines.at(-1)==='')lines.pop();else issues.push('capture_trailing_line_incomplete');
  const expected=slots(freeze),seen=new Set(),captures=[];
  for(let i=0;i<lines.length;i++){
    let row;
    try{row=JSON.parse(lines[i]);}catch{issues.push('capture_parse_error:'+i);continue;}
    if(!row||typeof row!=='object'){issues.push('capture_invalid:'+i);continue;}
    const key=row.fixtureId+'|'+row.modelRequested;
    const fixture=freeze.fixtures.find(f=>f.id===row.fixtureId);
    if(seen.has(key))issues.push('duplicate_capture:'+key);
    seen.add(key);
    if(!fixture||row.fixtureId!==expected[i]?.fixtureId||row.modelRequested!==expected[i]?.model||
      row.promptSha256!==freeze.prompt_sha256||
      row.fixtureSha256!==sha(JSON.stringify(fixture.input))||
      row.track!=='model_native'||row.stage!=='initial_unedited'||
      !returnedModelMatches(row.modelRequested,row.modelReturned)||
      typeof row.text!=='string'||!row.text||!Number.isFinite(row.usd)||
      !Number.isSafeInteger(row.usage?.inputTokens)||
      !Number.isSafeInteger(row.usage?.outputTokens))issues.push('capture_invalid:'+i);
    captures.push({slot:i+1,fixtureId:row.fixtureId,model:row.modelRequested,
      provider:row.provider,modelReturned:row.modelReturned,
      promptSha256:row.promptSha256,fixtureSha256:row.fixtureSha256,
      textSha256:sha(row.text||''),usd:row.usd,usage:row.usage,
      reservationId:row.reservationId||null});
  }
  if(budget.version!==1||!budget.ledger||!Array.isArray(budget.pending))issues.push('ledger_schema_invalid');
  if(budget.ledger?.requests!==captures.length+(budget.pending?.length||0))issues.push('request_count_mismatch');
  if(budget.ledger?.requests>LIMITS.maxRequests)issues.push('request_ceiling_exceeded');
  if(budget.ledger?.usd>LIMITS.maxUsd||budget.ledger?.inputTokens>LIMITS.maxInputTokens||
    budget.ledger?.outputTokens>LIMITS.maxOutputTokens)issues.push('budget_ceiling_exceeded');
  const pending=budget.pending?.map((id,i)=>({reservationId:id,
    expectedSlot:captures.length+i+1,...expected[captures.length+i]}))||[];
  if(pending.some(x=>!x.model||typeof x.reservationId!=='string'))issues.push('pending_identity_invalid');
  if(pending.length===1&&pending[0].model){
    const slot=pending[0],fixture=freeze.fixtures.find(f=>f.id===slot.fixtureId);
    const inputText=JSON.stringify({system:freeze.prompt,user:JSON.stringify(fixture.input)});
    const inputUpper=2*Buffer.byteLength(inputText,'utf8')+1024;
    const outputCap=fixture.input.channel==='blog'?4096:2048;
    const price=MODELS[slot.model];
    const reservedUsd=(inputUpper*price.input+outputCap*price.output)/1e6;
    const sum=(field)=>captures.reduce((n,x)=>n+x.usage[field],0);
    const capturedUsd=captures.reduce((n,x)=>n+x.usd,0);
    if(budget.ledger.inputTokens!==sum('inputTokens')+inputUpper||
      budget.ledger.outputTokens!==sum('outputTokens')+outputCap||
      Math.abs(budget.ledger.usd-capturedUsd-reservedUsd)>1e-9)
      issues.push('ledger_reservation_totals_mismatch');
    slot.reservation={inputUpper,outputCap,reservedUsd};
  }
  return {status:issues.length?'incomplete':'consistent_local_artifacts',issues,
    freezeSha256:sha(freezeBytes),ledgerSha256:sha(ledgerBytes),captureSha256:sha(captureBytes),
    capturedCount:captures.length,captures,pending,ledger:budget.ledger,
    unobservedProviderBilling:'unknown',expectedSlotCount:expected.length};
}
function planContinuation(report,reconciliation){
  if(report.status!=='consistent_local_artifacts')throw Error('artifacts_not_reconciled');
  if(report.pending.length!==1||report.pending[0].reservationId!==reconciliation?.reservationId)
    throw Error('pending_identity_mismatch');
  if(!['unknown','confirmed_not_submitted','confirmed_no_draft'].includes(reconciliation.outcome))
    throw Error('reconciliation_outcome_invalid');
  if(!reconciliation.evidenceRef||!reconciliation.approvedBy||!reconciliation.approvedAt)
    throw Error('approval_and_evidence_required');
  const remaining=report.expectedSlotCount-report.capturedCount-report.pending.length;
  return {originalLedgerSha256:report.ledgerSha256,originalCaptureSha256:report.captureSha256,
    pending:report.pending[0],outcome:reconciliation.outcome,
    requestSlotsRemaining:LIMITS.maxRequests-report.ledger.requests,
    otherSlotsEligible:Math.min(remaining,LIMITS.maxRequests-report.ledger.requests),
    pendingSlotReplayAllowed:false,
    completeDraftsPossible:reconciliation.outcome==='confirmed_not_submitted',
    note:'A separate approved execution patch must preserve original files and append a reconciliation journal. This read-only planner cannot continue generation.'};
}
if(require.main===module){
  try{
    if(process.argv[2]!=='--inspect')throw Error('only_read_only_inspect_supported');
    const report=inspectRun();process.stdout.write(JSON.stringify(report,null,2)+'\n');
    if(report.issues.length)process.exitCode=2;
  }catch(error){process.stderr.write(JSON.stringify({status:'inspection_failed',code:error.message})+'\n');process.exitCode=2;}
}
module.exports={inspectRun,planContinuation};
