'use strict';
// Shared, read-only gate for the synthetic 45-draft run and its preflight report.
const fs=require('fs'),path=require('path'),crypto=require('crypto');
const {MODELS,PRICE_SOURCE,Budget,verifyAccountAccess}=require('./comparison-adapter');
const root=path.resolve(__dirname,'../..');
const freezePath=path.join(__dirname,'model-native-freeze.v1.json');
const manifestPath=path.join(__dirname,'fixtures.v1.json');
const attestationPath=path.join(__dirname,'stage1-pricing-attestation.local.json');
const runsPath=path.join(__dirname,'runs');
const EXPECTED_FREEZE_SHA='37e71460ecb17a6ae17608f67d6c8407b5c8b73bc35facc1cca953b9a8532a95';
const LIMITS=Object.freeze({maxRequests:45,maxInputTokens:1620000,maxOutputTokens:1105920,maxUsd:11,developmentMaxUsd:22});
const BILLING_RISK_TEXT='Provider billing can exceed application estimates; provider-side controls are not relied on to enforce the $11 Stage 1 and $22 development execution budgets.';
const sha=x=>crypto.createHash('sha256').update(x).digest('hex');
function validProviderControl(control){
  if(!control||typeof control!=='object'||Array.isArray(control)||
    Object.hasOwn(control,'configured')||
    typeof control.accountOrProject!=='string'||!control.accountOrProject.trim()||
    control.accountOrProject.startsWith('REPLACE_'))return false;
  if(control.state==='enforced')return control.reason==='hard_cap_confirmed'&&
    Number.isFinite(control.hardCapUsd)&&control.hardCapUsd>0&&control.hardCapUsd<=11;
  if(control.state==='unenforced')return control.hardCapUsd===null&&
    ['no_cap_configured','unenforced_limit','delayed_enforcement'].includes(control.reason);
  return false;
}
function inspectLocal({env=process.env,now=new Date(),pricingAttestationPath=attestationPath}={}){
  const blockers=[];
  let freeze=null,attestation=null,budgetPlan=null;
  const day=now.toISOString().slice(0,10);
  try{
    const bytes=fs.readFileSync(freezePath);
    freeze=JSON.parse(bytes);
    if(sha(bytes)!==EXPECTED_FREEZE_SHA)blockers.push('freeze_hash_changed');
    if(sha(freeze.prompt)!==freeze.prompt_sha256)blockers.push('prompt_hash_changed');
    const manifestBytes=fs.readFileSync(manifestPath);
    if(sha(manifestBytes)!==freeze.source_manifest_sha256)blockers.push('fixture_manifest_changed');
    const development=JSON.parse(manifestBytes).fixtures.filter(f=>f.split==='development'&&!f.negative_governance);
    const expected=[...new Map(development.map(f=>[f.category,development.find(x=>x.category===f.category)])).values()];
    if(expected.length!==9||freeze.fixtures.length!==9||freeze.held_out_used!==false||
      freeze.fixtures.some((f,i)=>f.id!==expected[i]?.id||sha(JSON.stringify(f.input))!==sha(JSON.stringify(expected[i]?.input))||
        f.input?.tenant_id!=='BENCHMARK_ONLY'||f.input?.evidence?.some(e=>e.source!=='synthetic_fixture_record')))
      blockers.push('synthetic_selection_or_heldout_changed');
    if(freeze.models.length!==5||new Set(freeze.models).size!==5||
      freeze.models.some(m=>!MODELS[m])||Object.keys(MODELS).some(m=>!freeze.models.includes(m)))
      blockers.push('cohort_changed');
    try{
      const budget=new Budget(LIMITS);
      for(const fixture of freeze.fixtures)for(const model of freeze.models)
        budget.reserve(model,JSON.stringify({system:freeze.prompt,user:JSON.stringify(fixture.input)}),
          fixture.input.channel==='blog'?4096:2048);
      budgetPlan={requests:budget.ledger.requests,reservedInputTokens:budget.ledger.inputTokens,
        reservedOutputTokens:budget.ledger.outputTokens,reservedUsd:budget.ledger.usd};
      if(budgetPlan.requests!==45)blockers.push('request_plan_changed');
    }catch{blockers.push('local_budget_plan_exceeds_limit');}
  }catch{blockers.push('frozen_inputs_unreadable');}
  for(const name of ['DATABASE_URL','BREVO_API_KEY','PAIGE_SOCIAL_ACCOUNTS','BUFFER_ACCESS_TOKEN','FACEBOOK_PAGE_ACCESS_TOKEN'])
    if(env[name])blockers.push('production_capability_present:'+name);
  // The committed price review is a reference, not a daily deploy requirement.
  // A fresh operator attestation must confirm these exact sources and rates.
  if(!fs.existsSync(pricingAttestationPath))blockers.push('pricing_attestation_missing');
  else{
    try{
      attestation=JSON.parse(fs.readFileSync(pricingAttestationPath,'utf8'));
      const controls=attestation.providerSpendingControls;
      const app=attestation.applicationExecutionBudget;
      const acknowledgment=attestation.billingRiskAcknowledgment;
      if(attestation.checkedAt!==day||!attestation.reviewer||String(attestation.reviewer).startsWith('REPLACE_')||
        attestation.googleSource!==PRICE_SOURCE.google||attestation.openaiSource!==PRICE_SOURCE.openai||
        !app||app.stage1Usd!==LIMITS.maxUsd||app.developmentUsd!==LIMITS.developmentMaxUsd||
        app.maxRequests!==LIMITS.maxRequests||app.maxInputTokens!==LIMITS.maxInputTokens||
        app.maxOutputTokens!==LIMITS.maxOutputTokens||
        !Number.isFinite(attestation.priorDevelopmentUsd)||attestation.priorDevelopmentUsd<0||
        attestation.priorDevelopmentUsd>11||
        !controls||Object.keys(controls).sort().join(',')!=='google,openai'||
        ['google','openai'].some(p=>!validProviderControl(controls[p]))||
        acknowledgment?.accepted!==true||acknowledgment.text!==BILLING_RISK_TEXT||
        acknowledgment.acknowledgedBy!==attestation.reviewer||
        !Number.isFinite(Date.parse(acknowledgment.acknowledgedAt))||
        acknowledgment.acknowledgedAt.slice(0,10)!==day||
        Object.keys(MODELS).some(m=>attestation.models?.[m]?.input!==MODELS[m].input||
          attestation.models?.[m]?.output!==MODELS[m].output))blockers.push('pricing_or_provider_controls_attestation_invalid');
    }catch{blockers.push('pricing_or_provider_controls_attestation_invalid');}
  }
  if(fs.existsSync(path.join(runsPath,'stage1-budget.json'))||
    fs.existsSync(path.join(runsPath,'stage1-native-captures.jsonl'))||
    fs.existsSync(path.join(runsPath,'stage1-budget.json.lock')))
    blockers.push('existing_run_requires_reconciliation');
  return {freeze,attestation,budgetPlan,blockers};
}
async function inspectNativeReadiness({env=process.env,fetchFn=fetch,now=new Date(),pricingAttestationPath=attestationPath}={}){
  const local=inspectLocal({env,now,pricingAttestationPath});
  let access={ready:false,google:{credentialPresent:!!env.PAIGE_BENCHMARK_GEMINI_API_KEY,available:[]},
    openai:{credentialPresent:!!env.PAIGE_BENCHMARK_OPENAI_API_KEY,available:[]}};
  if(!local.blockers.some(b=>b.startsWith('production_capability_present:'))){
    try{access=await verifyAccountAccess(env,fetchFn);}catch(e){local.blockers.push('account_model_list_failed:'+String(e.code||e.message));}
  }
  if(!access.ready)local.blockers.push('account_specific_model_access_unverified');
  return {ready:local.blockers.length===0,blockers:local.blockers,freeze:local.freeze,
    attestation:local.attestation,budgetPlan:local.budgetPlan,access};
}
module.exports={inspectLocal,inspectNativeReadiness,LIMITS,EXPECTED_FREEZE_SHA,BILLING_RISK_TEXT};
