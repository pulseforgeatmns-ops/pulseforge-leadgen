'use strict';
// Synthetic-only, isolated benchmark. No production imports, DB, sender or publisher.
const fs=require('fs'),path=require('path'),crypto=require('crypto');
const {MODELS,PRICE_SOURCE,Budget,verifyAccountAccess,generate}=require('./comparison-adapter');
const root=path.resolve(__dirname,'../..');
const freezePath=path.join(__dirname,'model-native-freeze.v1.json');
const EXPECTED_FREEZE_SHA='37e71460ecb17a6ae17608f67d6c8407b5c8b73bc35facc1cca953b9a8532a95';
const attestationPath=path.join(__dirname,'stage1-pricing-attestation.local.json');
const sha=b=>crypto.createHash('sha256').update(b).digest('hex');
function pricingAttestation(){
  if(!fs.existsSync(attestationPath))return {ready:false,reason:'pricing_attestation_missing'};
  const a=JSON.parse(fs.readFileSync(attestationPath,'utf8'));
  const today=new Date().toISOString().slice(0,10);
  if(a.checkedAt!==today||!a.reviewer||String(a.reviewer).startsWith('REPLACE_')||
    !a.googleSource||!a.openaiSource||
    !a.accountLimitsConfirmed||!Number.isFinite(a.accountLimitsConfirmed.stage1Usd)||
    a.accountLimitsConfirmed.stage1Usd<=0||a.accountLimitsConfirmed.stage1Usd>11||
    !Number.isFinite(a.accountLimitsConfirmed.developmentUsd)||
    a.accountLimitsConfirmed.developmentUsd<=0||a.accountLimitsConfirmed.developmentUsd>22||
    Object.keys(MODELS).some(m=>a.models?.[m]?.input!==MODELS[m].input||
      a.models?.[m]?.output!==MODELS[m].output))throw Error('pricing_attestation_invalid');
  return {ready:true,checkedAt:a.checkedAt,reviewer:a.reviewer};
}
function preflight(){
  const bytes=fs.readFileSync(freezePath),freeze=JSON.parse(bytes);
  if(sha(bytes)!==EXPECTED_FREEZE_SHA)throw Error('freeze_hash_changed');
  if(sha(freeze.prompt)!==freeze.prompt_sha256)throw Error('prompt_hash_changed');
  if(sha(fs.readFileSync(path.join(root,'benchmarks/paige/fixtures.v1.json')))!==freeze.source_manifest_sha256)throw Error('fixture_manifest_changed');
  if(freeze.fixtures.length!==9||freeze.held_out_used!==false||freeze.fixtures.some(f=>f.input?.tenant_id!=='BENCHMARK_ONLY'||f.input?.evidence?.some(e=>e.source!=='synthetic_fixture_record')))throw Error('non_synthetic_fixture');
  if(freeze.models.length!==5||freeze.models.some(m=>!MODELS[m]))throw Error('cohort_changed');
  for(const name of ['DATABASE_URL','BREVO_API_KEY','PAIGE_SOCIAL_ACCOUNTS','BUFFER_ACCESS_TOKEN','FACEBOOK_PAGE_ACCESS_TOKEN'])if(process.env[name])throw Error('production_capability_present:'+name);
  if(PRICE_SOURCE.checkedAt!==new Date().toISOString().slice(0,10))throw Error('pricing_review_expired');
  return freeze;
}
async function main(){
  const freeze=preflight();
  const access=await verifyAccountAccess();
  if(!access.ready)throw Error('account_specific_model_access_unverified');
  const pricing=pricingAttestation();
  if(!process.argv.includes('--run')){
    process.stdout.write(JSON.stringify({ready:pricing.ready,run:false,fixtureCount:9,
      cohorts:freeze.models,pricing:PRICE_SOURCE,pricingAttestation:pricing,access},null,2)+'\n');
    return;
  }
  if(!pricing.ready)throw Error(pricing.reason);
  const dir=path.join(__dirname,'runs');fs.mkdirSync(dir,{recursive:true,mode:0o700});
  const ledgerPath=path.join(dir,'stage1-budget.json');
  const capturePath=path.join(dir,'stage1-native-captures.jsonl');
  if(fs.existsSync(capturePath)||fs.existsSync(ledgerPath))throw Error('existing_run_requires_review');
  const budget=new Budget({ledgerPath,maxRequests:270,maxInputTokens:1620000,maxOutputTokens:1105920,maxUsd:11,developmentMaxUsd:22});
  try{
    for(const fixture of freeze.fixtures){
      const user=JSON.stringify(fixture.input);
      for(const model of freeze.models){
        const result=await generate({model,system:freeze.prompt,user,outputCap:fixture.input.channel==='blog'?4096:2048,budget});
        const record={fixtureId:fixture.id,category:fixture.category,contextLevel:fixture.context_level,
          track:'model_native',stage:'initial_unedited',fixtureSha256:sha(JSON.stringify(fixture.input)),promptSha256:freeze.prompt_sha256,
          ...result};
        // Append and sync before another provider request. Raw output is retained verbatim.
        const fd=fs.openSync(capturePath,'a',0o600);
        try{fs.writeSync(fd,JSON.stringify(record)+'\n');fs.fsyncSync(fd);}finally{fs.closeSync(fd);}
        if(!result.modelReturned||!result.modelReturned.startsWith(model))throw Error('returned_model_unverified');
      }
    }
    process.stdout.write(JSON.stringify({status:'captured',drafts:45,ledger:budget.ledger,output:capturePath})+'\n');
  }finally{budget.close();}
}
main().catch(e=>{process.stderr.write((e.code||e.message||'stage1_failed')+'\n');process.exitCode=2;});
