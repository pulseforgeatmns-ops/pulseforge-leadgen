'use strict';
// Synthetic-only, isolated benchmark. No production imports, DB, sender or publisher.
const fs=require('fs'),path=require('path'),crypto=require('crypto');
const {Budget,generate,returnedModelMatches}=require('./comparison-adapter');
const {inspectNativeReadiness,LIMITS}=require('./native-readiness');
const sha=b=>crypto.createHash('sha256').update(b).digest('hex');
async function main(){
  const readiness=await inspectNativeReadiness();
  if(!process.argv.includes('--run')){
    process.stdout.write(JSON.stringify({ready:readiness.ready,blockers:readiness.blockers,run:false,
      fixtureCount:readiness.freeze?.fixtures.length,cohorts:readiness.freeze?.models,
      budgetPlan:readiness.budgetPlan,access:readiness.access},null,2)+'\n');
    if(!readiness.ready)process.exitCode=2;
    return;
  }
  if(!readiness.ready)throw Error('native_readiness_failed:'+readiness.blockers.join(','));
  const freeze=readiness.freeze;
  const dir=path.join(__dirname,'runs');fs.mkdirSync(dir,{recursive:true,mode:0o700});
  const ledgerPath=path.join(dir,'stage1-budget.json');
  const capturePath=path.join(dir,'stage1-native-captures.jsonl');
  if(fs.existsSync(capturePath)||fs.existsSync(ledgerPath))throw Error('existing_run_requires_review');
  const budget=new Budget({...LIMITS,priorDevelopmentUsd:readiness.attestation.priorDevelopmentUsd,ledgerPath});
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
        if(!returnedModelMatches(model,result.modelReturned))throw Error('returned_model_unverified');
      }
    }
    process.stdout.write(JSON.stringify({status:'captured',drafts:45,ledger:budget.ledger,output:capturePath})+'\n');
  }finally{budget.close();}
}
main().catch(e=>{process.stderr.write((e.code||e.message||'stage1_failed')+'\n');process.exitCode=2;});
