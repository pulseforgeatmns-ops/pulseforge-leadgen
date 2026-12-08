'use strict';
// Read-only local preflight. It never calls generation. Model-list GETs require supplied keys.
const fs=require('fs'),path=require('path'),crypto=require('crypto'),cp=require('child_process');
const {MODELS,PRICE_SOURCE,verifyAccountAccess}=require('./comparison-adapter');
const root=path.resolve(__dirname,'../..');
const fixturePath=path.join(root,'benchmarks/paige/fixtures.v1.json');
const fixtureBytes=fs.readFileSync(fixturePath);
const fixtures=JSON.parse(fixtureBytes).fixtures;
const dev=fixtures.filter(f=>f.split==='development'&&!f.negative_governance);
const selected=[...new Map(dev.map(f=>[f.category,dev.find(x=>x.category===f.category)])).values()];
const sha=x=>crypto.createHash('sha256').update(x).digest('hex');
const nativePrompt='You are writing for the audience and objective in the supplied synthetic brief. Use only supplied evidence. Make no unsupported claim. Write the requested communication in a natural voice suited to its channel. Return the draft only.';
async function main(){
  const policyPath=path.join(root,'services/paigeGovernancePolicy.js');
  const gov=fs.existsSync(policyPath)
    ?cp.spawnSync(process.execPath,[path.join(__dirname,'governance-dev-runner.js')],{cwd:root,encoding:'utf8',timeout:10000})
    :null;
  const governance=gov?.status===0&&gov.stdout
    ?JSON.parse(gov.stdout)
    :{error:gov?'governance_runner_failed':'governance_patch_not_in_branch'};
  const access=await verifyAccountAccess();
  const nativeFreeze=JSON.parse(fs.readFileSync(path.join(__dirname,'model-native-freeze.v1.json'),'utf8'));
  const promptSources=['paigeAgent.js','services/paigeGovernedOutreachComposer.js','services/anchorGovernedPaigePipeline.js'];
  const manifest={version:'paige-stage1-preflight.v1',at:new Date().toISOString(),fixtureSha256:sha(fixtureBytes),
    selected: selected.map(f=>({id:f.id,category:f.category,contextLevel:f.context_level,inputSha256:sha(JSON.stringify(f.input))})),
    nativePromptSha256:sha(nativePrompt),nativePrompt,
    pipelineSourceHashes:Object.fromEntries(promptSources.map(f=>[f,sha(fs.readFileSync(path.join(root,f)))])),
    exactPipelinePromptHashesCaptured:false,
    pricing:PRICE_SOURCE,models:Object.keys(MODELS),accountAccess:access,governance,
    modelNativeReady:false,modelNativeBlockers:[],paigePipelineReady:false,paigePipelineBlockers:[]};
  if(selected.length!==9||nativeFreeze.fixtures.length!==9)manifest.modelNativeBlockers.push('nine_categories_not_selected');
  if(!access.ready)manifest.modelNativeBlockers.push('dedicated_account_specific_model_access_unverified');
  const priceAttestation=path.join(__dirname,'stage1-pricing-attestation.local.json');
  if(!fs.existsSync(priceAttestation))manifest.modelNativeBlockers.push('account_pricing_attestation_missing');
  if(nativeFreeze.source_manifest_sha256!==manifest.fixtureSha256||nativeFreeze.prompt_sha256!==manifest.nativePromptSha256)manifest.modelNativeBlockers.push('native_fixture_or_prompt_hash_changed');
  if(PRICE_SOURCE.checkedAt!==new Date().toISOString().slice(0,10))manifest.modelNativeBlockers.push('pricing_review_expired');
  manifest.modelNativeReady=manifest.modelNativeBlockers.length===0;
  if(!governance.results?.every(x=>x.pass))manifest.paigePipelineBlockers.push('governance_development_probes_failed');
  manifest.paigePipelineBlockers.push('governance_patch_not_deployed_or_end_to_end_verified');
  manifest.paigePipelineBlockers.push('trusted_evidence_rows_not_verified_in_production');
  manifest.paigePipelineBlockers.push('exact_pipeline_prompt_hashes_not_frozen');
  manifest.paigePipelineReady=manifest.modelNativeReady&&manifest.paigePipelineBlockers.length===0;
  process.stdout.write(JSON.stringify(manifest,null,2)+'\n');
  process.exitCode=manifest.modelNativeReady?0:2;
}
main().catch(e=>{process.stderr.write((e.code||'preflight_failed')+'\n');process.exitCode=1;});
