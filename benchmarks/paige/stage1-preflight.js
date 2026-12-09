'use strict';
// Read-only preflight. Shared native gate with the runner; optional pipeline probes are separate.
const fs=require('fs'),path=require('path'),crypto=require('crypto'),cp=require('child_process');
const {inspectNativeReadiness}=require('./native-readiness');
const root=path.resolve(__dirname,'../..');
const sha=x=>crypto.createHash('sha256').update(x).digest('hex');
async function main(){
  const native=await inspectNativeReadiness();
  const policyPath=path.join(root,'services/paigeGovernancePolicy.js');
  const gov=fs.existsSync(policyPath)
    ?cp.spawnSync(process.execPath,[path.join(__dirname,'governance-dev-runner.js')],{cwd:root,encoding:'utf8',timeout:10000})
    :null;
  const governance=gov?.status===0&&gov.stdout
    ?JSON.parse(gov.stdout)
    :{error:gov?'governance_runner_failed':'governance_patch_not_in_branch'};
  const promptSources=['paigeAgent.js','services/paigeGovernedOutreachComposer.js','services/anchorGovernedPaigePipeline.js'];
  const report={version:'paige-stage1-preflight.v2',at:new Date().toISOString(),
    modelNativeReady:native.ready,modelNativeBlockers:native.blockers,
    fixtureSha256:native.freeze?.source_manifest_sha256,promptSha256:native.freeze?.prompt_sha256,
    selected:native.freeze?.fixtures.map(f=>({id:f.id,category:f.category,contextLevel:f.context_level,
      inputSha256:sha(JSON.stringify(f.input))})),
    models:native.freeze?.models,budgetPlan:native.budgetPlan,accountAccess:native.access,
    pricingAttestation:native.attestation?{checkedAt:native.attestation.checkedAt,
      reviewer:native.attestation.reviewer,
      applicationExecutionBudget:native.attestation.applicationExecutionBudget,
      providerSpendingControls:native.attestation.providerSpendingControls,
      billingRiskAcknowledged:native.attestation.billingRiskAcknowledgment?.accepted===true}:null,
    governance,pipelineSourceHashes:Object.fromEntries(promptSources.map(f=>[f,sha(fs.readFileSync(path.join(root,f)))])),
    paigePipelineReady:false,paigePipelineBlockers:[
      ...(!governance.results?.every(x=>x.pass)?['governance_development_probes_failed']:[]),
      'governance_patch_not_deployed_or_end_to_end_verified',
      'trusted_evidence_rows_not_verified_in_staging',
      'exact_pipeline_prompt_hashes_not_frozen',
    ]};
  process.stdout.write(JSON.stringify(report,null,2)+'\n');
  if(!native.ready)process.exitCode=2;
}
main().catch(e=>{process.stderr.write((e.code||e.message||'preflight_failed')+'\n');process.exitCode=1;});
