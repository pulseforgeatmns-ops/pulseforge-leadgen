'use strict';

/** Test-only source for Max's existing applyVerdict path. No production registry entry. */
const PV=require('../objectiveOrchestration/ObjectiveVerdict');
const {validateSketchExecutionRequestV1,validateSketchResultV1}=require('./Contract');
const {validateSketchAdmissionContextSnapshotV1}=require('./StageAContracts');
const {validateSketchObjectiveTurnV1}=require('./StageBTurn');
const {validateRenderEvidencePayloadV1}=require('./RenderContracts');
const {sha256}=require('./ArtifactManifest');
const {STAGES}=require('./CreativeLifecycle');
const {validateCreativeContractV1}=require('./CreativeContracts');
const {reconcileSketchResultMetering}=require('./ResourceAccounting');
const {canonical}=require('../objectiveOrchestration/ObjectiveContract');
const KIND='specialist_deliverable',SOURCE_ID='sketch:turn:v1';
const READS=Object.freeze({
  sketch_turn_identity:Object.freeze({params:['taskId'],sql:`SELECT to_jsonb(t) AS turn,to_jsonb(d) AS task,
      to_jsonb(i) AS admission,to_jsonb(s) AS snapshot,to_jsonb(g) AS delegation,now() AS db_now
    FROM sketch_objective_turns t
    JOIN max_durable_execution_tasks d ON d.tenant_id=t.tenant_id AND d.id=t.child_task_id
    JOIN sketch_cer_admission_identities i ON i.tenant_id=t.tenant_id AND i.logical_request_key=t.logical_request_key
    JOIN sketch_admission_context_snapshots s ON s.tenant_id=t.tenant_id AND s.snapshot_hash=t.snapshot_hash
    JOIN specialist_delegations g ON g.tenant_id=t.tenant_id AND g.id=t.delegation_id
    WHERE t.tenant_id=$1 AND t.root_task_id=$2::uuid AND t.child_task_id=$3::uuid LIMIT 1`}),
  sketch_revision:Object.freeze({params:['revisionId'],sql:`SELECT to_jsonb(r) AS revision FROM sketch_revisions r
    JOIN sketch_objective_turns t ON t.tenant_id=r.tenant_id AND t.site_id=r.site_id
      AND t.child_task_id::text=r.task_id WHERE t.tenant_id=$1 AND t.root_task_id=$2::uuid
      AND r.revision_id=$3 LIMIT 1`}),
  sketch_creative_checkpoints:Object.freeze({params:['revisionId'],sql:`SELECT e.detail FROM sketch_artifact_events e
    JOIN sketch_objective_turns t ON t.tenant_id=e.tenant_id AND t.site_id=e.site_id
    WHERE t.tenant_id=$1 AND t.root_task_id=$2::uuid AND t.child_task_id::text=e.detail->>'taskId'
      AND e.revision_id=$3 AND e.event_type='creative_stage_checkpoint' ORDER BY e.event_id LIMIT 20`}),
});
function observation(outcome,reasonCode,evidenceRefs=[]){return {kind:KIND,outcome,level:'observed',evidenceRefs,
  ...(reasonCode?{reasonCode}:{})};}
function fail(code){const e=new Error(code);e.code=code;throw e;}

async function inspectTurn({ctx,store}){
  const row=(await ctx.read('sketch_turn_identity',{taskId:ctx.taskId}))[0];
  if(!row)return observation('unverifiable','turn_missing');
  const {turn,task,admission,snapshot,delegation}=row;
  let request,result,sourceRef,renderRef;
  try{
    const saved=validateSketchAdmissionContextSnapshotV1(snapshot.snapshot);
    const validated=validateSketchObjectiveTurnV1(turn,saved);
    request=validateSketchExecutionRequestV1(validated.request);
    result=validateSketchResultV1(ctx.task.resultRef?.result,request);
    if(task.state!=='awaiting_verification'||task.id!==ctx.taskId||task.parent_task_id!==ctx.rootTaskId
      ||admission.cer_id!==request.requestId||delegation.id!==request.delegationId
      ||delegation.specialist!=='sketch'||delegation.capability!==request.capability
      ||task.immutable_input?.executionFingerprint!==request.idempotency.requestFingerprint
      ||ctx.task.resultRef?.executionFingerprint!==request.idempotency.requestFingerprint
      ||ctx.task.resultRef?.requestId!==request.requestId||ctx.task.resultRef?.taskId!==ctx.taskId
      ||result.status!=='partial'||result.verification.state!=='pending')
      fail('identity_mismatch');
    sourceRef=result.artifactRefs.find(x=>x.kind==='source');
    renderRef=result.artifactRefs.find(x=>x.kind==='render');
    if(!sourceRef||!renderRef||!result.evaluation?.renderEvidenceRefs.includes(renderRef.id))
      fail('evidence_missing');
  }catch(_){return observation('unverifiable','identity_or_report_invalid');}
  try{
    const metering=await reconcileSketchResultMetering(store.db,{tenantId:ctx.tenantId,
      rootTaskId:ctx.rootTaskId,childTaskId:ctx.taskId});
    if(canonical(metering)!==canonical(result.metering))
      return observation('unverifiable','metering_ledger_mismatch');
    if(metering.some(x=>!/:settled$|:released$/.test(x.settlementRef)))
      return observation('unverifiable','resource_use_unresolved');
  }catch(_){return observation('unverifiable','metering_ledger_mismatch');}
  const rev=(await ctx.read('sketch_revision',{revisionId:sourceRef.revisionId}))[0]?.revision;
  if(!rev||rev.tenant_id!==ctx.tenantId||rev.objective_id!==ctx.objectiveId
    ||rev.site_id!==request.target.siteId||rev.task_id!==ctx.taskId
    ||rev.delegation_id!==request.delegationId||rev.parent_revision_id!==request.baseline.siteRevisionId)
    return observation('unverifiable','revision_binding_invalid');
  const checkpoints=(await ctx.read('sketch_creative_checkpoints',{revisionId:sourceRef.revisionId})).map(x=>x.detail);
  const needed=request.capability==='visual_evaluation'?['render','critique','final_preview']:STAGES;
  const stageKeys=new Set(checkpoints.map(x=>`${x.iteration}:${x.stage}`));
  const stages=new Set(checkpoints.map(x=>x.stage));
  if(stageKeys.size!==checkpoints.length||needed.some(stage=>!stages.has(stage))
    ||checkpoints.some(x=>x.taskId!==ctx.taskId||x.delegationId!==request.delegationId))
    return observation('unverifiable','creative_checkpoint_missing');
  const auth={authenticated:true,tenantId:ctx.tenantId,objectiveId:ctx.objectiveId};
  for(const checkpoint of checkpoints){
    try{
      const item=await store.getArtifact(auth,{tenantId:ctx.tenantId,artifactId:checkpoint.artifactId});
      if(item.manifest.manifestHash!==checkpoint.manifestHash
        ||item.manifest.revisionId!==sourceRef.revisionId
        ||item.manifest.taskId!==ctx.taskId||item.manifest.delegationId!==request.delegationId)
        return observation('unverifiable','creative_checkpoint_integrity_invalid');
    }catch(_){return observation('unverifiable','creative_checkpoint_unavailable');}
  }
  let source,render,evidence;
  try{
    source=await store.getArtifact(auth,{tenantId:ctx.tenantId,artifactId:sourceRef.id});
    render=await store.getArtifact(auth,{tenantId:ctx.tenantId,artifactId:renderRef.id});
    evidence=validateRenderEvidencePayloadV1(JSON.parse(render.bytes.toString('utf8')));
  }catch(_){return observation('unverifiable','artifact_unavailable');}
  const bound=(a,ref,kind)=>a.manifest.kind===kind&&a.manifest.tenantId===ctx.tenantId
    &&a.manifest.objectiveId===ctx.objectiveId&&a.manifest.taskId===ctx.taskId
    &&a.manifest.delegationId===request.delegationId&&a.manifest.siteId===request.target.siteId
    &&a.manifest.revisionId===sourceRef.revisionId&&a.manifest.blob.sha256===ref.sha256
    &&a.manifest.artifactId===ref.id&&sha256(a.bytes)===ref.sha256;
  if(!bound(source,sourceRef,'source_bundle')||!bound(render,renderRef,'evaluation')
    ||evidence.status!=='completed'||evidence.tenantId!==ctx.tenantId
    ||evidence.objectiveId!==ctx.objectiveId||evidence.taskId!==ctx.taskId
    ||evidence.delegationId!==request.delegationId||evidence.siteId!==request.target.siteId
    ||evidence.sourceRevisionId!==sourceRef.revisionId||evidence.sourceArtifactId!==sourceRef.id
    ||evidence.sourceManifestHash!==source.manifest.manifestHash
    ||evidence.sourceContentHash!==sourceRef.sha256)
    return observation('unverifiable','render_binding_invalid');
  if(evidence.screenshots.map(x=>x.viewport).join(',')!=='desktop,tablet,mobile'
    ||!evidence.browserVersion.startsWith('Chrome')||!evidence.rendererVersion.startsWith('sketch-renderer-'))
    return observation('unverifiable','viewport_coverage_missing');
  for(const shot of evidence.screenshots){
    let artifact;try{artifact=await store.getArtifact(auth,{tenantId:ctx.tenantId,artifactId:shot.artifactId});}
    catch(_){return observation('unverifiable','screenshot_unavailable');}
    if(artifact.manifest.kind!=='rendered_preview'||artifact.manifest.revisionId!==sourceRef.revisionId
      ||sha256(artifact.bytes)!==shot.sha256||artifact.bytes.subarray(0,8).toString('hex')!=='89504e470d0a1a0a')
      return observation('unverifiable','screenshot_integrity_invalid');
  }
  const critiqueEvent=checkpoints.find(x=>x.stage==='critique');
  let critique;
  try{
    const artifact=await store.getArtifact(auth,{tenantId:ctx.tenantId,artifactId:critiqueEvent.artifactId});
    if(artifact.manifest.manifestHash!==critiqueEvent.manifestHash)throw new Error('critique hash');
    critique=validateCreativeContractV1('CreativeCritiqueV1',JSON.parse(artifact.bytes.toString('utf8')));
  }catch(_){return observation('unverifiable','critique_unavailable');}
  const shotIds=new Set(evidence.screenshots.map(x=>x.artifactId));
  if(critique.identity.taskId!==ctx.taskId||critique.identity.delegationId!==request.delegationId
    ||critique.identity.revisionId!==sourceRef.revisionId
    ||critique.content.renderEvidenceArtifactId!==renderRef.id
    ||critique.content.renderEvidenceHash!==render.manifest.manifestHash
    ||critique.content.screenshotRefs.some(x=>!shotIds.has(x)))
    return observation('unverifiable','critique_binding_invalid');
  const visual=critique.content.findings.filter(x=>x.classification==='subjective_judgment');
  if(!visual.length||visual.some(x=>!shotIds.has(x.evidenceRef)||x.verdict==='indeterminate'))
    return observation('unverifiable','visual_review_incomplete');
  if(visual.some(x=>x.verdict==='fail'))return observation('contradicted','visual_review_failed',[`sketch:${critiqueEvent.artifactId}`]);
  const required=['internal_navigation','responsive_overflow','accessibility_semantics','keyboard_focus'];
  for(const viewport of ['desktop','tablet','mobile'])for(const criterion of required){
    const finding=evidence.findings.find(x=>x.viewport===viewport&&x.route==='/'&&x.criterion===criterion);
    if(!finding||finding.verdict==='indeterminate')return observation('unverifiable','functional_coverage_missing');
    if(finding.verdict==='fail')return observation('contradicted','functional_check_failed',[`sketch:${renderRef.id}`]);
  }
  if(result.evaluation.overallVerdict==='fail')return observation('contradicted','creative_evaluation_failed',[`sketch:${renderRef.id}`]);
  if(result.evaluation.overallVerdict!=='pass')return observation('unverifiable','creative_evaluation_unverified');
  return observation('verified',null,[`sketch:${renderRef.id}`,`sketch:${sourceRef.id}`]);
}
function createSketchTurnVerifier({artifactStore,predicates=[]}={}){
  if(!process.env.NODE_TEST_CONTEXT||!artifactStore||!Array.isArray(predicates)||!predicates.length
    ||predicates.some(x=>!/^sketch_turn_[1-9][0-9]*_verified$/.test(x)))fail('sketch_verifier_unavailable');
  const allowed=new Set(predicates);
  return Object.freeze({id:SOURCE_ID,trusted:true,reads:READS,
    authority:Object.freeze({kinds:[KIND],predicates:[...allowed],roles:['step']}),
    async verify(ctx){
      const now=(await ctx.read('sketch_turn_identity',{taskId:ctx.taskId}))[0]?.db_now;
      if(!now)throw new Error('Sketch verification snapshot unavailable');
      const obs=await inspectTurn({ctx,store:artifactStore});
      return {observedAt:new Date(now).toISOString(),binding:{tenantId:ctx.tenantId,objectiveId:ctx.objectiveId,
        rootTaskId:ctx.rootTaskId,taskId:ctx.taskId,sourceId:SOURCE_ID,
        resultFingerprint:PV.resultFingerprint(ctx.task.resultRef,ctx.task.evidenceRefs),
        contractFingerprint:ctx.contractFingerprint,effectiveFingerprint:ctx.effectiveFingerprint},
        predicateResults:ctx.requiredPredicates.map(predicateId=>({predicateId,...(allowed.has(predicateId)
          ?obs:observation('unverifiable','predicate_not_authorized'))}))};
    }});
}
module.exports={SOURCE_ID,READS,createSketchTurnVerifier,inspectTurn};
