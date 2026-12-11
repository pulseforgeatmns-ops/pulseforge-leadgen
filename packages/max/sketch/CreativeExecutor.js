'use strict';

/** Test-confined Max objective-driver adapter. Production registry stays empty. */
const {validateSketchExecutionRequestV1,validateSketchResultV1,fingerprintSketchRequest}=require('./Contract');
const {validateSketchAdmissionContextSnapshotV1}=require('./StageAContracts');
const {validateSketchObjectiveTurnV1}=require('./StageBTurn');
const {canonical}=require('../objectiveOrchestration/ObjectiveContract');
const authority=require('./ContextAuthority');
const {STAGES}=require('./CreativeLifecycle');
const {reconcileSketchResultMetering}=require('./ResourceAccounting');
const ALLOWED={site_design:'draft',site_revision:'draft',visual_evaluation:'observe'};
function fail(code){const e=new Error(code);e.code=code;throw e;}
async function assertCreativeCheckpoints({pool,artifactStore,request,revisionId}){
  const needed=request.capability==='visual_evaluation'?['render','critique','final_preview']:STAGES;
  const rows=(await pool.query(`SELECT detail FROM sketch_artifact_events WHERE tenant_id=$1 AND site_id=$2
    AND revision_id=$3 AND event_type='creative_stage_checkpoint' ORDER BY event_id`,
    [request.tenantId,request.target.siteId,revisionId])).rows;
  const keys=new Set(rows.map(x=>`${x.detail.iteration}:${x.detail.stage}`));
  const stages=new Set(rows.map(x=>x.detail.stage));
  if(keys.size!==rows.length||needed.some(stage=>!stages.has(stage)))fail('sketch_executor_checkpoint_incomplete');
  const auth={authenticated:true,tenantId:request.tenantId,objectiveId:request.objective.id};
  for(const stage of needed){
    const e=rows.find(x=>x.detail.stage===stage)?.detail;
    if(e.taskId!==request.taskId||e.delegationId!==request.delegationId||!e.artifactId||!e.manifestHash)
      fail('sketch_executor_checkpoint_binding');
    const item=await artifactStore.getArtifact(auth,{tenantId:request.tenantId,artifactId:e.artifactId});
    if(item.manifest.manifestHash!==e.manifestHash||item.manifest.revisionId!==revisionId)
      fail('sketch_executor_checkpoint_binding');
  }
}

async function bindFinalizedTurn({pool,tasks,ctx}){
  if(!process.env.NODE_TEST_CONTEXT)fail('sketch_executor_unavailable');
  if(!ctx?.owner||ctx.owner.tenantId!==ctx.tenantId||ctx.owner.taskId!==ctx.taskId)
    fail('sketch_executor_fence_invalid');
  await tasks.requireOwner(ctx.owner);
  const db=await pool.connect();
  try{
    await db.query('BEGIN');
    const task=(await db.query(`SELECT * FROM max_durable_execution_tasks WHERE tenant_id=$1 AND id=$2 FOR SHARE`,
      [ctx.tenantId,ctx.taskId])).rows[0];
    const turn=(await db.query(`SELECT * FROM sketch_objective_turns WHERE tenant_id=$1 AND root_task_id=$2
      AND child_task_id=$3`,[ctx.tenantId,ctx.rootTaskId,ctx.taskId])).rows[0];
    if(!task||!turn||!turn.synthetic||task.specialist!=='sketch'||task.state!=='running'
      ||task.parent_task_id!==ctx.rootTaskId||task.ownership_token!==ctx.owner.ownershipToken
      ||Number(task.fence_epoch)!==ctx.owner.fenceEpoch||task.execution_scope?.sketchTurn!==true)
      fail('sketch_executor_fence_invalid');
    const request=validateSketchExecutionRequestV1(task.immutable_input?.finalizedRequest);
    if(!Object.hasOwn(ALLOWED,request.capability)||request.authority!==ALLOWED[request.capability]
      ||request.publication!==null)fail('sketch_executor_capability_denied');
    const identity=(await db.query(`SELECT * FROM sketch_cer_admission_identities WHERE tenant_id=$1
      AND logical_request_key=$2`,[ctx.tenantId,turn.logical_request_key])).rows[0];
    const snapshotRow=identity&&(await db.query(`SELECT snapshot FROM sketch_admission_context_snapshots
      WHERE tenant_id=$1 AND snapshot_hash=$2`,[ctx.tenantId,identity.snapshot_hash])).rows[0];
    const delegation=(await db.query(`SELECT * FROM specialist_delegations WHERE tenant_id=$1 AND id=$2`,
      [ctx.tenantId,request.delegationId])).rows[0];
    if(!identity||!snapshotRow||!delegation)fail('sketch_executor_identity_missing');
    const snapshot=validateSketchAdmissionContextSnapshotV1(snapshotRow.snapshot);
    const bound=validateSketchObjectiveTurnV1(turn,snapshot);
    if(request.requestId!==identity.cer_id||request.taskId!==ctx.taskId||request.tenantId!==ctx.tenantId
      ||request.objective.id!==ctx.objectiveId||request.target.siteId!==turn.site_id
      ||request.delegationId!==turn.delegation_id||request.capability!==delegation.capability
      ||request.authority!==delegation.authority||delegation.specialist!=='sketch'
      ||turn.execution_fingerprint!==request.idempotency.requestFingerprint
      ||fingerprintSketchRequest(request)!==turn.execution_fingerprint
      ||task.immutable_input.executionFingerprint!==turn.execution_fingerprint
      ||task.immutable_input.snapshotHash!==snapshot.canonicalHash
      ||canonical(request)!==canonical(turn.finalized_request)||canonical(request)!==canonical(bound.request)
      ||ctx.input?.executionFingerprint!==turn.execution_fingerprint)
      fail('sketch_executor_identity_conflict');
    await authority.revalidateStageB({db,snapshot,actor:{id:request.actor.id,
      authorizedTenantId:request.tenantId,role:request.actor.role}});
    await db.query('COMMIT');
    return Object.freeze({request,snapshot,turnId:turn.turn_id,ordinal:Number(turn.ordinal)});
  }catch(e){await db.query('ROLLBACK').catch(()=>{});throw e;}
  finally{db.release();}
}

function createSketchCreativeExecutor({pool,tasks,artifactStore,fixturePipeline,fixtureReconciliationRef}={}){
  if(!pool||!tasks||!artifactStore||typeof fixturePipeline!=='function'
    ||typeof fixtureReconciliationRef!=='string')fail('sketch_executor_dependencies_missing');
  async function execute(ctx){
    if(!process.env.NODE_TEST_CONTEXT)fail('sketch_executor_unavailable');
    const {request,snapshot,turnId}=await bindFinalizedTurn({pool,tasks,ctx});
    if(ctx.isFenced?.())fail('sketch_executor_fence_invalid');
    let use=null;
    const resourceBase={fixtureOnly:true,tenantId:request.tenantId,rootTaskId:ctx.rootTaskId,
      childTaskId:ctx.taskId,fenceEpoch:ctx.owner.fenceEpoch,ownershipToken:ctx.owner.ownershipToken,
      provider:'deterministic_fixture'};
    const resourceInput={...resourceBase,dimension:'calls',
      effectKey:`creative:${request.idempotency.requestFingerprint}`,
      amountMicro:'1000000'};
    if(request.limits.maximumProviderCalls>0){
      use=await tasks.sketchResources.reserve(resourceInput);
      if(use.state!=='reserved')fail('sketch_executor_replay_requires_reconciliation');
      await tasks.sketchResources.markAttempted({...resourceInput,reservationId:use.reservationId});
    }
    const accountRevision=async effectKey=>{
      const input={...resourceBase,dimension:'revision_iterations',effectKey,
        amountMicro:'1000000'};
      const reservation=await tasks.sketchResources.reserve(input);
      if(reservation.state!=='reserved')fail('sketch_executor_replay_requires_reconciliation');
      await tasks.sketchResources.markAttempted({...input,reservationId:reservation.reservationId});
      await tasks.sketchResources.settle({...input,reservationId:reservation.reservationId,
        actualMicro:'1000000',proof:{ref:fixtureReconciliationRef,outcome:'charged'}});
      return reservation.reservationId;
    };
    let result;
    try {result=validateSketchResultV1(await fixturePipeline({ctx,request,snapshot,turnId,
      artifactStore,accountRevision}),request);
      const revisionId=result.artifactRefs.find(x=>x.kind==='source')?.revisionId;
      if(!revisionId)fail('sketch_executor_result_invalid');
      await assertCreativeCheckpoints({pool,artifactStore,request,revisionId});
      if(result.status!=='partial'||result.verification.state!=='pending'||!result.artifactRefs.length
        ||result.metering.length)fail('sketch_executor_result_invalid');}
    catch(e){
      if(use) await tasks.sketchResources.markUncertain({...resourceInput,reservationId:use.reservationId});
      e.effectful=Boolean(use);throw e;
    }
    if(ctx.isFenced?.())fail('sketch_executor_fence_invalid');
    await tasks.requireOwner(ctx.owner);
    if(use)await tasks.sketchResources.settle({...resourceInput,reservationId:use.reservationId,
      actualMicro:'1000000',proof:{ref:fixtureReconciliationRef,outcome:'charged'}});
    result=validateSketchResultV1({...result,metering:await reconcileSketchResultMetering(pool,
      {tenantId:request.tenantId,rootTaskId:ctx.rootTaskId,childTaskId:ctx.taskId})},request);
    const evidenceRefs=result.artifactRefs.map(x=>x.id);
    return {resultRef:{schemaVersion:'sketch.executor-report.v1',requestId:request.requestId,
      taskId:request.taskId,executionFingerprint:request.idempotency.requestFingerprint,
      result},evidenceRefs};
  }
  execute.actionClasses=[];
  return execute;
}
module.exports={bindFinalizedTurn,createSketchCreativeExecutor,assertCreativeCheckpoints};
