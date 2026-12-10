'use strict';

/** Fixture-confined Sketch use accounting on the existing Max root budget ledger. */
const {randomUUID} = require('node:crypto');
const {fingerprint,validateObjectiveContract} = require('../objectiveOrchestration/ObjectiveContract');
const {toMicro} = require('../objectiveOrchestration/ObjectiveBudget');
const DIMENSIONS = new Set(['usd','calls','revision_iterations']);
const MICRO = 1000000n;
function fail(code) {const e=new Error(code);e.code=code;throw e;}
function required(v,code) {if (typeof v!=='string'||!v.trim()) fail(code);return v;}
function micro(v,positive=true) {
  if (typeof v!=='string'||!/^(0|[1-9]\d*)$/.test(v)) fail('sketch_resource_amount_invalid');
  const n=BigInt(v);if (positive&&n===0n) fail('sketch_resource_amount_invalid');return n;
}
function immutable(input) {
  const tenantId=required(input.tenantId,'sketch_resource_identity_invalid');
  const rootTaskId=required(input.rootTaskId,'sketch_resource_identity_invalid');
  const childTaskId=required(input.childTaskId,'sketch_resource_identity_invalid');
  const effectKey=required(input.effectKey,'sketch_resource_identity_invalid');
  const provider=required(input.provider,'sketch_resource_provider_invalid');
  const dimension=input.dimension;
  if (!DIMENSIONS.has(dimension)||!Number.isSafeInteger(input.fenceEpoch)||input.fenceEpoch<0)
    fail('sketch_resource_identity_invalid');
  const amount=micro(input.amountMicro);
  if (dimension!=='usd'&&amount!==MICRO) fail('sketch_resource_amount_invalid');
  return {tenantId,rootTaskId,childTaskId,fenceEpoch:input.fenceEpoch,dimension,effectKey,provider,
    ownershipToken:input.ownershipToken||null,
    amountMicro:amount.toString(),fingerprint:fingerprint({tenantId,rootTaskId,childTaskId,
      fenceEpoch:input.fenceEpoch,dimension,effectKey,provider,amountMicro:amount.toString()})};
}
const key=r=>[r.tenantId,r.rootTaskId,r.childTaskId,r.fenceEpoch,r.dimension,r.effectKey];
const rowKey=r=>[r.tenant_id,r.root_task_id,r.child_task_id,r.fence_epoch,r.dimension,r.effect_key];
const LOOKUP=`SELECT * FROM sketch_resource_uses WHERE tenant_id=$1 AND root_task_id=$2 AND child_task_id=$3
  AND fence_epoch=$4 AND dimension=$5 AND effect_key=$6`;
function createSketchResourceAccounting(pool,{fixtureReconciler}={}) {
  async function transaction(fn) {
    const db=await pool.connect();let broken=false;
    try {await db.query('BEGIN');await db.query("SET LOCAL lock_timeout='5000ms'");
      const out=await fn(db);await db.query('COMMIT');return out;
    } catch(e) {try {await db.query('ROLLBACK');} catch (_) {broken=true;} throw e;}
    finally {db.release(broken||undefined);}
  }
  function gate(input) {
    if (!process.env.NODE_TEST_CONTEXT||input.fixtureOnly!==true) fail('sketch_resource_authority_unavailable');
  }
  async function rootAndTurn(db,r,{reconcile=false}={}) {
    const root=(await db.query(`SELECT * FROM max_durable_execution_tasks WHERE tenant_id=$1 AND id=$2 FOR UPDATE`,
      [r.tenantId,r.rootTaskId])).rows[0];
    if (!root||root.specialist!=='max_objective'||!root.immutable_input?.sketchObjectiveMode
        ||(!reconcile&&['completed','failed','cancelled','escalated'].includes(root.state))) fail('sketch_resource_root_invalid');
    const task=(await db.query(`SELECT * FROM max_durable_execution_tasks WHERE tenant_id=$1 AND id=$2 FOR UPDATE`,
      [r.tenantId,r.childTaskId])).rows[0];
    const turn=(await db.query(`SELECT * FROM sketch_objective_turns WHERE tenant_id=$1 AND root_task_id=$2 AND child_task_id=$3`,
      [r.tenantId,r.rootTaskId,r.childTaskId])).rows[0];
    // Package 4 tests use parked, non-callable turns. No owner or provider is activated.
    const parked=task?.state==='requested'&&task.ownership_token===null&&r.ownershipToken===null;
    const active=['claimed','running'].includes(task?.state)&&task?.ownership_token===r.ownershipToken
      &&r.ownershipToken!==null&&task.lease_expires_at&&new Date(task.lease_expires_at).getTime()>Date.now();
    if (!task||!turn||!turn.synthetic||task.specialist!=='sketch'
        ||task.parent_task_id!==r.rootTaskId||(!reconcile&&(!parked&&!active
        ||Number(task.fence_epoch)!==r.fenceEpoch))) fail('sketch_resource_task_fenced');
    const request=turn.finalized_request;
    if (request.taskId!==r.childTaskId||request.limits?.budgetAuthorizationRef==null)
      fail('sketch_resource_turn_invalid');
    const deadline=new Date(request.limits.deadlineAt);
    if (!Number.isFinite(deadline.getTime())||(!reconcile&&(deadline.getTime()<=Date.now()
        ||(task.deadline_at&&new Date(task.deadline_at).getTime()<=Date.now())))) fail('sketch_resource_deadline');
    if (!reconcile&&Number(task.recovery_attempts)>Number(task.retry_budget)) fail('sketch_resource_retry_exhausted');
    const contract=validateObjectiveContract(root.immutable_input.contract,{allowExpired:true});
    if (!contract.allowedProviders.includes(r.provider)) fail('sketch_resource_provider_ineligible');
    if (!Object.hasOwn(contract.budget.caps,r.dimension)) fail('sketch_resource_root_cap_missing');
    if (reconcile) return {root,turn,contract,deadline};
    const grant=(await db.query(`SELECT g.* FROM sketch_context_grants g
      WHERE g.tenant_id=$1 AND g.site_id=$2 AND g.objective_id=$3 AND g.kind='budget'
        AND g.grant_ref=$4 AND g.synthetic=TRUE FOR SHARE`,
      [r.tenantId,turn.site_id,turn.objective_id,request.limits.budgetAuthorizationRef])).rows[0];
    if (!grant||grant.approved_at>new Date()||(grant.expires_at&&grant.expires_at<=new Date())
        ||(await db.query(`SELECT 1 FROM sketch_context_grant_revocations WHERE tenant_id=$1 AND site_id=$2
          AND kind='budget' AND grant_ref=$3`,[r.tenantId,turn.site_id,grant.grant_ref])).rowCount
        ||fingerprint(grant.content)!==grant.content_hash) fail('sketch_resource_grant_invalid');
    const bounds=grant.content;
    if (bounds.currency!=='USD'||!Object.hasOwn(bounds,'maximumChargeMicros')
        ||!Object.hasOwn(bounds,'maximumProviderCalls')||!Object.hasOwn(bounds,'maximumRevisionIterations'))
      fail('sketch_resource_grant_invalid');
    const turnLimit=r.dimension==='usd'?micro(request.limits.maximumChargeMicros,false)
      :BigInt(r.dimension==='calls'?request.limits.maximumProviderCalls:request.limits.maximumRevisionIterations)*MICRO;
    const grantLimit=r.dimension==='usd'?micro(bounds.maximumChargeMicros,false)
      :BigInt(r.dimension==='calls'?bounds.maximumProviderCalls:bounds.maximumRevisionIterations)*MICRO;
    if (turnLimit>grantLimit) fail('sketch_resource_grant_invalid');
    return {root,turn,contract,turnLimit,deadline};
  }
  async function totals(db,r) {
    const rows=(await db.query(`SELECT child_task_id,state,amount_micro,actual_micro FROM sketch_resource_uses
      WHERE tenant_id=$1 AND root_task_id=$2 AND dimension=$3`,[r.tenantId,r.rootTaskId,r.dimension])).rows;
    let turn=0n;for(const x of rows) if(String(x.child_task_id)===r.childTaskId&&x.state!=='released')
      turn+=BigInt(x.state==='settled'?x.actual_micro:x.amount_micro);
    // This is Max's existing objective root budget ledger, also read by getObjectiveBudget.
    const ev=(await db.query(`SELECT event,detail FROM max_durable_execution_task_events
      WHERE tenant_id=$1 AND task_id=$2 AND event=ANY($3::text[]) ORDER BY id`,
      [r.tenantId,r.rootTaskId,['objective_budget_reserved','objective_budget_settled','objective_budget_released']])).rows;
    const reservations=new Map();for(const e of ev) {
      const d=e.detail||{};
      if(e.event==='objective_budget_reserved') reservations.set(d.reservationId,{dimension:d.dimension,amount:BigInt(d.micro),state:'reserved'});
      else {const x=reservations.get(d.reservationId);if(x) {x.state=e.event==='objective_budget_settled'?'settled':'released';
        if(x.state==='settled') x.amount=BigInt(d.micro);}}
    }
    let root=0n;for(const x of reservations.values()) if(x.dimension===r.dimension&&x.state!=='released') root+=x.amount;
    return {turn,root};
  }
  async function event(db,row,kind,detail={}) {
    await db.query(`INSERT INTO sketch_resource_use_events
      (tenant_id,root_task_id,child_task_id,fence_epoch,dimension,effect_key,event,detail)
      VALUES($1,$2,$3,$4,$5,$6,$7,$8::jsonb)`,[...rowKey(row),kind,JSON.stringify(detail)]);
  }
  async function budgetEvent(db,root,row,kind,amount,extra={}) {
    await db.query(`INSERT INTO max_durable_execution_task_events
      (task_id,tenant_id,fence_epoch,event,from_state,to_state,detail)
      VALUES($1,$2,$3,$4,$5,$5,$6::jsonb)`,[root.id,root.tenant_id,root.fence_epoch,`objective_budget_${kind}`,root.state,
      JSON.stringify({reservationId:row.reservation_id,taskId:row.child_task_id,dimension:row.dimension,
        micro:String(amount),fenceEpoch:Number(row.fence_epoch),sketchEffectKey:row.effect_key,...extra})]);
  }
  async function reserve(input={}) {
    gate(input);const r=immutable(input);
    return transaction(async db=>{
      // First take the same root lock as Max budget operations. Exact replay
      // remains readable after deadline expiry or grant revocation.
      await rootAndTurn(db,r,{reconcile:true});
      const prior=(await db.query(LOOKUP,key(r))).rows[0];
      if(prior) {if(prior.fingerprint!==r.fingerprint) fail('sketch_resource_replay_conflict');
        return {reservationId:prior.reservation_id,state:prior.state,replay:true};}
      const {root,contract,turnLimit,deadline}=await rootAndTurn(db,r);
      const sum=await totals(db,r);const want=BigInt(r.amountMicro);
      if(sum.turn+want>turnLimit) fail('sketch_resource_turn_cap');
      if(sum.root+want>toMicro(contract.budget.caps[r.dimension])) fail('sketch_resource_root_cap');
      const id=randomUUID();
      const row=(await db.query(`INSERT INTO sketch_resource_uses
        (tenant_id,root_task_id,child_task_id,fence_epoch,dimension,effect_key,fingerprint,amount_micro,
         state,provider,deadline_at,reservation_id,synthetic)
        VALUES($1,$2,$3,$4,$5,$6,$7,$8,'reserved',$9,$10,$11,TRUE) RETURNING *`,
        [...key(r),r.fingerprint,r.amountMicro,r.provider,deadline,id])).rows[0];
      await event(db,row,'reserved',{amountMicro:r.amountMicro});
      await budgetEvent(db,root,row,'reserved',r.amountMicro);
      return {reservationId:id,state:'reserved',replay:false};
    });
  }
  async function transition(input,kind) {
    gate(input);const r=immutable(input);
    return transaction(async db=>{
      const {root}=await rootAndTurn(db,r,{reconcile:true});
      const row=(await db.query(`${LOOKUP} FOR UPDATE`,key(r))).rows[0];
      if(!row) fail('sketch_resource_unknown');
      if(row.fingerprint!==r.fingerprint||row.reservation_id!==input.reservationId) fail('sketch_resource_replay_conflict');
      const detail={proof:input.proof||null,actualMicro:kind==='settled'?input.actualMicro||null:null};
      if(row.state===kind) {
        const old=(await db.query(`SELECT detail FROM sketch_resource_use_events WHERE tenant_id=$1
          AND root_task_id=$2 AND child_task_id=$3 AND fence_epoch=$4 AND dimension=$5
          AND effect_key=$6 AND event=$7`,[...key(r),kind])).rows[0];
        if(!old||fingerprint(old.detail)!==fingerprint(detail)) fail('sketch_resource_replay_conflict');
        return {reservationId:row.reservation_id,state:kind,replay:true};
      }
      if(kind==='attempted') await rootAndTurn(db,r);
      if(['settled','released'].includes(row.state)) fail('sketch_resource_terminal_conflict');
      if(kind==='attempted'&&row.state!=='reserved') fail('sketch_resource_transition_invalid');
      if(kind==='uncertain'&&row.state!=='attempted') fail('sketch_resource_transition_invalid');
      if(kind==='settled'&&!['attempted','uncertain'].includes(row.state)) fail('sketch_resource_transition_invalid');
      if(kind==='released'&&row.state!=='reserved'&&
          (!['attempted','uncertain'].includes(row.state)||input.proof?.outcome!=='proven_unused'))
        fail('sketch_resource_proof_required');
      if(['settled','released'].includes(kind)&&(!input.proof||typeof input.proof.ref!=='string'||!input.proof.ref
          ||typeof fixtureReconciler!=='function'))
        fail('sketch_resource_proof_required');
      let actual=null;
      if(kind==='settled') {actual=micro(input.actualMicro,false);
        if(actual>BigInt(row.amount_micro)) fail('sketch_resource_actual_exceeds_reservation');}
      if(['settled','released'].includes(kind)) {
        const resolved=await fixtureReconciler({db,identity:r,proof:input.proof,kind,
          actualMicro:actual?.toString()||null});
        if(!resolved||resolved.synthetic!==true||resolved.ref!==input.proof.ref
            ||resolved.outcome!==(kind==='settled'?'charged':'proven_unused')
            ||(kind==='settled'&&resolved.actualMicro!==actual.toString()))
          fail('sketch_resource_proof_invalid');
      }
      const changed=(await db.query(`UPDATE sketch_resource_uses SET state=$7,actual_micro=$8,
        updated_at=clock_timestamp() WHERE tenant_id=$1 AND root_task_id=$2 AND child_task_id=$3
          AND fence_epoch=$4 AND dimension=$5 AND effect_key=$6 RETURNING *`,
        [...key(r),kind,actual===null?null:actual.toString()])).rows[0];
      await event(db,changed,kind,detail);
      if(kind==='settled') await budgetEvent(db,root,changed,'settled',actual,{reservedMicro:String(row.amount_micro)});
      if(kind==='released') await budgetEvent(db,root,changed,'released',row.amount_micro,{reason:input.proof.ref});
      return {reservationId:row.reservation_id,state:kind,replay:false};
    });
  }
  return Object.freeze({reserve,markAttempted:i=>transition(i,'attempted'),markUncertain:i=>transition(i,'uncertain'),
    settle:i=>transition(i,'settled'),release:i=>transition(i,'released')});
}
/** Read-only projection: every reported use is backed by the existing Max root budget event. */
async function reconcileSketchResultMetering(pool,{tenantId,rootTaskId,childTaskId}){
  const uses=(await pool.query(`SELECT * FROM sketch_resource_uses WHERE tenant_id=$1
    AND root_task_id=$2 AND child_task_id=$3 ORDER BY dimension,effect_key`,
    [tenantId,rootTaskId,childTaskId])).rows;
  const budget=(await pool.query(`SELECT id,event,detail FROM max_durable_execution_task_events
    WHERE tenant_id=$1 AND task_id=$2 AND event=ANY($3::text[]) ORDER BY id`,
    [tenantId,rootTaskId,['objective_budget_reserved','objective_budget_settled','objective_budget_released']])).rows;
  const byReservation=new Map();
  for(const e of budget){const id=e.detail?.reservationId;if(!id)continue;
    const list=byReservation.get(id)||[];list.push(e);byReservation.set(id,list);}
  const metering=[];
  for(const use of uses){
    const events=byReservation.get(use.reservation_id)||[];
    const reserved=events.filter(e=>e.event==='objective_budget_reserved');
    const terminal=events.filter(e=>e.event!=='objective_budget_reserved');
    const expected=use.state==='settled'?'objective_budget_settled':use.state==='released'?'objective_budget_released':null;
    if(reserved.length!==1||terminal.length!==(expected?1:0)
      ||(expected&&terminal[0].event!==expected)
      ||reserved[0].detail.taskId!==childTaskId||reserved[0].detail.dimension!==use.dimension
      ||reserved[0].detail.sketchEffectKey!==use.effect_key
      ||BigInt(reserved[0].detail.micro)!==BigInt(use.amount_micro)
      ||(expected&&BigInt(terminal[0].detail.micro)!==BigInt(expected==='objective_budget_settled'?use.actual_micro:use.amount_micro)))
      fail('sketch_resource_ledger_mismatch');
    const latest=(await pool.query(`SELECT id,event FROM sketch_resource_use_events WHERE tenant_id=$1
      AND root_task_id=$2 AND child_task_id=$3 AND fence_epoch=$4 AND dimension=$5 AND effect_key=$6
      ORDER BY id DESC LIMIT 1`,[tenantId,rootTaskId,childTaskId,use.fence_epoch,use.dimension,use.effect_key])).rows[0];
    if(!latest||latest.event!==use.state)fail('sketch_resource_ledger_mismatch');
    metering.push(Object.freeze({reservationRef:String(use.reservation_id),providerRef:use.provider,
      measuredUnits:`${use.state}:${use.dimension}:${use.state==='settled'?use.actual_micro:use.amount_micro}`,
      chargeMicros:use.dimension==='usd'&&use.state==='settled'?String(use.actual_micro):'0',
      settlementRef:`max-budget:${expected?terminal[0].id:reserved[0].id}:sketch-use:${latest.id}:${use.state}`}));
  }
  return Object.freeze(metering);
}
module.exports={createSketchResourceAccounting,reconcileSketchResultMetering};
