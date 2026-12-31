'use strict';
const {hash,missionScope,windowReason,clock}=require('../packages/acquisition-mission/DailyOutboundPolicy');
const {transaction}=require('./scoutBoundedAcquisitionBudget');
const {GovernedOutboundStore}=require('./governedOutboundStore');
const {operator}=require('./scoutQueueAdmission');
const {context}=require('./anchorInventoryWorker');
const {usage,proposal}=require('./anchorRamp');
const {need,DIGEST,sourceOnly,catalog}=require('./anchorV3');
const fresh=require('../utils/freshConfirmation');
const PURPOSE='anchor_emmett_v3_30d';
const ROOT='outbound_ebe5fd8135bbacf915cad8c5';
const DAY=86400000;
const latest=async db=>(await db.query(`SELECT id,event_type,payload FROM acquisition_outbound_events
  WHERE tenant_id='10' AND event_type IN ('anchor_ramp_approved','anchor_ramp_revoked')
  ORDER BY created_at DESC,id DESC LIMIT 1`)).rows[0];
function validate(row,revision,now) {
  const plan=row?.payload,s=plan?.scope;
  need(row?.event_type==='anchor_ramp_approved' && plan?.type===row.event_type &&
    hash(plan)===row.id && s.purpose===PURPOSE && s.prior===ROOT && s.revision===revision &&
    s.tenantId==='10' && s.catalog===DIGEST && s.operatorId==='33' && s.dailyCap===50 &&
    s.totalCap===879 && s.minimumSpacing===9 && s.maxSequenceStep===4 &&
    s.startHour===9 && s.endHour===17 && s.timeZone==='America/New_York' &&
    hash(s.weekdays)===hash([1,2,3,4,5]) && Date.parse(s.expiresAt)-Date.parse(s.startsAt)===30*DAY &&
    Date.parse(s.startsAt)<=now && now<Date.parse(s.expiresAt),'anchor_ramp_inactive');
  return s;
}
async function approval(pool,actor,req) {
  need(actor?.id==='33' && actor.role==='manager' && actor.sessionId &&
    req && Object.keys(req).every(k=>['startsAt','planHash','revoke'].includes(k)),'anchor_ramp_actor');
  const {startsAt,planHash,revoke=false}=req;
  need(typeof revoke==='boolean','anchor_ramp_request');
  return transaction(pool,async db=>{
    if(planHash)await db.query("SELECT pg_advisory_xact_lock(hashtext('anchor_emmett_v3_30d'))");
    else await db.query('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY');
    await operator(db,actor.id,actor.role);
    const {now,revision}=await context(db);
    const prev=await latest(db);
    let scope;
    if(revoke) {
      need(prev?.event_type==='anchor_ramp_approved','anchor_ramp_inactive');
      scope={tenantId:'10',purpose:PURPOSE,revision,operatorId:'33'};
    } else {
      const start=Date.parse(startsAt);
      need(!prev && start>=now-600000 && start<=now+30000 &&
        startsAt===new Date(start).toISOString(),'anchor_ramp_window');
      const program=await new GovernedOutboundStore(db,'10').program();
      need(program?.id===ROOT && program.authorized_by==='33' && program.policy.totalCap===1 &&
        program.policy.senderEmail===catalog().sender,'anchor_ramp_parent');
      const snapshot=await require('./acquisitionMissionPersistence').loadMissionSnapshot(
        program.source_mission_id,'10',db,{skipEnsure:true});
      sourceOnly(program,snapshot,null,true);
      need(hash(missionScope(snapshot.mission))===program.scope_hash,'anchor_ramp_scope');
      const base=proposal({program,source:snapshot.mission,startsAt,
        expiresAt:new Date(start+30*DAY).toISOString(),dailyCap:50,totalCap:879,
        minimumSpacing:9,operatorId:'33'}).scope;
      const {rows}=await db.query(`SELECT i.id,i.provider_message_id,i.snapshot FROM acquisition_outbound_items i
        JOIN acquisition_outbound_envelopes e ON e.id=i.envelope_id WHERE i.tenant_id='10'
        AND e.tenant_id='10' AND e.program_id=$1 AND i.status='sent' AND i.provider_message_id IS NOT NULL`,[ROOT]);
      need(rows.length===1,'anchor_ramp_parent_receipt');
      scope={...base,purpose:PURPOSE,revision,firstReceipt:hash(rows[0]),owners:program.policy.aoOwnerIds};
      await usage(db,scope,new Date(now),50);
    }
    const type=revoke?'anchor_ramp_revoked':'anchor_ramp_approved';
    const plan={scope,type,previousId:prev?.id||null},id=hash(plan);
    if(!planHash)return {plan,planHash:id};
    need(id===planHash && await fresh.consume(db,{sessionId:actor.sessionId,userId:actor.id,
      purpose:PURPOSE,planHash:id}),'anchor_ramp_confirmation');
    const saved=await db.query(`INSERT INTO acquisition_outbound_events(id,tenant_id,event_type,payload)
      VALUES($1,'10',$2,$3) ON CONFLICT DO NOTHING`,[id,type,plan]);
    need(saved.rowCount===1,'anchor_ramp_conflict');
    return {id,type};
  });
}
function childPolicy(scope,id,sourceMissionId,continuousOperation) {
  return {tenantId:'10',anchorV3:DIGEST,anchorRampGrant:id,sourceMissionId,
    senderEmail:scope.sender,inboxIntegrationId:scope.inbox,aoOwnerIds:scope.owners,
    dailyCap:50,totalCap:879,spacingMinutes:9,startsAt:scope.startsAt,expiresAt:scope.expiresAt,
    startHour:9,endHour:17,timeZone:'America/New_York',weekdays:[1,2,3,4,5],
    // Only first touches go into the existing immutable envelope. Steps 2–4
    // have a separate receipt ledger, under the same signed ceiling.
    maxSequenceStep:1,anchorAcquisitionGates:true,enrichmentLimit:0,preparationAttemptsPerDay:3,
    ...(continuousOperation?{anchorContinuousOperation:continuousOperation}:{})};
}
async function current(db,program) {
  const {now,revision}=await context(db);
  const row=await latest(db),scope=validate(row,await require('./anchorReleaseTransfer').bound(db,row,revision,'ramp'),now);
  need(program?.mode==='active' && program.tenant_id==='10' && program.authorized_by==='33' &&
    hash(program.policy)===program.policy_hash && (program.id===ROOT?
      program.policy_hash===scope.priorHash && program.scope_hash===scope.priorScope :
      hash(childPolicy(scope,row.id,program.source_mission_id,program.policy.anchorContinuousOperation))===program.policy_hash),'anchor_ramp_program');
  await operator(db,'33','manager');
  if(program.policy.anchorContinuousOperation){
    const m=(await db.query("SELECT payload FROM acquisition_missions WHERE tenant_id='10' AND id=$1",[program.source_mission_id])).rows[0]?.payload;
    need(m,'continuous_mission_missing');
    await require('./anchorContinuousPreparation').authorization(db,program.policy.anchorContinuousOperation,m);
  }
  return {id:row.id,scope,now:new Date(now)};
}
async function guard(db,program,day) {
  const grant=await current(db,program);
  const budget=await usage(db,grant.scope,grant.now,50);
  need(day===budget.day && budget.due,'anchor_ramp_spacing_or_capacity');
  return budget;
}
module.exports={approval,validate,latest,current,childPolicy,guard,ROOT};
