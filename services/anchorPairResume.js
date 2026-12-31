'use strict';
// New authority ID, unchanged benchmark and inventory accounting IDs.
const {hash}=require('../packages/acquisition-mission/DailyOutboundPolicy');
const {need}=require('./anchorV3');
const {transaction}=require('./scoutBoundedAcquisitionBudget');
const fresh=require('../utils/freshConfirmation');
const parent=require('./anchorReleaseTransfer');
const previous=require('./anchorMissionTransfer');
const FROM='18e435174e3e993e79be6d8e94b090406a059fd0';
const purpose='anchor_pair_resume_v11';
const key=hash([purpose,FROM,'10']);
const event='anchor_pair_resume';
const targets=Object.freeze(['manchester.unh.edu','trinity-hs.org']);
const approvedPlan='98e3ef9e44386c819c601f15fce1facda50becb1b958227d8bc5fd2b5764825f';
const scope=hash([targets,previous.key,approvedPlan,'resume-rolled-back-discovery',0]);
function approved(p,prior){
  return !!p && p.planHash===approvedPlan && p.release===FROM && prior?.to===FROM &&
    p.ramp===prior.ramp && p.actor==='33' && p.tenant==='10' && p.purpose==='anchor_ready_pair_v1' &&
    p.admissions?.length===2 && p.drafts?.length===2 && new Set(p.drafts).size===2;
}
function failedDiscovery(rows,operation){
  return rows.length===1 && rows[0].state==='failed' && rows[0].specialist==='scout' &&
    rows[0].logical_key==='anchor-crm-prep:'+operation+':0:APPROVE_DISCOVERY' &&
    rows[0].recovery_reason==='failed:transaction_rolled_back';
}
async function inspect(db,prior){
  const pair=require('./anchorReadyPair'),p=await pair.receipt(db);
  need(approved(p,prior),'pair_approval_changed');
  const tasks=await db.query("SELECT logical_key,state,specialist,recovery_reason FROM max_durable_execution_tasks WHERE tenant_id='10' AND mission_id=$1",[pair.childId]);
  need(failedDiscovery(tasks.rows,pair.key),'pair_retry_state_changed');
  need(!(await db.query("SELECT 1 FROM acquisition_missions WHERE tenant_id='10' AND id=$1",[pair.childId])).rowCount,'pair_child_exists');
  for(const a of p.admissions) await require('./anchorScopedResume').assertScopedFirstTouch(db,a,'__ready_pair__');
  return p;
}
async function receipt(db){
  return (await db.query("SELECT payload FROM acquisition_outbound_events WHERE tenant_id='10' AND id=$1 AND event_type=$2",[key,event])).rows[0]?.payload;
}
function project(old,revision){
  return {...old,previous:hash(old),purpose,from:FROM,to:revision,scope,targets,approvedPlan,
    maxSpendUsd:0,bouncerCredits:8,autoAdmit:false};
}
function linked(p,prior,revision){
  return p?.purpose===purpose && p.from===FROM && p.to===revision && revision!==FROM &&
    /^[0-9a-f]{40}$/.test(revision) && p.scope===scope && hash(p.targets||[])===hash(targets) &&
    p.maxSpendUsd===0 && p.bouncerCredits===8 && p.autoAdmit===false &&
    !!prior && p.tenant==='10' && p.actor==='33' && p.parent===hash(prior) && p.ramp===prior.ramp &&
    p.inventory===prior.inventory && p.rampEnd===prior.rampEnd && p.inventoryEnd===prior.inventoryEnd &&
    p.sender===prior.sender && p.count===30 && p.freeOnly===true && p.perProvider24h===30;
}
async function bound(db,row,revision,kind){
  const origin=await previous.bound(db,row,FROM,kind);
  const old=await previous.receipt(db),p=await receipt(db);
  need(linked(p,await parent.receipt(db),revision) && hash(p)===hash(project(old,revision)),'anchor_release_not_confirmed');
  return origin;
}
async function plan(db,actor){
  const I=require('./anchorInventoryWorker'),R=require('./anchorRampGrant');
  const {revision,now}=await I.context(db);
  need(!await receipt(db),'anchor_transfer_closed');
  await require('./scoutQueueAdmission').operator(db,actor.id,actor.role);
  const r=await R.latest(db),i=await I.last(db);
  R.validate(r,await previous.bound(db,r,FROM,'ramp'),now);
  I.validateEvent(i,await previous.bound(db,i,FROM,'inventory'),now);
  const old=await previous.receipt(db);
  need(old.historyHash===hash(await previous.originals(db)),'anchor_search_history_changed');
  need(process.env.ANCHOR_MONID_ENABLED==='true' && process.env.ANCHOR_RESEARCH_PROVIDERS_PAUSED==='true'
    && process.env.ANCHOR_MONID_API_KEY?.trim() && process.env.EXA_API_KEY?.trim()
    && process.env.PARALLEL_API_KEY?.trim(),'anchor_search_keys');
  need(process.env.BOUNCER_ENABLED==='true' && process.env.BOUNCER_API_KEY?.trim(),'bouncer_unavailable');

  await inspect(db,old);
  return project(old,revision);
}
async function approve(pool,actor,request) {
  need(actor?.id==='33' && actor.role==='manager' && actor.sessionId && request &&
    typeof request==='object' && !Array.isArray(request) && Object.keys(request).every(k=>k==='planHash'),'anchor_transfer_actor');
  const savedTransfer=await transaction(pool,async db=>{
    if(request.planHash) {
      for(const name of ['anchor_emmett_v3_30d','anchor_inventory_monid_v1'])
        await db.query('SELECT pg_advisory_xact_lock(hashtext($1))',[name]);
    } else await db.query('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY');
    const p=await plan(db,actor),id=hash(p);
    need(linked(p,await parent.receipt(db),p.to),'anchor_transfer_changed');
    if(!request.planHash)return {plan:p,planHash:id};
    need(request.planHash===id && await fresh.consume(db,{userId:actor.id,sessionId:actor.sessionId,
      purpose,planHash:id}),'anchor_transfer_confirmation');
    const saved=await db.query(`INSERT INTO acquisition_outbound_events(id,tenant_id,event_type,payload)
      VALUES($1,'10',$2,$3) ON CONFLICT DO NOTHING`,[key,event,p]);
    need(saved.rowCount===1,'anchor_transfer_conflict');
    return {id};
  });
  if(!request.planHash)return savedTransfer;
  // The release transaction must commit before the mission can acquire its own lease.
  try{
    const result=await require('./anchorScopedResumeCrmPreparation').prepareApprovedPair(pool,approvedPlan);
    return {...savedTransfer,ready:result.readyForReview===true&&result.candidateCount===2};
  }catch(e){
    const code=/^[a-z_]{3,90}$/.test(e.code)?e.code:'pair_resume_held';
    console.error('[anchor-pair-resume]',code);
    return {...savedTransfer,ready:false,code};
  }
}
module.exports={approved,failedDiscovery,FROM,approve,bound,receipt,linked,targets,key:previous.key,domains:previous.domains,originals:previous.originals};
