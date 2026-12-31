'use strict';
// New authority ID, unchanged benchmark and inventory accounting IDs.
const {hash}=require('../packages/acquisition-mission/DailyOutboundPolicy');
const {need}=require('./anchorV3');
const {transaction}=require('./scoutBoundedAcquisitionBudget');
const fresh=require('../utils/freshConfirmation');
const parent=require('./anchorReleaseTransfer');
const previous=require('./anchorContactTransfer');
const FROM='4451f60af038792dc46ac9b301eaf71b3fd25321';
const purpose='anchor_contact_resume_v7';
const key=hash([purpose,FROM,'10']);
const event='anchor_contact_resume';
const targets=previous.targets;
const retry=targets.slice(0,3);
async function confirmHistory(db,old){
  const {rows}=await db.query(`SELECT id,event_type,payload FROM acquisition_outbound_events
    WHERE tenant_id='10' AND event_type IN ('anchor_contact_claim','anchor_contact_search',
      'anchor_contact_enrich','anchor_contact_result','anchor_contact_bouncer','anchor_contact_bouncer_request')`);
  need(rows.length===9 && retry.every(domain=>['claim','search','result'].every(step=>{
    const row=rows.find(x=>x.id===hash(['anchor_contact_v6','10',domain,step]));
    const i=previous.domains.indexOf(domain);
    return row?.event_type==='anchor_contact_'+step && row.payload.domain===domain &&
      row.payload.approval===hash(old) && row.payload.index===i &&
      row.payload.source===hash([hash([previous.key,'benchmark',i]),'anchor_search_result']) &&
      (step!=='result'||row.payload.status==='monid_http_error');
  })),'anchor_contact_history_changed');
}
const scope=hash([targets,retry,previous.key,'monid-resume',1,1,8,'independent_verification_required']);
async function receipt(db){
  return (await db.query("SELECT payload FROM acquisition_outbound_events WHERE tenant_id='10' AND id=$1 AND event_type=$2",[key,event])).rows[0]?.payload;
}
function project(old,revision){
  return {...old,previous:hash(old),purpose,from:FROM,to:revision,scope,targets,retry,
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
  await confirmHistory(db,old);
  return project(old,revision);
}
async function approve(pool,actor,request) {
  need(actor?.id==='33' && actor.role==='manager' && actor.sessionId && request &&
    typeof request==='object' && !Array.isArray(request) && Object.keys(request).every(k=>k==='planHash'),'anchor_transfer_actor');
  return transaction(pool,async db=>{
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
}
module.exports={approve,bound,receipt,linked,targets,key:previous.key,domains:previous.domains,originals:previous.originals};
