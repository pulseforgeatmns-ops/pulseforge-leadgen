'use strict';
// One release transition. Never rewrite the original authority or its accounting key.
const {hash}=require('../packages/acquisition-mission/DailyOutboundPolicy');
const {need}=require('./anchorV3');
const {transaction}=require('./scoutBoundedAcquisitionBudget');
const fresh=require('../utils/freshConfirmation');
const parent=require('./anchorReleaseTransfer');
const previous=require('./anchorSearchResumeTransfer');
const resume=require('./anchorParallelResume');
const FROM='3e6efd003f49b5bddc4f32ca03d0eed95a0c6101';
const purpose='anchor_retrieval_transfer_v4';
const key=hash([purpose,FROM,'10']);
const event='anchor_retrieval_transfer';
const {domains}=parent;
async function receipt(db) {
  return (await db.query("SELECT payload FROM acquisition_outbound_events WHERE tenant_id='10' AND id=$1 AND event_type=$2",[key,event])).rows[0]?.payload;
}
function linked(p,prior,revision){
  return !!prior && prior.to==='f6fd36d5104ca1425840dd3e21dc91490de8302d' && p?.purpose===purpose && p.from===FROM && p.to===revision && revision!==FROM &&
    p.tenant==='10' && p.actor==='33' && p.parent===hash(prior) && p.resumes===previous.key && p.resolvedTransfer===resume.oldTransfer && /^[a-f0-9]{64}$/.test(p.historyHash) &&
    p.inventory===prior.inventory && p.ramp===prior.ramp && p.freeOnly===true && p.perProvider24h===30 && p.count===domains.length &&
    p.rampEnd===prior.rampEnd && p.inventoryEnd===prior.inventoryEnd && p.sender===prior.sender;
}
async function bound(db,row,revision,kind){
  const prior=await parent.receipt(db);
  const old=await previous.receipt(db),p=await receipt(db);
  await previous.bound(db,row,FROM,kind);
  need(linked(p,prior,revision) && p.previous===hash(old),
    'anchor_release_not_confirmed');
  return prior.from;
}
async function originals(db){
  const {rows}=await db.query("SELECT id,payload FROM acquisition_outbound_events WHERE tenant_id='10' AND event_type='anchor_search_result' AND payload->>'transfer'=$1 AND payload->>'index' IS NOT NULL",[previous.key]);
  rows.sort((a,b)=>a.payload.index-b.payload.index);
  need(rows.length===domains.length && rows.every(({id,payload:p},i)=>
    id===hash([hash([previous.key,'benchmark',i]),'anchor_search_result']) &&
    p.index===i && p.domain===domains[i] && p.transfer===previous.key &&
    ['prior_review_hold','research_exhausted','premises_unverified','source_unavailable'].includes(p.reason)),
    'anchor_search_history_changed');
  return rows.map(x=>x.payload);
}
async function plan(db,actor){
  const I=require('./anchorInventoryWorker'),R=require('./anchorRampGrant');
  const {revision,now}=await I.context(db);
  const prior=await parent.receipt(db);
  need(prior && revision!==FROM && !await receipt(db),'anchor_transfer_closed');
  await require('./scoutQueueAdmission').operator(db,actor.id,actor.role);
  const r=await R.latest(db),i=await I.last(db);
  await previous.bound(db,r,FROM,'ramp');
  await previous.bound(db,i,FROM,'inventory');
  const old=await previous.receipt(db);
  const history=await originals(db);
  need(old.resumes===resume.oldTransfer,'anchor_search_history_changed');
  const s=R.validate(r,prior.from,now),g=I.validateEvent(i,prior.from,now);
  need(process.env.EXA_API_KEY?.trim() && process.env.PARALLEL_API_KEY?.trim(),'anchor_search_keys');
  return {purpose,from:FROM,to:revision,actor:actor.id,tenant:'10',ramp:r.id,inventory:i.id,
    rampEnd:s.expiresAt,inventoryEnd:g.expiresAt,sender:s.sender,parent:hash(prior),
    previous:hash(old),resolvedTransfer:old.resumes,historyHash:hash(history),resumes:previous.key,count:domains.length,freeOnly:true,perProvider24h:30};
}
async function approve(pool,actor,request) {
  need(actor?.id==='33' && actor.role==='manager' && actor.sessionId && request &&
    !Array.isArray(request) && Object.keys(request).every(k=>k==='planHash'),'anchor_transfer_actor');
  return transaction(pool,async db=>{
    if(request.planHash) {
      for(const name of ['anchor_emmett_v3_30d','anchor_inventory_monid_v1'])
        await db.query('SELECT pg_advisory_xact_lock(hashtext($1))',[name]);
    } else await db.query('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY');
    const p=await plan(db,actor),id=hash(p);
    if(!request.planHash)return {plan:p,planHash:id};
    need(request.planHash===id && await fresh.consume(db,{userId:actor.id,sessionId:actor.sessionId,
      purpose,planHash:id}),'anchor_transfer_confirmation');
    const saved=await db.query(`INSERT INTO acquisition_outbound_events(id,tenant_id,event_type,payload)
      VALUES($1,'10',$2,$3) ON CONFLICT DO NOTHING`,[key,event,p]);
    need(saved.rowCount===1,'anchor_transfer_conflict');
    return {id};
  });
}
module.exports={originals,approve,bound,domains,receipt,linked,key};
