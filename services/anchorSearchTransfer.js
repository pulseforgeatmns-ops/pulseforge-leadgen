'use strict';
// One release transition. Never rewrite the original authority or its accounting key.
const {hash}=require('../packages/acquisition-mission/DailyOutboundPolicy');
const {need}=require('./anchorV3');
const {transaction}=require('./scoutBoundedAcquisitionBudget');
const fresh=require('../utils/freshConfirmation');
const parent=require('./anchorReleaseTransfer');
const FROM='f6fd36d5104ca1425840dd3e21dc91490de8302d';
const purpose='anchor_search_transfer_v2';
const key=hash([purpose,FROM,'10']);
const event='anchor_search_transfer';
const {domains}=parent;
async function receipt(db) {
  return (await db.query("SELECT payload FROM acquisition_outbound_events WHERE tenant_id='10' AND id=$1 AND event_type=$2",[key,event])).rows[0]?.payload;
}
function linked(p,prior,revision){
  return !!prior && prior.to===FROM && p?.purpose===purpose && p.from===FROM && p.to===revision && revision!==FROM &&
    p.tenant==='10' && p.actor==='33' && p.parent===hash(prior) &&
    p.inventory===prior.inventory && p.ramp===prior.ramp && p.freeOnly===true && p.perProvider24h===30 && p.count===domains.length &&
    p.rampEnd===prior.rampEnd && p.inventoryEnd===prior.inventoryEnd && p.sender===prior.sender;
}
async function bound(db,row,revision,kind){
  const prior=await parent.receipt(db);
  need(prior && parent.matches(prior,FROM,row,kind) && linked(await receipt(db),prior,revision),
    'anchor_release_not_confirmed');
  return prior.from;
}
async function plan(db,actor){
  const I=require('./anchorInventoryWorker'),R=require('./anchorRampGrant');
  const {revision,now}=await I.context(db);
  const prior=await parent.receipt(db);
  need(prior && revision!==FROM && !await receipt(db),'anchor_transfer_closed');
  await require('./scoutQueueAdmission').operator(db,actor.id,actor.role);
  const r=await R.latest(db),i=await I.last(db);
  need(parent.matches(prior,FROM,r,'ramp') && parent.matches(prior,FROM,i,'inventory'),'anchor_transfer_parent');
  const s=R.validate(r,prior.from,now),g=I.validateEvent(i,prior.from,now);
  need(process.env.EXA_API_KEY?.trim() && process.env.PARALLEL_API_KEY?.trim(),'anchor_search_keys');
  return {purpose,from:FROM,to:revision,actor:actor.id,tenant:'10',ramp:r.id,inventory:i.id,
    rampEnd:s.expiresAt,inventoryEnd:g.expiresAt,sender:s.sender,parent:hash(prior),
    count:domains.length,freeOnly:true,perProvider24h:30};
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
module.exports={approve,bound,domains,receipt,linked,key};
