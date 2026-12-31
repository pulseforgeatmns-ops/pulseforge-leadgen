'use strict';
// New authority ID, unchanged benchmark and inventory accounting IDs.
const {hash}=require('../packages/acquisition-mission/DailyOutboundPolicy');
const {need}=require('./anchorV3');
const {transaction}=require('./scoutBoundedAcquisitionBudget');
const fresh=require('../utils/freshConfirmation');
const parent=require('./anchorReleaseTransfer');
const previous=require('./anchorContactResume');
const FROM='8dec003bb07958733ba8b7d36279091c8e82375c';
const purpose='anchor_role_replay_v8';
const key=hash([purpose,FROM,'10']);
const event='anchor_role_replay';
const runs=Object.freeze({'manchester.unh.edu':'01MB6D67KTJ3JCYNQ34868ZAB3','trinity-hs.org':'01MB6D0XG7ZQ780N3JSQC8SWSY'});
const targets=Object.freeze(Object.keys(runs));
const scope=hash([runs,previous.key,'saved-only',0,1,8]);
async function confirmHistory(db,old){
  const {rows}=await db.query(`SELECT id,event_type,payload FROM acquisition_outbound_events
    WHERE tenant_id='10' AND payload->>'domain'=ANY($1::text[]) AND event_type IN
    ('anchor_contact_search_run','anchor_contact_result','anchor_contact_enrich','anchor_contact_bouncer','anchor_contact_bouncer_request')`,[targets]);
  for(const d of targets){
    const trinity=d==='trinity-hs.org';
    const records=rows.filter(x=>x.payload.domain===d);
    const expected=trinity?['search_run','result','enrich']:['search_run','result'];
    const i=previous.domains.indexOf(d);
    const source=hash([hash([previous.key,'benchmark',i]),'anchor_search_result']);
    need(records.length===expected.length && expected.every(step=>{
      const key=hash([step==='result'?'anchor_contact_v7':'anchor_contact_v6','10',d,step]);
      const p=records.find(x=>x.event_type==='anchor_contact_'+step&&x.id===key)?.payload;
      return p && p.approval===hash(old) && p.index===i && p.source===source &&
        (step!=='search_run'||p.runId===runs[d]) &&
        (step!=='result'||(trinity?p.status==='monid_http_error'&&p.diagnostic?.http===404:p.status==='no_unique_local_buyer'));
    }),'anchor_contact_history_changed');
  }
}
async function receipt(db){
  return (await db.query("SELECT payload FROM acquisition_outbound_events WHERE tenant_id='10' AND id=$1 AND event_type=$2",[key,event])).rows[0]?.payload;
}
function project(old,revision){
  const {retry,...prior}=old;
  return {...prior,previous:hash(old),purpose,from:FROM,to:revision,scope,targets,runs,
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
module.exports={runs,approve,bound,receipt,linked,targets,key:previous.key,domains:previous.domains,originals:previous.originals};
