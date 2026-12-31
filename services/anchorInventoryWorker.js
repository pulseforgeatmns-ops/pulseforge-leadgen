'use strict';
const { hash }=require('../packages/acquisition-mission/DailyOutboundPolicy');
const { transaction }=require('./scoutBoundedAcquisitionBudget');
const { DIGEST, need }=require('./anchorV3');
const { inventory, summarize, nextLookup }=require('./anchorInventory');
const { GovernedOutboundStore }=require('./governedOutboundStore');
const { operator }=require('./scoutQueueAdmission');
const fresh=require('../utils/freshConfirmation');
const ID='anchor_inventory_monid_v1';
function bounds({startsAt,expiresAt,revision,actorId}) {
  const a=Date.parse(startsAt),b=Date.parse(expiresAt);
  need(typeof startsAt==='string' && typeof expiresAt==='string' && b>a && b-a<=30*86400000
    && new Date(a).toISOString()===startsAt && new Date(b).toISOString()===expiresAt
    && /^[0-9a-f]{40}$/.test(revision) && actorId==='33','anchor_inventory_bounds');
  return {purpose:ID,tenantId:'10',actorId,revision,startsAt,expiresAt,catalog:DIGEST,
    providers:['monid'],tools:['/free/people/search-by-description','/free/people/enrich'],
    perMinute:3,per24Hours:30,costUSD:0,bouncerCredits:0,crm:false,send:false};
}
async function context(db) {
  const env=process.env;
  need(env.RENDER_SERVICE_ID==='srv-dbtgtp3bc2fs73f5ukr0' &&
    /^[0-9a-f]{40}$/.test(env.RENDER_GIT_COMMIT),'anchor_inventory_release');
  const {rows:[state]}=await db.query(`SELECT clock_timestamp() AS instant,
    current_database()='pulseforge_production' AND current_user='pulseforge_runtime' AND session_user=current_user AS ok`);
  need(state?.ok,'anchor_inventory_runtime');
  return {revision:env.RENDER_GIT_COMMIT,now:+state.instant};
}
async function last(db) {
  const {rows}=await db.query(`SELECT id,event_type,payload FROM acquisition_outbound_events
    WHERE tenant_id='10' AND event_type IN ('anchor_inventory_approved','anchor_inventory_revoked')
    ORDER BY created_at DESC,id DESC LIMIT 1`);
  return rows[0]||null;
}
async function approval(pool,actor,request) {
  need(actor?.id==='33' && actor.role==='manager' && actor.sessionId,'anchor_inventory_actor');
  const {startsAt,expiresAt,revoke=false,planHash=null}=request || {};
  need(typeof revoke==='boolean' && Object.keys(request||{}).every(k=>['startsAt','expiresAt','revoke','planHash'].includes(k)),
    'anchor_inventory_request');
  return transaction(pool,async db=>{
    if(planHash) await db.query("SELECT pg_advisory_xact_lock(hashtext('anchor_inventory_monid_v1'))");
    else await db.query('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY');
    await operator(db,actor.id,actor.role);
    const {revision,now}=await context(db),previous=await last(db);
    const previousId=previous?.id||null;
    const type=revoke?'anchor_inventory_revoked':'anchor_inventory_approved';
    if(revoke) need(previous?.event_type==='anchor_inventory_approved','anchor_inventory_inactive');
    else need(previous?.event_type!=='anchor_inventory_approved' ||
      Date.parse(previous.payload.scope?.expiresAt)<=now,'anchor_inventory_already_active');
    const scope=revoke?{actorId:actor.id,revision,tenantId:'10',purpose:ID}:
      bounds({startsAt,expiresAt,actorId:actor.id,revision});
    if(!revoke)need(Date.parse(expiresAt)>now && Date.parse(startsAt)>=now-600000,'anchor_inventory_date');
    const plan={scope,previousId,type},id=hash(plan);
    if(!planHash)return {plan,planHash:id};
    need(planHash===id && await fresh.consume(db,{userId:actor.id,sessionId:actor.sessionId,
      purpose:ID,planHash:id}),'anchor_inventory_confirmation');
    const saved=await db.query(`INSERT INTO acquisition_outbound_events(id,tenant_id,event_type,payload)
      VALUES($1,'10',$2,$3) ON CONFLICT DO NOTHING`,[id,type,plan]);
    need(saved.rowCount===1,'anchor_inventory_conflict');
    return {id,type};
  });
}
function validateEvent(record,revision,now) {
  const p=record?.payload,s=p?.scope;
  need(record?.event_type==='anchor_inventory_approved' && p?.type===record.event_type &&
    record.id===hash(p) && s?.revision===revision && s.actorId==='33' && hash(s)===hash(bounds(s))
    && Date.parse(s.startsAt)<=now && Date.parse(s.expiresAt)>now,'anchor_inventory_inactive');
  return {id:record.id,expiresAt:s.expiresAt};
}
async function current(db,expected) {
  const {revision,now}=await context(db);
  const row=await last(db);
  const grant=validateEvent(row,await require('./anchorReleaseTransfer').bound(db,row,revision,'inventory'),now);
  need(!expected || grant.id===expected,'anchor_inventory_changed');
  await operator(db,'33','manager');
  need(process.env.ANCHOR_MONID_ENABLED==='true' && process.env.ANCHOR_RESEARCH_PROVIDERS_PAUSED==='true',
    'anchor_inventory_provider_controls');
  return grant;
}
async function run(pool) {
  const lock=await pool.connect();
  let locked=false;
  try {
    locked=(await lock.query("SELECT pg_try_advisory_lock(hashtext('anchor_inventory_worker_v1')) AS ok")).rows[0].ok;
    if(!locked)return {held:'busy'};
    const grant=await current(lock);
    // Claim once per five-minute bucket across replicas, even after restart.
    const slot=await lock.query(`INSERT INTO acquisition_outbound_events(id,tenant_id,event_type,payload)
      SELECT $1||floor(extract(epoch FROM statement_timestamp())/300)::text,'10','anchor_inventory_cycle',$2::jsonb
      ON CONFLICT DO NOTHING RETURNING id`,['anchor_inventory_cycle:'+grant.id+':',JSON.stringify({grant:grant.id})]);
    if(slot.rowCount!==1)return {held:'already_checked'};
    const plan=await inventory(lock);
    const summary=summarize(plan);
    const authority=await nextLookup(lock,grant,plan);
    const store=new GovernedOutboundStore(lock,'10');
    await store.event('anchor_inventory_projection',[grant.id,hash(plan)],{grant:grant.id,summary});
    if(!authority)return {summary,requests:0};
    const quota=await lock.query(`SELECT payload->>'tool' AS tool FROM agent_log WHERE client_id=10
      AND agent_name='scout_monid' AND action='reserve_free_run' AND ran_at>=now()-interval '24 hours'
      GROUP BY 1 HAVING count(*)>=30 OR count(*) FILTER (WHERE ran_at>=now()-interval '1 minute')>=3`);
    if(quota.rowCount)return {summary,held:'quota'};
    await current(lock,grant.id);
    const result=await require('../scoutUnenrichedEnrichmentAgent').runGovernedCandidate({db:pool,authority});
    return {summary,requests:result.requests,pending:result.findings.filter(x=>x.contactRoute).length};
  } finally {
    if(locked) await lock.query("SELECT pg_advisory_unlock(hashtext('anchor_inventory_worker_v1'))").catch(()=>{});
    lock.release(true);
  }
}
// Separate from Scout's discovery window and Emmett's dispatcher. No active
// timer unless the API explicitly opts in. Installation is not a grant.
let timer=null;
function schedule(pool,logger=console) {
  if(process.env.ANCHOR_INVENTORY_WORKER_ENABLED!=='true' || timer) return;
  let busy=false;
  const tick=async()=>{
    if(busy || process.env.ANCHOR_INVENTORY_WORKER_ENABLED!=='true')return;
    busy=true;
    try {
      const continuous=require('./anchorContinuousGrant');
      if((await continuous.receipt(pool))?.to===process.env.RENDER_GIT_COMMIT){
        await require('./anchorContinuousWorker').run(pool);busy=false;return;
      }
      await run(pool);await require('./anchorThirtyReview').run(pool);await require('./anchorSearchWorker').run(pool);}
    catch(err) {
      if(err.code!=='anchor_inventory_inactive')logger.error('[anchor-inventory]',String(err.code||'worker_held').slice(0,80));
    }
    try {await require('./anchorMonidCandidate').runFit(pool);}
    catch(err){logger.error('[anchor-contact]',String(err.code||'contact_held').slice(0,80));}
    finally {busy=false;}
  };
  timer=setInterval(tick,60000);
  timer.unref();
}
module.exports={last,approval,run,validateEvent,bounds,current,schedule};
module.exports.context=context;
