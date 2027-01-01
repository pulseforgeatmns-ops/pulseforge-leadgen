'use strict';
const {hash}=require('../packages/acquisition-mission/DailyOutboundPolicy');
const {need}=require('./anchorV3');
const {transaction}=require('./scoutBoundedAcquisitionBudget');
const fresh=require('../utils/freshConfirmation');
const policy=require('./anchorContinuousPolicy');
const FROM='16ef47edfd5d71cf3c70f7ab89fc45b7f46de9dc';
const PURPOSE='anchor_continuous_v1';
const RECOVERY_FROM='94f9c624f1a39ac276a87e3f9a72738a674e98e2';
const CONTACT_RECOVERY_FROM='a0b04cf25411fb16fb15f65ea895059fa2a0e708';
const RESUME_RECOVERY_FROM='8df9924b34a0733769fc4202b0312d22a9794f3d';
const resumeRecoveryKey=hash([PURPOSE,RESUME_RECOVERY_FROM,'10','release']);
const releaseKey=hash([PURPOSE,FROM,'10','release']);
const recoveryKey=hash([PURPOSE,RECOVERY_FROM,'10','release']);
const contactRecoveryKey=hash([PURPOSE,CONTACT_RECOVERY_FROM,'10','release']);
const event='anchor_continuous_release';
const grantEvent='anchor_continuous_grant';
const revokeEvent='anchor_continuous_revoked';
const parent=()=>require('./anchorPairResume');
const I=()=>require('./anchorInventoryWorker');
const R=()=>require('./anchorRampGrant');
const typed=async(db,id,type)=>(await db.query("SELECT id,event_type,payload,created_at FROM acquisition_outbound_events WHERE tenant_id='10' AND id=$1 AND event_type=$2",[id,type])).rows[0];
const originalReceipt=async db=>(await typed(db,releaseKey,event))?.payload;
// Preserve the original transfer byte-for-byte. A new revision is not authorized until
// a fresh manager confirmation binds the recovery release to that exact revision.
async function receipt(db,revision=process.env.RENDER_GIT_COMMIT){
  const original=await originalReceipt(db);
  if(original?.to!==RECOVERY_FROM||!revision||revision===RECOVERY_FROM)return original;
  const recovery=(await typed(db,recoveryKey,event))?.payload;
  if(recovery?.to!==CONTACT_RECOVERY_FROM||revision===CONTACT_RECOVERY_FROM)return recovery;
  const contactRecovery=(await typed(db,contactRecoveryKey,event))?.payload;
  return contactRecovery?.to===RESUME_RECOVERY_FROM&&revision!==RESUME_RECOVERY_FROM
    ? (await typed(db,resumeRecoveryKey,event))?.payload : contactRecovery;
}
async function latest(db){
  return (await db.query("SELECT id,event_type,payload,created_at FROM acquisition_outbound_events WHERE tenant_id='10' AND event_type=ANY($1::text[]) ORDER BY created_at DESC,id DESC LIMIT 1",[[grantEvent,revokeEvent]])).rows[0];
}
async function parentBinding(db,revision){
  const old=await parent().receipt(db),r=await R().latest(db),i=await I().last(db);
  need(old?.to===FROM && old.ramp===r?.id && old.inventory===i?.id,'continuous_parent');
  const {now}=await I().context(db);
  const ramp=R().validate(r,await parent().bound(db,r,FROM,'ramp'),now);
  const inventory=I().validateEvent(i,await parent().bound(db,i,FROM,'inventory'),now);
  need(revision!==FROM&&/^[a-f0-9]{40}$/.test(revision),'continuous_revision');
  const base={ramp:r.id,inventory:i.id,rampEnd:ramp.expiresAt,inventoryEnd:inventory.expiresAt,
    sender:ramp.sender,parentHash:hash(old),from:FROM,to:revision,tenant:'10',actor:'33',purpose:PURPOSE};
  const prior=await originalReceipt(db);
  if(prior?.to===RECOVERY_FROM&&revision!==RECOVERY_FROM){
    need(hash(prior)===hash({...base,to:RECOVERY_FROM}),'continuous_recovery_parent');
    const next={...base,from:RECOVERY_FROM,parentHash:hash(prior)};
    const recovery=(await typed(db,recoveryKey,event))?.payload;
    if(recovery?.to===CONTACT_RECOVERY_FROM&&revision!==CONTACT_RECOVERY_FROM){
      need(hash(recovery)===hash({...next,to:CONTACT_RECOVERY_FROM}),'continuous_contact_recovery_parent');
      const contactNext={...next,from:CONTACT_RECOVERY_FROM,parentHash:hash(recovery)};
      const contactRecovery=(await typed(db,contactRecoveryKey,event))?.payload;
      if(contactRecovery?.to===RESUME_RECOVERY_FROM&&revision!==RESUME_RECOVERY_FROM){
        need(hash(contactRecovery)===hash({...contactNext,to:RESUME_RECOVERY_FROM}),'continuous_resume_recovery_parent');
        return {...contactNext,from:RESUME_RECOVERY_FROM,parentHash:hash(contactRecovery)};
      }
      return contactNext;
    }
    return next;
  }
  return base;
}
async function bound(db,row,revision,kind){
  const release=await receipt(db,revision),expected=await parentBinding(db,revision);
  need(release&&hash(release)===hash(expected)&&release[kind]===row.id,'anchor_release_not_confirmed');
  return parent().bound(db,row,FROM,kind);
}
function accounts(value,now){
  need(value&&typeof value==='object'&&!Array.isArray(value)&&Object.keys(value).every(k=>['exa','parallel','bouncer'].includes(k)),'continuous_accounts');
  const result={};
  for(const key of ['exa','parallel','bouncer']){
    const n=value[key]??0;
    need(Number.isSafeInteger(n)&&n>=0&&n<=policy.providerCaps[key],'continuous_credits');
    // Nonzero fields explicitly attest a confirmed free account balance with
    // paid overage and autoreload disabled. This is a finite balance, not daily credit.
    result[key]={credits:n,freeOnly:true,noPaidOverage:true,noAutoReload:true};
  }
  return result;
}
async function approve(pool,actor,request){
  need(actor?.id==='33'&&actor.role==='manager'&&actor.sessionId&&request&&
    Object.keys(request).every(k=>['planHash','accounts','freeOnlyConfirmed','revoke'].includes(k)),'continuous_actor');
  const confirmed=Object.hasOwn(request,'planHash'),revoke=request.revoke===true;
  need(request.revoke===undefined||typeof request.revoke==='boolean','continuous_request');
  need(revoke||!Object.values(request.accounts||{}).some(Boolean)||request.freeOnlyConfirmed===true,'continuous_free_confirmation');
  return transaction(pool,async db=>{
    if(confirmed){
      for(const k of ['anchor_emmett_v3_30d','anchor_inventory_monid_v1',PURPOSE])
        await db.query('SELECT pg_advisory_xact_lock(hashtext($1))',[k]);
    }else await db.query('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY');
    await require('./scoutQueueAdmission').operator(db,actor.id,actor.role);
    const {revision,now}=await I().context(db);
    const release=await parentBinding(db,revision),prior=await latest(db);
    const saved=await receipt(db,revision);
    need(!saved||hash(saved)===hash(release),'continuous_release_changed');
    need(!revoke||prior?.event_type===grantEvent,'continuous_inactive');
    const scope={...release,catalog:require('./anchorV3').DIGEST,autoAdmit:!revoke,
      research:!revoke,maxSpendUsd:0,providerAccounts:accounts(revoke?{}:request.accounts||{},now),
      previous:prior?.id||null,type:revoke?revokeEvent:grantEvent};
    const id=hash(scope);
    if(!confirmed)return {plan:scope,planHash:id};
    need(request.planHash===id&&await fresh.consume(db,{userId:actor.id,sessionId:actor.sessionId,purpose:PURPOSE,planHash:id}),'continuous_confirmation');
    if(!saved)need((await db.query("INSERT INTO acquisition_outbound_events(id,tenant_id,event_type,payload) VALUES($1,'10',$2,$3) ON CONFLICT DO NOTHING",[release.from===RESUME_RECOVERY_FROM?resumeRecoveryKey:release.from===CONTACT_RECOVERY_FROM?contactRecoveryKey:release.from===RECOVERY_FROM?recoveryKey:releaseKey,event,release])).rowCount===1,'continuous_release_conflict');
    need((await db.query("INSERT INTO acquisition_outbound_events(id,tenant_id,event_type,payload) VALUES($1,'10',$2,$3) ON CONFLICT DO NOTHING",[id,scope.type,scope])).rowCount===1,'continuous_grant_conflict');
    return {id,active:!revoke};
  });
}
async function current(db){
  const {revision,now}=await I().context(db),row=await latest(db),scope=row?.payload;
  const expected=await parentBinding(db,revision),saved=await receipt(db,revision);
  need(row?.event_type===grantEvent&&row.id===hash(scope)&&scope.type===grantEvent&&scope.autoAdmit===true&&
    scope.research===true&&scope.maxSpendUsd===0&&scope.catalog===require('./anchorV3').DIGEST&&saved&&
    hash(saved)===hash(expected)&&Object.keys(expected).every(k=>scope[k]===expected[k])&&
    process.env.ANCHOR_RESEARCH_PROVIDERS_PAUSED==='true','continuous_inactive');
  await require('./scoutQueueAdmission').operator(db,'33','manager');
  const expiresAt=new Date(Math.min(Date.parse(scope.rampEnd),Date.parse(scope.inventoryEnd))).toISOString();
  need(Date.parse(expiresAt)>now,'continuous_expired');
  return {id:row.id,scope,now,expiresAt,createdAt:new Date(row.created_at).toISOString()};
}
async function summary(db){
  const row=await latest(db),p=row?.payload;
  if(!p||row.id!==hash(p)||!p.providerAccounts)return null;
  const previous=Object.fromEntries(['exa','parallel','bouncer'].map(k=>[k,p.providerAccounts[k]?.credits??0]));
  return {previous,confirmedAt:new Date(row.created_at).toISOString(),revision:p.to,active:row.event_type===grantEvent};
}
async function counts(db,grant,provider){
  const {rows:[u]}=await db.query(`SELECT
    count(*) FILTER (WHERE created_at>=now()-interval '24 hours')::int AS daily,
    count(*) FILTER (WHERE created_at>=now()-interval '1 minute')::int AS minute,
    count(*) FILTER (WHERE payload->>'grant'=$2)::int AS total
    FROM acquisition_outbound_events WHERE tenant_id='10' AND event_type='anchor_continuous_provider_reserved'
    AND payload->>'provider'=$1`,[provider,grant.id]);
  // The earlier release's claims represent at most one request per provider,
  // conservatively count all of them in the rolling window.
  if(provider==='exa'||provider==='parallel'||provider==='bouncer'){
    const {rows:[legacy]}=await db.query(`SELECT count(*)::int AS n FROM acquisition_outbound_events WHERE tenant_id='10'
      AND created_at>=now()-interval '24 hours' AND event_type=$1`,[provider==='bouncer'?'anchor_contact_bouncer':'anchor_search_claim']);
    u.daily+=legacy.n;
  }
  const stopped=await db.query("SELECT 1 FROM acquisition_outbound_events WHERE tenant_id='10' AND event_type='anchor_continuous_provider_hold' AND payload->>'grant'=$1 AND payload->>'provider'=$2 LIMIT 1",[grant.id,provider]);
  if(stopped.rowCount)return {usage:u,remaining:0};
  const account=grant.scope.providerAccounts[provider];
  const confirmedAt=grant.createdAt;
  const until=new Date(Math.min(Date.parse(grant.expiresAt),Date.parse(confirmedAt)+86400000)).toISOString();
  return {usage:u,remaining:policy.allowance({provider,usage:u,now:grant.now,account:account&&{...account,confirmedAt,until}})};
}
async function reserve(pool,expected,provider,task){
  need(Object.hasOwn(policy.providerCaps,provider)&&/^[a-f0-9]{64}$/.test(task),'continuous_reservation');
  return transaction(pool,async db=>{
    await db.query('SELECT pg_advisory_xact_lock(hashtext($1))',[PURPOSE+':'+provider]);
    const g=await current(db);
    need(g.id===expected,'continuous_grant_changed');
    const usage=await counts(db,g,provider);
    need(usage.remaining>0,'continuous_free_capacity_exhausted');
    const id=hash([PURPOSE,provider,task]);
    need((await db.query("INSERT INTO acquisition_outbound_events(id,tenant_id,event_type,payload) VALUES($1,'10','anchor_continuous_provider_reserved',$2) ON CONFLICT DO NOTHING",[id,{provider,grant:g.id,task,maxSpendUsd:0}])).rowCount===1,'continuous_provider_already_reserved');
    return id;
  });
}
async function hold(db,grant,provider,reason){
  await db.query("INSERT INTO acquisition_outbound_events(id,tenant_id,event_type,payload) VALUES($1,'10','anchor_continuous_provider_hold',$2) ON CONFLICT DO NOTHING",
    [hash([PURPOSE,grant,provider,'hold']),{grant,provider,reason}]);
}
module.exports={FROM,RECOVERY_FROM,CONTACT_RECOVERY_FROM,RESUME_RECOVERY_FROM,PURPOSE,receipt,bound,approve,current,summary,counts,reserve,accounts,hold};
