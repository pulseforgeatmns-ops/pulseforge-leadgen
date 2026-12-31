'use strict';
const {forecast}=require('./anchorContinuousPolicy');
const {hash,missionScope,clock}=require('../packages/acquisition-mission/DailyOutboundPolicy');
const {DIGEST,catalog,schedule}=require('./anchorV3');
const {GovernedOutboundStore}=require('./governedOutboundStore');
const R=require('./anchorRampGrant');
const G=require('./anchorContinuousGrant');
const eventList=['anchor_continuous_discovered','anchor_continuous_research_result','anchor_continuous_contact_result',
  'anchor_continuous_verification_result','anchor_continuous_prepared','anchor_continuous_hold'];
async function readEvents(db){
  return (await db.query(`SELECT id,event_type,payload,created_at FROM acquisition_outbound_events
    WHERE tenant_id='10' AND event_type=ANY($1::text[]) ORDER BY created_at,id`,[eventList])).rows;
}
async function getRamp(db){
  const {revision,now}=await require('./anchorInventoryWorker').context(db);
  const row=await R.latest(db);
  const scope=R.validate(row,await require('./anchorReleaseTransfer').bound(db,row,revision,'ramp'),now);
  const usage=await require('./anchorRamp').usage(db,scope,new Date(now),50);
  return {id:row.id,scope,usage,now:new Date(now)};
}
async function ready(db,g){
  const rows=(await db.query(`SELECT m.id,m.payload FROM acquisition_missions m WHERE m.tenant_id='10'
    AND m.payload->'structuredMission'->>'anchorV3'=$1
    AND (m.stage='ready' OR m.stage='execute') AND m.payload->'crmPreparation'->>'preparationOnly'='true'
    AND m.payload->'crmPreparation'->>'providerCalls'='0' ORDER BY m.updated_at,m.id`,[DIGEST])).rows;
  const items=(await db.query(`SELECT i.email,i.company_id,i.status,i.attempted_at,e.mission_id,e.local_day
    FROM acquisition_outbound_items i JOIN acquisition_outbound_envelopes e ON i.envelope_id=e.id
    WHERE i.tenant_id='10' AND e.tenant_id='10' AND e.status<>'cancelled'`)).rows;
  const store=new GovernedOutboundStore(db,'10'),out=[];
  for(const {id,payload:m} of rows){
    if(m.planCancelled||/cancel/i.test(m.status))continue;
    if(String(m.orchestrationMissionId||'').startsWith('mission_continuous_')){
      try{await require('./anchorContinuousPreparation').authorization(db,m.crmPreparation.operationId,m);}catch(e){if(!e.code)throw e;continue;}
    }
    for(const r of m.structuredMission.anchorV3Reviews||[]){
      const relevant=items.filter(i=>i.email===r.email||i.company_id===r.companyId);
      if(relevant.some(i=>i.attempted_at||!['pending','expired'].includes(i.status)||i.mission_id!==id))continue;
      // A prepared mission remains countable only when the exact reviewed
      // candidate is still valid, unsuppressed and available.
      if(m.stage!=='ready'&&!relevant.some(i=>['pending','expired'].includes(i.status)))continue;
      try {
        await require('./anchorV3').resolve(db,m,r.candidateId,g.now);
        const hold=await store.suppression(r,id);
        if(hold)continue;
        out.push({recipient:r.email,company:r.companyId,validUntil:r.validUntil,missionId:id});
      }catch(e){if(!e.code)throw e;}
    }
  }
  return out;
}
async function followups(db,g,windows){
  const rows=(await db.query(`SELECT i.*,e.mission_id,e.program_id,e.approval_id,receipt.created_at sent_at,p.policy,p.scope_hash
    FROM acquisition_outbound_items i JOIN acquisition_outbound_envelopes e ON e.id=i.envelope_id
    JOIN acquisition_outbound_programs p ON p.id=e.program_id
    JOIN acquisition_outbound_events receipt ON receipt.item_id=i.id AND receipt.tenant_id='10'
      AND receipt.event_type='send_sent' AND receipt.payload->>'providerMessageId'=i.provider_message_id
    WHERE i.tenant_id='10' AND e.tenant_id='10' AND p.tenant_id='10'
      AND i.status='sent' AND i.provider_message_id IS NOT NULL
      AND (p.id=$1 OR p.policy->>'anchorRampGrant'=$2)`,[g.scope.prior,g.id])).rows;
  const book=catalog(),store=new GovernedOutboundStore(db,'10'),out=[];
  for(const i of rows){
    try {
      const m=(await db.query("SELECT payload FROM acquisition_missions WHERE id=$1 AND tenant_id='10'",[i.mission_id])).rows[0]?.payload;
      if(!m||m.planCancelled||m.pendingOperatorDecision||hash(missionScope(m))!==i.scope_hash)continue;
      const review=require('./anchorV3').reviewFor(m,i.candidate_id,i.prospect_id,i.company_id);
      if(!review||await store.suppression(i.snapshot,i.mission_id,i.id))continue;
      const previous=(await db.query("SELECT * FROM public.anchor_v3_followups WHERE first_item_id=$1 ORDER BY step",[i.id])).rows;
      if(previous.some(f=>f.approval_ref!==g.id||f.status!=='sent'))continue;
      await require('./anchorV3').recheck(db,m,i.snapshot,i.policy,g.now);
      for(const w of windows){
        // Determine eligibility at the forecast day's local noon.
        const projected=new Date(w.startsAt);
        const step=require('./anchorRampDispatch').thread(i,review,previous,book,projected);
        if(step.status==='followup_held'){
          out.push({id:i.id+':'+step.step,day:w.day,validUntil:review.validUntil,eligible:true});break;
        }
      }
    }catch(e){if(!e.code)throw e;}
  }
  return out;
}
function stageCounts(events){
  const candidates=new Map(),holds={};
  for(const e of events){
    const p=e.payload;if(!p?.candidate)continue;
    const c=candidates.get(p.candidate)||{};
    c[e.event_type]=p;candidates.set(p.candidate,c);
  }
  let discovered=0,researched=0,qualified=0,identified=0,verificationReady=0,verified=0,prepared=0;
  for(const c of candidates.values()){
    if(c.anchor_continuous_discovered)discovered++;
    const r=c.anchor_continuous_research_result,k=c.anchor_continuous_contact_result,v=c.anchor_continuous_verification_result;
    if(r){researched++;if(r.business==='qualified')qualified++;}
    if(k?.person)identified++;
    if(k?.email&&!v)verificationReady++;
    if(v?.status==='verified')verified++;
    if(c.anchor_continuous_prepared)prepared++;
    const reason=c.anchor_continuous_hold?.reason||v?.reason||k?.reason||r?.reason;
    if(reason&&!c.anchor_continuous_prepared&&!v?.verifiedAt)holds[reason]=(holds[reason]||0)+1;
  }
  return {discovered,researched,qualified,identified,verificationReady,verified,prepared,holds};
}
async function status(db){
  const stages=stageCounts(await readEvents(db));
  let g;
  try{g=await getRamp(db);}catch(e){if(!e.code)throw e;return {mode:'review_only',stages,hold:e.code};}
  const available=await ready(db,g);
  const args={now:g.now.toISOString(),scope:g.scope,usage:g.usage,ready:available,verificationReady:stages.verificationReady};
  const forecastDays=forecast(args).windows;
  const demand=forecast({...args,followups:await followups(db,g,forecastDays)});
  let grant;
  try{grant=await G.current(db);}catch(e){if(!e.code)throw e;}
  const providerCapacity={};
  if(grant)for(const p of Object.keys(require('./anchorContinuousPolicy').providerCaps))
    providerCapacity[p]=(await G.counts(db,grant,p)).remaining;
  return {mode:grant?'active':'review_only',demand,stages,providerCapacity,
    ramp:{stage:g.usage.stage,today:g.usage.today,total:g.usage.total,remaining:g.usage.remaining,spacing:g.usage.spacing,stop:g.usage.stop,
      expiresAt:g.scope.expiresAt}};
}
module.exports={getRamp,ready,followups,stageCounts,status,readEvents};
