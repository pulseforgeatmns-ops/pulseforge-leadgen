'use strict';
// Invoked only while holding the tenant's existing send lock. Only a verified
// current READY mission can replace the exhausted one-send program.
const {hash,missionScope,clock,windowReason}=require('../packages/acquisition-mission/DailyOutboundPolicy');
const {need,sourceOnly,DIGEST,resolve,catalog,planNext,preview,reviewFor}=require('./anchorV3');
const grant=require('./anchorRampGrant');
const {usage}=require('./anchorRamp');
const {GovernedOutboundStore}=require('./governedOutboundStore');
const {transaction}=require('./scoutBoundedAcquisitionBudget');
const {governedOutboundEnabledForTenant}=require('./governedOutboundTenant');
const recovery=require('./anchorEmailRecoveryIntegration');
function reviewable(m,operatorId) {
  return !!m && m.stage==='ready' && m.pendingOperatorDecision?.kind==='execution_approval' &&
    !m.planCancelled && !/cancel/i.test(m.status) && String(m.createdBy)===operatorId &&
    m.crmPreparation?.preparationOnly===true && m.crmPreparation.providerCalls===0;
}
async function choose(db,parent,g,day) {
  const active=await db.query(`SELECT 1 FROM acquisition_outbound_envelopes e
    WHERE e.tenant_id='10' AND ((e.local_day=$1 AND e.status NOT IN ('cancelled','expired'))
      OR e.status IN ('frozen','authorized') AND EXISTS(
        SELECT 1 FROM acquisition_outbound_items WHERE envelope_id=e.id AND status IN ('pending','attempted','uncertain')))`,[day]);
  // A second continuous batch may use remaining capacity after today's
  // immutable prior envelope is complete. Never replace unresolved work.
  if(active.rowCount){
    const pending=await db.query(`SELECT 1 FROM acquisition_outbound_envelopes e JOIN acquisition_outbound_items i ON i.envelope_id=e.id
      WHERE e.tenant_id='10' AND i.tenant_id='10' AND i.status='pending' AND e.status IN ('frozen','authorized') LIMIT 1`);
    if(pending.rowCount)return null;
    // Apply the same verified quarantine and unresolved-attempt rules as the ramp itself.
    const state=await recovery.uncertaintyState(db,'10',{programId:g.scope.prior});
    if(state?recovery.blockingUncertainty(state)!==0:(await db.query(
      "SELECT 1 FROM acquisition_outbound_items WHERE tenant_id='10' AND status IN ('attempted','uncertain') LIMIT 1")).rowCount)return null;
  }
  const {rows}=await db.query(`SELECT m.id FROM acquisition_missions m
    WHERE m.tenant_id='10' AND m.stage='ready' AND m.payload->'structuredMission'->>'anchorV3'=$1
      AND m.payload->'crmPreparation'->>'preparationOnly'='true'
      AND m.payload->'crmPreparation'->>'providerCalls'='0'
      AND NOT EXISTS(SELECT 1 FROM acquisition_outbound_programs WHERE tenant_id='10' AND source_mission_id=m.id)
    ORDER BY m.updated_at,m.id LIMIT 50`,[DIGEST]);
  for(const {id} of rows) {
    const snapshot=await require('./acquisitionMissionPersistence').loadMissionSnapshot(id,'10',db,{skipEnsure:true});
    const m=snapshot?.mission;
    if(!reviewable(m,g.scope.operatorId))continue;
    const pair=require('./anchorReadyPair');
    if(m.id===pair.childId || m.orchestrationMissionId===pair.sourceId || m.crmPreparation.operationId===pair.key){
      const receipt=(await db.query("SELECT payload FROM acquisition_outbound_events WHERE tenant_id='10' AND id=$1 AND event_type='anchor_pair_ready'",
        [hash([pair.key,'ready'])])).rows[0]?.payload;
      if(m.id!==pair.childId || m.orchestrationMissionId!==pair.sourceId || receipt?.missionId!==m.id ||
          receipt.missionHash!==hash(missionScope(m)) || receipt.planHash!==(await pair.receipt(db))?.planHash)continue;
    }
    const continuous=String(m.orchestrationMissionId||'').startsWith('mission_continuous_');
    if(active.rowCount&&!continuous)continue;
    const operation=continuous?m.crmPreparation.operationId:undefined;
    const p=grant.childPolicy(g.scope,g.id,id,operation);
    try {
      if(continuous){
        await require('./anchorContinuousPreparation').authorization(db,operation,m);
        // If the active continuous cohort has an unattempted, still valid
        // contact, allow its existing new-day approval to carry that contact
        // forward before switching cohorts.
        if(parent.id!==grant.ROOT){
          const old=(await require('./acquisitionMissionPersistence').loadMissionSnapshot(parent.source_mission_id,'10',db,{skipEnsure:true}))?.mission;
          if(old&&!old.planCancelled){
            for(const r of old.structuredMission?.anchorV3Reviews||[]){
              try {
                await resolve(db,old,r.candidateId,g.now);
                if(!await new GovernedOutboundStore(db,'10').suppression(r,old.id))return null;
              }catch(e){if(!e.code)throw e;}
            }
          }
        }
      }
      sourceOnly({policy:p,source_mission_id:id},snapshot);
      const reviews=m.structuredMission.anchorV3Reviews;
      need(reviews.length && reviews.length===m.crmPreparation.admissions.length,'anchor_crm_incomplete');
      for(const r of reviews) {
        require('./anchorV3CrmHandoff').reviewedContact(m,r.companyId);
        await resolve(db,m,r.candidateId,g.now);
        const reason=await new GovernedOutboundStore(db,'10').suppression(r,id);
        need(!reason,reason);
      }
    } catch(e) {if(!String(e.code||'').match(/^[a-z_]+$/))throw e;continue;}
    return {policy:p,scopeHash:hash(missionScope(m))};
  }
  return null;
}
async function promote(pool,parent,g,day) {
  return transaction(pool,async db=>{
    const store=new GovernedOutboundStore(db,'10');
    const candidate=await choose(db,parent,g,day);
    if(!candidate)return null;
    const prior=(await db.query(`SELECT * FROM acquisition_outbound_programs WHERE tenant_id='10'
      AND id=$1 AND mode='active' FOR UPDATE`,[parent.id])).rows[0];
    const live=await grant.current(db,prior);
    need(live.id===g.id && prior.policy_hash===parent.policy_hash && !windowReason(live.scope,live.now,true),'anchor_ramp_changed');
    await grant.guard(db,prior,day);
    await db.query("UPDATE acquisition_outbound_programs SET mode='revoked' WHERE id=$1 AND tenant_id='10'",[parent.id]);
    const program=await store.createProgram(candidate.policy,candidate.scopeHash,g.scope.operatorId);
    need(program.mode==='shadow' && program.policy_hash===hash(candidate.policy),'anchor_ramp_conflict');
    // Shadow preparation and validation must succeed before a new cohort can send.
    return program;
  });
}
async function activate(pool,program,envelope) {
  return transaction(pool,async db=>{
    const current=(await db.query("SELECT * FROM acquisition_outbound_programs WHERE id=$1 AND tenant_id='10' AND mode='shadow' FOR UPDATE",[program.id])).rows[0];
    need(current?.policy_hash===program.policy_hash && current.policy.anchorRampGrant,'anchor_ramp_changed');
    const existing=await db.query(`SELECT 1 FROM acquisition_outbound_events WHERE tenant_id='10'
      AND program_id=$1 AND event_type IN ('anchor_ramp_shadow_passed','program_mode_changed') LIMIT 1`,[current.id]);
    need(!existing.rowCount,'anchor_ramp_manual_mode');
    const active={...current,mode:'active'};
    const g=await grant.current(db,active);
    const {rows:[frozen]}=await db.query(`SELECT * FROM acquisition_outbound_envelopes WHERE tenant_id='10'
      AND program_id=$1 AND mission_id=$2 AND id=$3 AND local_day=$4::date AND status='frozen' FOR UPDATE`,
      [program.id,current.source_mission_id,envelope.id,clock(g.now).day]);
    need(frozen?.manifest?.length && hash(frozen.manifest)===frozen.manifest_hash &&
      frozen.manifest_hash===envelope.manifest_hash && governedOutboundEnabledForTenant('10'),'anchor_ramp_shadow');
    const src=await require('./acquisitionMissionPersistence').loadMissionSnapshot(current.source_mission_id,'10',db,{skipEnsure:true});
    sourceOnly(current,src);
    need(reviewable(src.mission,g.scope.operatorId) && hash(missionScope(src.mission))===current.scope_hash,'anchor_ramp_shadow_scope');
    const store=new GovernedOutboundStore(db,'10');
    for(const entry of frozen.manifest){
      await require('./anchorV3').recheck(db,src.mission,entry,current.policy,g.now);
      const reason=await store.suppression(entry,current.source_mission_id);
      need(!reason,reason);
    }
    await grant.guard(db,active,clock(g.now).day);
    await store.event('anchor_ramp_shadow_passed',[g.id,program.id,envelope.id],{programId:program.id,
      actor:g.scope.operatorId,grant:g.id,envelopeId:frozen.id,manifest:frozen.manifest_hash},db);
    await db.query("UPDATE acquisition_outbound_programs SET mode='active' WHERE tenant_id='10' AND id=$1",[program.id]);
  });
}
function thread(first,review,subsequent,book,now) {
  const r={tenantId:'10',candidateId:first.candidate_id,programId:first.program_id,
    missionId:first.mission_id,recipient:first.email,decisionHash:first.snapshot.message.qualificationRecordHash,
    series:review.series,catalog:review.catalog,eventId:review.eventId,validUntil:review.validUntil,
    eventEndsAt:review.eventEndsAt,current:true,clear:true};
  need(first.status==='sent' && first.approval_id && first.prospect_id===review.prospectId &&
    first.company_id===review.companyId && first.email===review.email && first.candidate_id===review.candidateId &&
    first.snapshot.email===first.email && first.snapshot.companyId===first.company_id &&
    first.snapshot.prospectId===first.prospect_id && first.snapshot.candidateId===first.candidate_id,'anchor_ramp_identity');
  const receipts=[{...r,step:1,status:first.status,sentAt:first.sent_at,messageId:first.provider_message_id}];
  for(const f of subsequent){
    need(f.first_item_id===first.id && f.company_id===first.company_id && f.prospect_id===first.prospect_id &&
      f.email===first.email && f.tenant_id==='10','anchor_ramp_identity');
    receipts.push({...r,status:f.status,step:f.step,sentAt:f.sent_at,messageId:f.provider_message_id,inReplyTo:f.previous_message_id});
  }
  return planNext(book,r,receipts,now);
}
async function next(db,g,onlyId=null,excludeStep=null) {
  const book=catalog(),store=new GovernedOutboundStore(db,'10');
  const {rows}=await db.query(`SELECT i.*,e.mission_id,e.program_id,e.approval_id,e.manifest,e.manifest_hash,
      receipt.created_at sent_at,p.policy_hash,p.policy,p.scope_hash
    FROM acquisition_outbound_items i JOIN acquisition_outbound_envelopes e ON e.id=i.envelope_id
    JOIN acquisition_outbound_programs p ON p.id=e.program_id
    JOIN acquisition_outbound_events receipt ON receipt.tenant_id='10' AND receipt.item_id=i.id
      AND receipt.event_type='send_sent' AND receipt.payload->>'providerMessageId'=i.provider_message_id
    WHERE i.tenant_id='10' AND e.tenant_id='10' AND p.tenant_id='10'
      AND (p.id=$1 OR p.policy->>'anchorRampGrant'=$2) AND i.status='sent' AND i.provider_message_id IS NOT NULL
      AND ($3::text IS NULL OR i.id=$3) AND e.local_day<=$4::date-4
      AND NOT EXISTS(SELECT 1 FROM public.anchor_v3_followups f WHERE f.first_item_id=i.id AND f.step=4 AND f.status='sent')
    ORDER BY receipt.created_at,i.id`,[g.scope.prior,g.id,onlyId,clock(g.now).day]);
  for(const i of rows) {
    if(i.program_id===grant.ROOT)need(hash({id:i.id,provider_message_id:i.provider_message_id,snapshot:i.snapshot})===g.scope.firstReceipt &&
      i.policy_hash===g.scope.priorHash,'anchor_parent_changed');
    else need(i.policy_hash===hash(grant.childPolicy(g.scope,g.id,i.mission_id,i.policy.anchorContinuousOperation)),'anchor_cohort_changed');
    need(i.policy_hash===hash(i.policy) && hash(i.manifest)===i.manifest_hash &&
      i.manifest.some(r=>hash(r)===hash(i.snapshot)),'anchor_ramp_manifest');
    const {rows:[m]}=await db.query("SELECT payload FROM acquisition_missions WHERE id=$1 AND tenant_id='10'",[i.mission_id]);
    const mission=m?.payload;
    if(!mission || mission.planCancelled || mission.pendingOperatorDecision || /cancel/i.test(mission.status) ||
      hash(missionScope(mission))!==i.scope_hash)continue;
    if(i.policy.anchorContinuousOperation){
      try{await require('./anchorContinuousPreparation').authorization(db,i.policy.anchorContinuousOperation,mission);}
      catch(e){if(e.code)continue;throw e;}
    }
    const review=reviewFor(mission,i.candidate_id,i.prospect_id,i.company_id);
    if(!review || Date.parse(review.validUntil)<=+g.now)continue;
    const previous=(await db.query(`SELECT * FROM public.anchor_v3_followups WHERE first_item_id=$1
      AND ($2::smallint IS NULL OR step<>$2) ORDER BY step`,[i.id,excludeStep])).rows;
    need(previous.every(f=>f.approval_ref===g.id),'anchor_followup_approval');
    const step=thread(i,review,previous,book,g.now);
    if(step.status!=='followup_held')continue;
    if(await store.suppression(i.snapshot,i.mission_id,i.id))continue;
    const live=await require('./anchorV3').recheck(db,mission,i.snapshot,i.policy,g.now);
    const qualification=await require('./acquisitionFacilityBuyerQualification').canonicalQualificationForCandidate(db,{
      tenantId:'10',candidateId:i.candidate_id,crm:live.crm,missionId:i.mission_id,programId:i.program_id});
    need(qualification.ok && qualification.decision.record_hash===live.provenance.decisionHash,'anchor_ramp_qualification');
    const fields=Object.fromEntries(Object.entries(review.fields||{}).map(([k,v])=>[k,v.value]));
    if(live.context.greetingName)fields['First name']=live.context.greetingName;
    else delete fields['First name'];
    const copy=preview(book,review.series,step.step,fields);
    require('./paigeExactCopy').validateExact(copy,live.context);
    const command={...copy,toEmail:i.email,sender:{name:book.name,email:book.sender},requireExplicitSender:true,
      idempotencyKey:hash([g.id,i.id,step.step]).slice(0,32),anchorThread:step.references};
    return {i,step,command,digest:hash(command)};
  }
  return null;
}
async function follow(pool,adapters,program,g,plan,budget) {
  const {i,step,digest}=plan;
  const effective={...program,policy:{...grant.childPolicy(g.scope,g.id,program.source_mission_id),
    spacingMinutes:budget.spacing}};
  const live=async()=>{
    const infra=await adapters.infrastructure(effective,new Date(),null,{mode:'dispatch'});
    const cap=Math.min(infra.cap,infra.operating?.dispatchCapacityNow);
    need(Number.isSafeInteger(cap) && cap>budget.today,'emmett_capacity_exhausted');
    await adapters.liveGate(effective,{prospect_id:i.prospect_id},null,new Date());
    need(governedOutboundEnabledForTenant('10'),'environment_kill_switch');
  };
  await live();
  await transaction(pool,async db=>{
    await db.query("SELECT pg_advisory_xact_lock(hashtextextended('anchor-email-recovery:10',0))");
    const {rows:[p]}=await db.query("SELECT * FROM acquisition_outbound_programs WHERE id=$1 AND tenant_id='10' FOR UPDATE",[program.id]);
    const locked=await grant.current(db,p);
    need(locked.id===g.id && (await next(db,locked,i.id))?.digest===digest,'anchor_followup_changed');
    const fresh=await grant.guard(db,p,budget.day);
    need(fresh.today===budget.today && fresh.stage===budget.stage,'anchor_followup_changed');
    await db.query(`INSERT INTO public.anchor_v3_followups
      (tenant_id,first_item_id,step,program_id,approval_ref,company_id,prospect_id,email,previous_message_id,payload_hash,status)
      VALUES ('10',$1,$2,$3,$4,$5,$6,$7,$8,$9,'attempted')`,
      [i.id,step.step,p.id,g.id,i.company_id,i.prospect_id,i.email,step.inReplyTo,digest]);
  });
  let result;
  try {
    result=await recovery.withRecoveryMaintenanceBarrier(pool,async()=>{
      await live();
      const latest=await grant.current(pool,await new GovernedOutboundStore(pool,'10').program());
      const rechecked=await next(pool,latest,i.id,step.step);
      need(latest.id===g.id && rechecked?.digest===digest && !windowReason(g.scope,latest.now,true)
        && clock(latest.now).day===budget.day,'anchor_followup_changed');
      const ok=await pool.query(`SELECT 1 FROM public.anchor_v3_followups f JOIN acquisition_outbound_programs p ON p.id=f.program_id
        WHERE f.first_item_id=$1 AND f.step=$2 AND f.payload_hash=$3 AND f.status='attempted'
          AND f.program_id=$4 AND p.mode='active' AND f.approval_ref=$5 AND f.attempted_at>now()-interval '60 seconds'
          AND NOT EXISTS(SELECT 1 FROM acquisition_outbound_lifecycle l WHERE l.tenant_id='10'
            AND l.suppressed AND (l.email=f.email OR l.company_id=f.company_id))
          AND NOT EXISTS(SELECT 1 FROM email_events WHERE client_id=10 AND event_at>=$6
            AND lower(regexp_replace(event_type,'[^A-Za-z]','','g')) IN ('hardbounce','spam','complaint','spamcomplaint'))`,
        [i.id,step.step,digest,program.id,g.id,g.scope.startsAt]);
      const end=new Date(latest.now);
      end.setUTCMinutes(0,0,0);
      end.setUTCHours(end.getUTCHours()+g.scope.endHour-clock(latest.now).hour);
      need(ok.rowCount===1 && governedOutboundEnabledForTenant('10') &&
        Date.now()-Number(latest.now)<15000,'anchor_followup_closed');
      const send=adapters.sendFor(program,{item:i,envelope:{id:i.envelope_id}});
      return send({...rechecked.command,exactExpiresAt:Math.min(+end,Date.parse(g.scope.expiresAt),+latest.now+15000)});
    },{tenantId:'10'});
  } catch {
    result={success:false};
  }
  const accepted=result?.success===true && /^<[^<>\s@]+@[^<>\s@]+>$/.test(result.providerMessageId);
  const status=accepted?'sent':'uncertain';
  const done=await pool.query(`UPDATE public.anchor_v3_followups SET status=$3,
    provider_message_id=$4,sent_at=CASE WHEN $3='sent' THEN clock_timestamp() ELSE NULL END
    WHERE first_item_id=$1 AND step=$2 AND status='attempted' AND payload_hash=$5`,
    [i.id,step.step,status,accepted?result.providerMessageId:null,digest]);
  need(done.rowCount===1 && accepted,'uncertain_send_requires_reconciliation');
  return {sent:1,step:step.step};
}
async function tick(pool,program,adapters) {
  if(program.id!==grant.ROOT && !program.policy.anchorRampGrant)return null;
  const record=await grant.latest(pool);
  if(!record && program.id===grant.ROOT)return null;
  if(record?.event_type!=='anchor_ramp_approved' || Date.parse(record.payload?.scope?.expiresAt)<=Date.now())return {sent:0,halted:'program_disabled'};
  if(!governedOutboundEnabledForTenant('10'))return {sent:0,halted:'environment_kill_switch'};
  if(program.mode==='shadow' && program.policy.anchorRampGrant) {
    const shadow=await grant.current(pool,{...program,mode:'active'});
    const capacity=await usage(pool,shadow.scope,shadow.now,50);
    return capacity.due?null:{sent:0,halted:capacity.stop||'spacing'};
  }
  const g=await grant.current(pool,program);
  const budget=await usage(pool,g.scope,g.now,50);
  if(!budget.due)return {sent:0,halted:budget.stop||(budget.remaining?'spacing':'cap_reached')};
  const pending=await next(pool,g);
  if(pending)return follow(pool,adapters,program,g,pending,budget);
  const store=new GovernedOutboundStore(pool,'10');
  await store.expire(budget.day);
  const promoted=await promote(pool,program,g,budget.day);
  if(promoted)return {sent:0,mode:'shadow',programId:promoted.id};
  if(program.id===grant.ROOT){
    // Verified contact intake is upstream of the immutable READY mission.
    // Never dispatch a queue entry directly or construct a review for it.
    const intake=await require('./anchorSearchEvidence').emmettIntake(pool);
    const admitted=intake.filter(r=>r.status==='admitted');
    if(admitted.length)return {sent:0,halted:'ready_mission_required',admitted:admitted.length,
      pendingAdmission:intake.length-admitted.length,budget};
    return {sent:0,halted:intake.length?'contact_admission_required':'verified_inventory_shortfall',
      ...(intake.length?{pendingAdmission:intake.length}:{}),budget};
  }
  return null;
}
module.exports={thread,tick,activate,reviewable};
