'use strict';

// A successor uses the same mission, program, event and debit ledgers. A
// change of date or credentials never resets the lifetime reservation scope.
const {hash} = require('./scoutBoundedAcquisitionBudget');
const {ownershipNameKey} = require('./governedOutboundStore');
const {resolveOfficialEnrichmentDomain} = require('../utils/canonicalEmailEligibility');
const {actor,targetingHash} = require('../config/scoutQueueSuccessor');
const P = require('./scoutQueueRecoveryPolicy');
const {requireGate:need} = P;
const prices = Object.freeze({hunter:24500,bouncer:7000});
const operations = Object.freeze({hunter:'domain_search',bouncer:'email.verify'});
const budgetScope = 'scout_p0_queue_v1';
const lock = 'scout:10:queue-only:v1';
const receiptTypes = ['claim','outcome','handoff','promotion','observation'].map(k=>'scout_queue_'+k);
const hex = s=>typeof s==='string' && /^[0-9a-f]{64}$/.test(s);
const exact = (o,keys)=>o && Object.keys(o).sort().join(' ')===keys.split(' ').sort().join(' ');
const identity = row=>[row.id,ownershipNameKey(row.company),resolveOfficialEnrichmentDomain(row)].map(x=>{
  need(x,'identity');
  return hash(x);
});

async function schedule(db,start) {
  const days = P.dates(start);
  const {rows:[r]} = await db.query(`SELECT
    ($1::date + time '17:00') AT TIME ZONE 'America/New_York' AS opens,
    ($2::date + time '17:15') AT TIME ZONE 'America/New_York' AS closes`,[start,days[4]]);
  return {days,opensAt:r.opens.toISOString(),expiresAt:r.closes.toISOString()};
}

// Only the original reviewed queue can explicitly surrender its observation
// tail. Rolling missions always owe the full five receipts.
const closureEvent='scout_queue_abbreviated';
async function closure(db,program) {
  const {rows}=await db.query(`SELECT id,payload FROM acquisition_outbound_events
    WHERE tenant_id='10' AND program_id=$1 AND event_type=$2`,[program.id,closureEvent]);
  need(!rows.length || (rows.length===1 && rows[0].payload &&
    rows[0].id===hash([closureEvent,program.id])),'closure');
  return rows[0]?.payload;
}

async function abbreviation(db,program,authority,calendar,days,admissions,usage,proof,release,instant) {
  const legacy=require('../config/scoutQueueReview.json');
  const bootstrap=require('./scoutQueueSuccessor');
  const assigned=Math.max(...Object.values(legacy).map(r=>r.cohortDay||0));
  need(!program.policy.scoutWindow && program.policy.proposal===bootstrap.digest &&
    program.source_mission_id===bootstrap.successor &&
    program.tenant_id==='10' && /^[a-f0-9]{40}$/.test(release) &&
    assigned>0 && days.length>=assigned && days.length<calendar.days.length &&
    admissions.length===assigned && usage.length===assigned &&
    days.every((c,i)=>i<assigned ? c.slot && legacy[P.subjectKey(c.queueId)]?.cohortDay===i+1 : c.slot===null) &&
    usage.every(u=>u.provider==='hunter'),'closure_scope');
  const omitted=calendar.days.slice(days.length);
  const {rows:[bounds]}=await db.query(`SELECT
    ($1::date + time '17:15') AT TIME ZONE 'America/New_York' AS earliest,
    ($2::date + time '17:00') AT TIME ZONE 'America/New_York' AS cutoff`,
    [days.at(-1).day,omitted[0]]);
  // Never erase an already missed day or overlap a live slot.
  need(+instant>=+bounds.earliest && +instant<+bounds.cutoff,'closure_time');
  const plan={tenantId:'10',programId:program.id,missionId:program.source_mission_id,
    authority,priorRelease:days[0].release,release,actor,operation:closureEvent,
    completed:false,assigned,observedDays:days.map(x=>x.day),unobservedDays:omitted,
    originalExpiresAt:calendar.expiresAt,cutoff:bounds.cutoff.toISOString(),
    proof,policyHash:program.policy_hash,scopeHash:program.scope_hash};
  return {...plan,digest:hash(plan)};
}

// A preview is only available to the disabled operator CLI. All other
// callers require the committed closure or a complete five-day ledger.
async function reconcile(db,program,authority,previewAt) {
  const saved=await closure(db,program);
  if(previewAt) need(!saved && program.mode==='shadow','closure');
  const early=!!(previewAt || saved);
  if(saved) need(['paused','revoked'].includes(program.mode),'closure');
  const {rows:events} = await db.query(`SELECT id,event_type,payload FROM acquisition_outbound_events
    WHERE tenant_id='10' AND program_id=$1 AND event_type=ANY($2::text[]) ORDER BY id`,[program.id,receiptTypes]);
  const {rows:usage} = await db.query(`SELECT id,mission_id,operation,provider,status,reserved_usd,estimated_usd,usage
    FROM api_usage_events WHERE tenant_id=10 AND usage->>'budgetScope'=$1
    AND usage->>'authority'=$2 ORDER BY id`,[budgetScope,authority]);
  const {rows:admissions}=await db.query(`SELECT e.id,e.payload,d.record_hash,d.record
    FROM acquisition_outbound_events e JOIN acquisition_candidate_decisions d
      ON d.tenant_id=e.tenant_id AND d.program_id=e.program_id AND d.id=e.payload->>'decisionId'
    WHERE e.tenant_id='10' AND e.program_id=$1 AND e.event_type='scout_admission_approved'
    ORDER BY e.id`,[program.id]);
  const days = events.filter(e=>['scout_queue_claim','scout_queue_observation'].includes(e.event_type))
    .map(e=>e.payload).sort((a,b)=>a.day.localeCompare(b.day));
  need(hex(authority) && (early ? days.length>0 && days.length<5 : days.length===5) && days[0].slot && /^[a-f0-9]{40}$/.test(days[0].release),'incomplete_window');
  const spec=program.policy.scoutWindow;
  const calendar=await schedule(db,spec?.start || days[0].day);
  const ids=new Set(), fences=new Set(), slots=new Set();
  let expected=0, observation=false;
  for (const [i,claim] of days.entries()) {
    const day=calendar.days[i];
    const group=events.filter(e=>e.payload.day===day);
    const receipt=type=>group.find(e=>e.event_type==='scout_queue_'+type)?.payload;
    need(claim.index===i && claim.day===day && claim.programId===program.id &&
      claim.missionId===program.source_mission_id && claim.authority===authority &&
      claim.release===(spec?.release || days[0].release) && group.every(e=>
        e.id===hash([lock,e.event_type.slice('scout_queue_'.length),day]) &&
        Object.keys(claim).every(k=>e.payload[k]===claim[k])),'prior_receipt');
    if (claim.slot===null) {
      observation=true;
      need(group.length===1 && receipt('observation')?.reason==='no_scheduled_candidate','prior_observation');
      expected++;
      continue;
    }
    const outcome=receipt('outcome'), promoted=outcome?.reason==='verified_internal_handoff';
    need(!observation && receipt('claim') && hex(claim.slot) && claim.fence && claim.queueId &&
      (!spec || spec.reviews[i]?.key===P.subjectKey(claim.queueId)) &&
      !ids.has(claim.queueId) && !slots.has(claim.slot) && !fences.has(claim.fence) &&
      outcome?.halted===false && outcome.netCleanInventoryDelta===Number(promoted) &&
      outcome.replenishment?.status===(promoted?'replenished':'zero_yield') &&
      (promoted || ['email_unresolved','email_not_verified'].includes(outcome.reason)) &&
      group.length===(promoted?4:2),'prior_hold');
    // Admission expiry is expected here. Check the original snapshot and
    // decision digest without re-authorizing a historical candidate.
    const matched=admissions.filter(x=>x.payload.candidateId===claim.queueId);
    const admission=matched[0], record=admission?.record;
    const grant=record?.policyVersions?.scoutQueueAdmission;
    need(matched.length===1 && grant && grant.approvalRef===admission.id && grant.approvedBy===actor &&
      grant.release===claim.release && grant.missionId===claim.missionId && grant.programId===program.id &&
      grant.candidateId===claim.queueId && grant.queueHash===admission.payload.queueHash &&
      require('./acquisitionCandidateDecision').recordHash(record)===admission.record_hash &&
      hash([grant.queueHash,admission.record_hash])===claim.slot,'prior_admission');
    if (promoted) {
      const handoff=receipt('handoff'),promotion=receipt('promotion');
      need(handoff?.destination==='clean_inventory' && handoff.approvalRef &&
        outcome.admissionId===admission.payload.decisionId &&
        ['prospectId','companyId','decisionId','admissionId'].every(k=>
          outcome[k] && handoff[k]===outcome[k] && promotion?.[k]===outcome[k]),'prior_handoff');
    }
    expected+=group.length;
    ids.add(claim.queueId); slots.add(claim.slot); fences.add(claim.fence);
    const paid=usage.filter(u=>u.usage.cycleId===claim.fence);
    need(paid.length>0 && new Set(paid.map(u=>u.provider)).size===paid.length &&
      paid.every(u=>u.status==='ok' && u.usage.day===day && u.usage.slot===claim.slot &&
        u.mission_id===claim.missionId && u.operation===operations[u.provider] &&
        u.usage.targetingHash===targetingHash && Number(u.reserved_usd)*1e6===prices[u.provider] &&
        (u.estimated_usd==null || Number(u.estimated_usd)<=Number(u.reserved_usd))) &&
      (!spec || (['retained','hunter'].includes(outcome.contactResolution?.source) &&
        paid.some(u=>u.provider==='hunter')===(outcome.contactResolution.source==='hunter'))) &&
      paid.some(u=>u.provider==='bouncer')===(outcome.reason!=='email_unresolved'),'prior_debit');
  }
  need(events.length===expected && usage.every(u=>fences.has(u.usage.cycleId)) &&
    (!spec || ids.size===spec.reviews.length),'prior_receipt');
  const {rows} = await db.query("SELECT * FROM scout_unenriched WHERE client_id=10 AND id::text=ANY($1::text[]) ORDER BY id",[[...ids]]);
  need(rows.length===ids.size,'prior_identity');
  for(const row of rows) {
    const prior=events.find(e=>e.event_type==='scout_queue_outcome' && e.payload.queueId===row.id);
    // A successful promotion appends the governed terminal marker to notes.
    if (prior.payload.netCleanInventoryDelta===0)
      need(hash(row)===admissions.find(x=>x.payload.candidateId===row.id).payload.queueHash,'prior_identity');
  }
  const identities=rows.flatMap(identity);
  const proof=hash([events,usage,admissions,identities]);
  if (!early) return {authority,expiresAt:calendar.expiresAt,identities,digest:proof};
  const plan=await abbreviation(db,program,authority,calendar,days,admissions,usage,proof,
    previewAt ? process.env.RENDER_GIT_COMMIT : saved.release,previewAt || new Date(saved.closedAt));
  if(previewAt) return plan;
  need(hash(saved)===hash({...plan,closedAt:saved.closedAt}),'closure');
  return {authority,expiresAt:calendar.expiresAt,identities,digest:hash(saved),
    abbreviated:true,closedAt:saved.closedAt,unobservedDays:plan.unobservedDays};
}

async function closeProof(db,program,authority) {
  return reconcile(db,program,authority,null);
}

async function closeBootstrap(db,ctx,input,instant,approval) {
  need(ctx.predecessorCycle && !ctx.window && exact(input,'previousAuthority') &&
    ctx.mission.ok && ctx.mission.targetingHash===targetingHash,'closure_scope');
  const program=ctx.program;
  const plan=await reconcile(db,program,input.previousAuthority,instant);
  const head=await headroom(db);
  need(!head.blocked && head.hunter===5-plan.assigned && head.bouncer===5 &&
    head.reservedMicros===prices.hunter*plan.assigned,'prior_debit');
  const foreign=await db.query(`SELECT 1 FROM acquisition_outbound_events
    WHERE tenant_id='10' AND event_type=ANY($1::text[]) AND program_id IS DISTINCT FROM $2
    UNION ALL SELECT 1 FROM acquisition_outbound_items i JOIN acquisition_outbound_envelopes e
    ON i.envelope_id=e.id WHERE e.program_id=$2 AND i.status IN ('pending','attempted','uncertain') LIMIT 1`,
    [receiptTypes,program.id]);
  need(!foreign.rowCount,'prior_hold');
  const result={...plan,headroom:head,recoveryEnabled:false,executionAuthorized:false};
  if(!approval) return {...result,applied:false};
  need(approval===plan.digest,'proposal');
  need((await db.query(`UPDATE acquisition_outbound_programs SET mode='paused' WHERE id=$1 AND tenant_id='10'
    AND mode='shadow' AND policy_hash=$2 AND scope_hash=$3`,[program.id,plan.policyHash,plan.scopeHash])).rowCount===1,'closure');
  // Locks or a slow statement must not move this commit into a scheduled slot.
  const {rows:[{now}]}=await db.query('SELECT t AS now FROM clock_timestamp() t');
  need(+now>=+instant && +now<Date.parse(plan.cutoff),'closure_time');
  const closedAt=now.toISOString();
  await db.query(`INSERT INTO acquisition_outbound_events(id,tenant_id,program_id,event_type,payload)
    VALUES ($1,'10',$2,$3,$4)`,[hash([closureEvent,program.id]),program.id,closureEvent,{...plan,closedAt}]);
  await ctx.store.event('program_mode_changed',[program.id,plan.digest],{
    programId:program.id,mode:'paused',actor,reason:closureEvent});
  need((await closeProof(db,{...program,mode:'paused'},input.previousAuthority)).abbreviated,'closure');
  return {...result,applied:true,mode:'paused',closedAt};
}

async function headroom(db) {
  const {rows:[row]}=await db.query(`SELECT count(*) FILTER(WHERE provider='hunter')::int hunter,
    count(*) FILTER(WHERE provider='bouncer')::int bouncer,
    coalesce(sum(reserved_usd)*1000000,0) AS micros,
    count(*) FILTER(WHERE status IS DISTINCT FROM 'ok' OR provider IS NULL OR provider NOT IN ('hunter','bouncer')
      OR reserved_usd IS NULL OR reserved_usd<=0 OR estimated_usd>reserved_usd)::int blocked
    FROM api_usage_events WHERE tenant_id=10 AND usage->>'budgetScope'=$1`,[budgetScope]);
  return {hunter:5-row.hunter,bouncer:5-row.bouncer,remainingMicros:2000000-Number(row.micros),
    reservedMicros:Number(row.micros),blocked:row.blocked};
}

async function prepareWindow(db,ctx,input,now) {
  need(ctx.predecessorCycle && exact(input,'start previousAuthority reviews') &&
    Array.isArray(input.reviews) && input.reviews.length>=1 && input.reviews.length<=5,'manifest');
  const {start,previousAuthority,reviews}=input;
  need(typeof start==='string' && hex(previousAuthority),'manifest');
  const previous=await closeProof(db,ctx.program,previousAuthority);
  // The durable closure already verifies the stored release and exact bound
  // digest. Carry its receipts into planning without modifying their release.
  const originalIntakeRelease=previous.abbreviated ? (await closure(db,ctx.program)).release : null;
  const calendar=await schedule(db,start);
  need(+now>=Date.parse(previous.closedAt || previous.expiresAt) && +now<Date.parse(calendar.opensAt),'window_overlap');
  const history=[...(ctx.window?.history || []),{programId:ctx.program.id,...previous}];
  const rows=await P.candidates(db,ctx);
  const seen=new Set(history.flatMap(p=>p.identities));
  const head=await headroom(db);
  let hunter=0;
  const review=require('./scoutQueueReview');
  for (const item of reviews) {
    need(exact(item,'key queueHash classification verifiedAt pages') &&
      typeof item.key==='string' && /^[a-f0-9]{16}$/.test(item.key),'selection');
    const matches=rows.filter(x=>P.subjectKey(x.row.id)===item.key);
    need(matches.length===1,'selection');
    const {row}=matches[0];
    for (const id of identity(row)) {
      need(!seen.has(id),'duplicate');
      seen.add(id);
    }
    need(!(await db.query(`SELECT 1 FROM acquisition_candidate_decisions
      WHERE tenant_id='10' AND candidate_id=$1 LIMIT 1`,[row.id])).rowCount,'admission_conflict');
    review.validateSpec(row,item,now);
    await require('./scoutQueueIntake').requireReceipt(db,ctx,row,item,previous.digest,originalIntakeRelease);
    P.preliminary(row,{...ctx,window:{reviews}});
    if (!require('./scoutFacilityBuyerEvidenceCompletion').readPendingContactResolution(row.notes)) hunter++;
  }
  need(!head.blocked && hunter<=head.hunter && reviews.length<=head.bouncer &&
    hunter*prices.hunter+reviews.length*prices.bouncer<=head.remainingMicros,'headroom');
  const window={start,...calendar,release:process.env.RENDER_GIT_COMMIT,reviews,history};
  return {window,headroom:head,requested:{hunter,bouncer:reviews.length,maxMicros:hunter*prices.hunter+reviews.length*prices.bouncer}};
}

function describe(program,source,window) {
  const proof={predecessor:source.id,retired:program.id,sourceHash:hash(source),policyHash:program.policy_hash,
    scopeHash:program.scope_hash,authorizedAt:program.authorized_at,windowHash:hash(window)};
  return {proof,digest:hash({tenantId:'10',actor,targetingHash,...proof})};
}

module.exports={closeProof,closure,closeBootstrap,headroom,prepareWindow,describe,schedule,prices,operations,lock,budgetScope,receiptTypes};
