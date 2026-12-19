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

// Seal only a complete, successful or zero-yield window. A reserved,
// uncertain, orphaned or halted attempt cannot be discarded by rolling over.
async function closeProof(db,program,authority) {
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
  need(hex(authority) && days.length===5 && days[0].slot && /^[a-f0-9]{40}$/.test(days[0].release),'incomplete_window');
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
  return {authority,expiresAt:calendar.expiresAt,identities,digest:hash([events,usage,admissions,identities])};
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
  const calendar=await schedule(db,start);
  need(+now>=Date.parse(previous.expiresAt) && +now<Date.parse(calendar.opensAt),'window_overlap');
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
    await require('./scoutQueueIntake').requireReceipt(db,ctx,row,item,previous.digest);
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

module.exports={closeProof,headroom,prepareWindow,describe,schedule,prices,operations,lock,budgetScope,receiptTypes};
