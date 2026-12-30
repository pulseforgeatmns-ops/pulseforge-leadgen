'use strict';

// Approved copy is a private service file. No outbound operation, fallback text,
// network call, prospect data or credential lives in this module.
const { createHash } = require('node:crypto');
const { readFileSync } = require('node:fs');
const { checkScopedEvidence, evidenceRows } = require('./paigeGovernancePolicy');
const { validatePaigeVariantCopy } = require('../packages/max/workspace/PaigeCopySafety');
const { evaluateEmailVerificationFreshness } = require('../utils/emailVerificationFreshness');
const DIGEST = '4f267f82bd1bc14c6d46fd821f3372c2b89e63284ccf9b0e395d5a7699edb9fb';
const REVIEWED = Symbol('reviewed private catalog');
const DAY = 86400000;
function need(test, code) {
  if (!test) throw Object.assign(new Error(code), { code });
}
function catalog() {
  let bytes;
  try { bytes = readFileSync('/etc/secrets/anchor-v3.json'); }
  catch { need(false, 'anchor_v3_catalog_unavailable'); }
  return parseCatalog(bytes);
}
function parseCatalog(bytes) {
  need(createHash('sha256').update(bytes).digest('hex') === DIGEST, 'anchor_v3_catalog_changed');
  return JSON.parse(bytes);
}
function safe(value) {
  need(typeof value === 'string' && value.trim() === value && value.length > 0 && value.length <= 120
    && !/[\p{C}\p{Zl}\p{Zp}<>\[\]{}@]|https?:|www\.|&(?:#\d+|#x[\da-f]+|\w+);/iu.test(value)
    && !/^(?:tbd|n\/a|none|null|undefined|unknown|test|placeholder)$/i.test(value), 'anchor_v3_invalid_field');
  return value;
}
function preview(book, series, step, fields) {
  need(Object.hasOwn(book.series, series) && Number.isInteger(step) && step >= 1 && step <= 4, 'anchor_v3_selection');
  const template = book.series[series].steps[step - 1];
  const subject = template.subject;
  const body = fields['First name'] ? template.body : template.body.replace(/^Hi \[First name\],/, 'Hi,');
  const fill = text => text.replace(/\[([^\]]+)\]/g, (_, key) => safe(Object.hasOwn(fields, key) ? fields[key] : null));
  const message = { subject: fill(subject), body: fill(body) };
  need(validatePaigeVariantCopy(message).safe, 'anchor_v3_copy_safety');
  return message;
}
// Preview dates are calendar offsets from actual first delivery, never a
// catch-up instruction or an exemption from contact or provider safeguards.
function schedule(firstLocalDay) {
  const start = Date.parse(firstLocalDay + 'T00:00:00Z');
  need(Number.isFinite(start) && new Date(start).toISOString().slice(0, 10) === firstLocalDay, 'anchor_v3_date');
  return [0, 4, 8, 13].map(days => new Date(start + days * DAY).toISOString().slice(0, 10));
}
function ramp(day) {
  need(Number.isSafeInteger(day) && day > 0, 'anchor_v3_day');
  return day <= 3 ? 5 : day <= 6 ? 8 : day <= 9 ? 12 : day <= 12 ? 18 : day <= 15 ? 25 : day <= 20 ? 35 : 50;
}
function approvedPlan(plan) {
  const { hashStructuredMission } = require('../packages/acquisition-mission/StructuredMission');
  return plan?.immutable === true && plan.anchorV3 === DIGEST && plan.missionType === 'acquisition'
    && plan.execution?.state === 'approved' && Array.isArray(plan.anchorV3Reviews)
    && plan.anchorV3Reviews.length > 0 && plan.contractHash === hashStructuredMission(plan);
}
function sourceOnly(program, source, recovery, continuation = false) {
  const mission = source?.mission;
  need(program?.policy?.anchorV3 === DIGEST && program.policy.tenantId === '10'
    && String(mission?.tenantId) === '10' && mission.id === program.source_mission_id
    && approvedPlan(mission.structuredMission)
    && !mission.scoutQueueOnly && !mission.planCancelled
    && (mission.stage === 'ready' || (continuation && mission.stage === 'execute'))
    && !recovery && !program.policy.exactCanary, 'anchor_v3_ready_crm_required');
  // A new grant must still start at READY. Once the first execution commits,
  // require the unchanged canonical approval belonging to this same grant.
  if (mission.stage === 'execute') currentApproval(program, source);
  return source;
}
// Enrollment is part of the immutable mission hash, never inferred from
// industry tags, the scheduler request or a previous day's contact list.
function reviewFor(mission, candidate, prospect, company) {
  const spec = mission?.structuredMission;
  if (String(mission?.tenantId) !== '10' || !approvedPlan(spec)
    || !candidate || !prospect || !company || !Array.isArray(spec.anchorV3Reviews)) return null;
  const matches = spec.anchorV3Reviews.filter(row => row?.candidateId === String(candidate));
  const review = matches[0];
  if (matches.length !== 1 || review.prospectId !== String(prospect) ||
      review.companyId !== String(company) || review.catalog !== DIGEST) return null;
  return review;
}
function binding({ book, decision, crm, authority, candidateId, missionId, now = new Date() }) {
  const { recordHash } = require('./acquisitionCandidateDecision');
  const r = decision?.record;
  const cfg = r?.facilityContext?.anchorV3;
  const cid = String(candidateId || '');
  need(cid && cfg && r.tenantId === '10' && decision.tenant_id === '10'
    && String(crm?.client_id) === '10' && r.candidateId === cid && String(decision.candidate_id) === cid
    && r.missionId === missionId && missionId && r.prospectId && r.companyId
    && r.prospectId === String(crm.prospect_id || crm.id) && r.companyId === String(crm.company_id)
    && decision.prospect_id === r.prospectId && decision.company_id === r.companyId
    && !r.disqualifiers?.length && decision.disposition === 'pursue' && r.disposition === 'pursue'
    && decision.record_hash === recordHash(r), 'anchor_v3_decision');
  need(crm.ao_outreach_review_required === false && !crm.assigned_ao_id && !crm.ao_paused &&
    !crm.is_synthetic && !crm.do_not_contact && !crm.last_reply_at && !crm.closer_id &&
    !crm.last_contacted_at && !crm.email_touched_at && !crm.active_sequence_id &&
    crm.email_verified === true && evaluateEmailVerificationFreshness(crm, {now:+now}).eligible,
    'anchor_v3_contact_hold');
  const series = Object.hasOwn(book.series,cfg.series) && book.series[cfg.series];
  need(series && ['relationship', 'event'].includes(series.kind) && cfg.catalog === DIGEST &&
    cfg.offerConfirmed === true && cfg.email === crm.email?.trim().toLowerCase() && cfg.email &&
    cfg.channel === 'direct' && Date.parse(cfg.validUntil) > +now, 'anchor_v3_review_required');
  const scope = {tenantId:'10', candidateId:cid, now, evidenceAuthority:authority.evidenceAuthority,
    authoritativeEvents:authority.authoritativeEvents};
  need(evidenceRows(r).length > 0,'anchor_v3_no_evidence');
  const check = checkScopedEvidence(r, scope);
  need(check.ok, check.code);
  const events = (authority.authoritativeEvents || []).filter(e => e.tenantId === '10' &&
    e.candidateId === cid && e.eventId === cfg.eventId).sort((a,b)=>Date.parse(b.verifiedAt)-Date.parse(a.verifiedAt));
  const trigger = events[0];
  if (series.kind === 'event' || cfg.eventId) {
    need(cfg.eventId && trigger?.verified === true && trigger.status === 'active' &&
      Date.parse(trigger.verifiedAt) <= +now && Date.parse(trigger.verifiedAt) >= +now - 30*DAY &&
      Date.parse(cfg.eventEndsAt) > +now && evidenceRows(r).some(e => (e.eventId || e.event_id) === cfg.eventId),
      'anchor_v3_event_expired');
  }
  const fields = Object.create(null);
  // Bind every supplied fact (including later touches) to the verified decision.
  const required = new Set(series.steps.flatMap(t => [...(t.subject+' '+t.body).matchAll(/\[([^\]]+)\]/g)].map(m=>m[1])));
  required.delete('First name');
  for (const key of required) {
    const fact = cfg.fields?.[key];
    const value = safe(fact?.value);
    const evidence = evidenceRows(r).find(e => e.id && e.id === fact.evidenceId);
    if (series.kind === 'event') need((evidence?.eventId || evidence?.event_id) === cfg.eventId,
      'anchor_v3_event_field_mismatch');
    need(evidence?.statement?.includes(value) && authority.evidenceAuthority.some(e =>
      e.id === evidence.id && Date.parse(e.verifiedAt) <= +now && Date.parse(e.verifiedAt) >= +now-30*DAY),
      'anchor_v3_field_unverified');
    fields[key] = value;
  }
  if (crm.first_name && cfg.firstNameConfirmed === true) fields['First name'] = safe(crm.first_name);
  const message = preview(book, cfg.series, 1, fields);
  return { message, series:cfg.series, trigger, decisionHash:decision.record_hash, firstName:fields['First name'] };
}
module.exports = { reviewFor, REVIEWED, DIGEST, parseCatalog, catalog, preview, schedule, ramp, sourceOnly, binding, need };

// Hydrate from the tenant's existing CRM and independent evidence authority.
// Never accept prospect facts or approval flags from a send request.
async function resolve(db, mission, candidateId, now = new Date()) {
  const {latestDecision} = require('./acquisitionCandidateDecision');
  const {loadPaigeEvidenceAuthority} = require('./paigeEvidenceAuthority');
  const {validateExact} = require('./paigeExactCopy');
  const {buildVerifiedAnchorKnowledge} = require('../utils/anchorVerifiedBusinessKnowledge');
  const {governedContactReason} = require('../utils/governedContactEligibility');
  const book = catalog();
  const id = String(candidateId || '');
  need(String(mission?.tenantId) === '10' && mission.structuredMission?.anchorV3 === DIGEST &&
    mission.structuredMission.immutable === true && db && id, 'anchor_v3_mission');
  const decision = await latestDecision(db,{tenantId:'10',candidateId:id});
  need(decision?.record?.prospectId && decision.record.companyId, 'anchor_v3_decision');
  const review = reviewFor(mission,id,decision.record.prospectId,decision.record.companyId);
  need(review && require('node:util').isDeepStrictEqual(review,decision.record.facilityContext?.anchorV3),
    'anchor_v3_review_changed');
  if (mission.crmPreparation) {
    await require('./anchorV3CrmHandoff').bindEvidence(db, review, decision.record.evidence);
  }
  const {rows} = await db.query(`SELECT p.*, c.domain as company_domain, c.name as company_name
    FROM prospects p JOIN companies c ON p.company_id=c.id AND p.client_id=c.client_id
    WHERE p.client_id=10 AND p.id::text=$1 AND c.id::text=$2`,
  [decision.record.prospectId,decision.record.companyId]);
  need(rows.length===1, 'anchor_v3_crm');
  const crm = rows[0];
  const reason = governedContactReason(crm,{tenantId:'10'});
  need(!reason,reason);
  const authority = await loadPaigeEvidenceAuthority(db,{tenantId:'10',candidateId:id,row:decision.record});
  const result = binding({book,decision,crm,authority,candidateId:id,missionId:mission.id,now});
  const context = { tenantId:'10', candidateId:id, tenantKnowledge:buildVerifiedAnchorKnowledge(),
    facilityContext:decision.record.facilityContext, facilityType:decision.record.facilityContext.vertical,
    targetingRationale:decision.record.targetingRationale, authoritativeTrigger:result.trigger,
    evidenceStatements:evidenceRows(decision.record).map(e=>e.statement).filter(Boolean),
    now, greetingName:result.firstName, [REVIEWED]: true };
  const {digest,evaluation} = validateExact(result.message,context);
  return { ok:true, message:result.message, context, evaluation, crm,
    provenance:{composer:'paige_anchor_v3',catalog:DIGEST,contentDigest:digest,
      decisionHash:result.decisionHash,series:result.series,step:1} };
}
async function recheck(db,mission,entry,policy,now) {
  const book = catalog();
  need(policy.anchorV3 === DIGEST && policy.tenantId==='10' && policy.maxSequenceStep===1 &&
    policy.senderEmail===book.sender && entry.sender?.senderEmail===book.sender &&
    entry.sender.senderName===book.name, 'anchor_v3_sender_or_step');
  const result = await resolve(db,mission,entry.candidateId,now);
  need(entry.email === result.crm.email.toLowerCase() && String(entry.prospectId)===String(result.crm.id) &&
    String(entry.companyId)===String(result.crm.company_id) && entry.message.subject===result.message.subject &&
    entry.message.body===result.message.body && entry.message.qualificationRecordHash===result.provenance.decisionHash,
    'anchor_v3_frozen_mismatch');
  return result;
}
// Calendar changes alone never advance the ramp. Count distinct active days
// for this grant. The tenant-wide attempt count includes every sequence step.
async function limit(db,program,day) {
  if(program.policy.anchorRampGrant) {
    const grant=await require('./anchorRampGrant').current(db,program.mode==='shadow'?{...program,mode:'active'}:program);
    const budget=await require('./anchorRamp').usage(db,grant.scope,grant.now,50);
    need(day===budget.day,'anchor_ramp_date');
    return budget.stage;
  }
  const {rows} = await db.query(`SELECT count(DISTINCT e.local_day)::int AS days
    FROM acquisition_outbound_items i JOIN acquisition_outbound_envelopes e ON e.id=i.envelope_id
    WHERE i.tenant_id='10' AND e.tenant_id='10' AND e.program_id=$1 AND e.local_day<$2::date
      AND i.status='sent' AND i.provider_message_id IS NOT NULL`,[program.id,day]);
  need(Number.isSafeInteger(rows[0]?.days) && rows[0].days>=0, 'anchor_v3_ramp_unknown');
  const incident = await db.query(`SELECT 1 FROM email_events WHERE client_id=10 AND event_at >= $1
    AND lower(regexp_replace(event_type,'[^A-Za-z]','','g')) IN ('hardbounce','spam','complaint','spamcomplaint') LIMIT 1`,
  [program.policy.startsAt]);
  need(!incident.rows.length,'anchor_v3_sender_incident');
  return Math.min(ramp(rows[0].days + 1),program.policy.dailyCap);
}
module.exports.resolve=resolve;
module.exports.recheck=recheck;
module.exports.limit=limit;

// Read-only projection. Only provider receipts from the same enrollment can
// advance it. Never turn a missed day into a burst or create a send command.
function planNext(book, enrollment, receipts, now = new Date()) {
  const {clock} = require('../packages/acquisition-mission/DailyOutboundPolicy');
  const series = book.series[enrollment.series];
  need(enrollment.tenantId === '10' && enrollment.catalog === DIGEST && series &&
    enrollment.programId && enrollment.missionId && enrollment.candidateId &&
    enrollment.recipient && enrollment.decisionHash && enrollment.clear === true &&
    Date.parse(enrollment.validUntil) > +now, 'anchor_v3_plan_hold');
  if (series.kind === 'manual') return {status:'manual'};
  if (series.kind === 'event' || enrollment.eventId)
    need(enrollment.eventId && enrollment.current === true &&
      Date.parse(enrollment.eventEndsAt) > +now, 'anchor_v3_event_expired');
  need(Array.isArray(receipts) && receipts.length <= 4, 'anchor_v3_history');
  if (!receipts.length) return {status:'review',step:1};
  const seen = new Set();
  let lastAt = 0, dates;
  const scope = ['tenantId','programId','missionId','candidateId','recipient','series','catalog','decisionHash','eventId'];
  for (const [index,r] of receipts.entries()) {
    const at = Date.parse(r.sentAt);
    need(scope.every(k=>r[k] === enrollment[k]) && r.step === index+1 && r.status === 'sent'
      && at > lastAt && at <= +now && /^<[^<>\s@]+@[^<>\s@]+>$/.test(r.messageId)
      && !seen.has(r.messageId) && (!index || r.inReplyTo === receipts[index-1].messageId),
    'anchor_v3_history');
    const local = clock(new Date(at)).day;
    if (!index) dates = schedule(local);
    need(local >= dates[index] && (!index || local > clock(new Date(lastAt)).day), 'anchor_v3_spacing');
    lastAt = at;
    seen.add(r.messageId);
  }
  if (receipts.length === 4) return {status:'complete'};
  const today = clock(now).day;
  const due = dates[receipts.length];
  return {status:today < due || today <= clock(new Date(lastAt)).day ? 'waiting':'followup_held',
    step:receipts.length+1,due,inReplyTo:receipts.at(-1).messageId, references:[...seen]};
}
module.exports.planNext=planNext;

// Retain the original immutable reviewed source. The current approval is a
// receipt for one day, never a blanket approval for another set of contacts.
function currentApproval(program, snapshot, envelope, day) {
  const { hash } = require('../packages/acquisition-mission/DailyOutboundPolicy');
  const { findValidExecutionApproval, computePreparedContentDigest } =
    require('../packages/acquisition-mission/ExecutionApproval');
  const { mission, contributions = [] } = snapshot;
  const row = findValidExecutionApproval(contributions, mission.id);
  const p = row?.payload;
  const b = p?.dailyEnvelope;
  need(program.tenant_id === '10' && program.id && program.authorized_by && program.mode === 'active'
    && program.policy.anchorV3 === DIGEST && program.policy_hash === hash(program.policy)
    && program.source_mission_id === mission.id && row?.id && row.missionId === mission.id
    && p.missionId === mission.id && p.approved === true && p.consumed === true
    && String(p.approvedBy) === String(program.authorized_by)
    && p.preparedContentDigest === computePreparedContentDigest(mission.id,contributions)
    && b?.id && b.programId === program.id && b.policyHash === program.policy_hash
    && /^\d{4}-\d{2}-\d{2}$/.test(b.localDay), 'anchor_v3_approval_required');
  if (envelope) {
    need(envelope.tenant_id === '10' && envelope.program_id === program.id
      && envelope.mission_id === mission.id && envelope.approval_id === row.id
      && envelope.revision === p.preparedArtifactRevision && envelope.id === b.id
      && envelope.manifest_hash === b.manifestHash && hash(envelope.manifest) === b.manifestHash
      && hash(envelope.manifest.map(x=>x.candidateId)) === hash(b.candidateIds)
      && b.localDay === day, 'anchor_v3_daily_approval_changed');
  }
  return row;
}

// Only a new frozen day under the same active delegation may request another
// canonical approval. Re-read both envelopes from storage inside the stage.
async function assertNewDay(db, snapshot, previous, next, actor) {
  const { hash, missionScope, windowReason } = require('../packages/acquisition-mission/DailyOutboundPolicy');
  const { isUpstreamArtifactChainCoherent } = require('../packages/acquisition-mission/UpstreamArtifactCoherence');
  const { latestApproachDecision } = require('../packages/acquisition-mission/AcquisitionApproach');
  const { mission, contributions } = snapshot;
  const old = previous?.payload?.dailyEnvelope;
  need(db && old?.id && next?.id && old.id !== next.id && old.programId === next.programId
    && old.policyHash === next.policyHash && old.localDay < next.localDay
    && String(mission.tenantId) === '10' && ['ready','execute'].includes(mission.stage)
    && !mission.pendingOperatorDecision && !mission.planCancelled && !/cancel/i.test(mission.status)
    && isUpstreamArtifactChainCoherent(mission,contributions), 'anchor_v3_day_not_renewable');
  const approach = latestApproachDecision(contributions);
  need(!approach || ['outbound','both'].includes(approach.selected), 'anchor_v3_approach_changed');
  const {rows} = await db.query(`SELECT p.*, e.manifest AS frozen, now() AS checked_at
    FROM acquisition_outbound_programs p
    JOIN acquisition_outbound_envelopes e ON e.program_id=p.id AND e.tenant_id=p.tenant_id
    JOIN acquisition_outbound_envelopes prior ON prior.program_id=p.id AND prior.tenant_id=p.tenant_id
    WHERE p.id=$1 AND p.tenant_id='10' AND p.mode='active' AND p.source_mission_id=$2
      AND e.id=$3 AND e.mission_id=$2 AND e.local_day=$4::date AND e.manifest_hash=$5
      AND e.local_day=(now() AT TIME ZONE 'America/New_York')::date
      AND e.status='frozen' AND e.approval_id IS NULL AND e.revision=$6
      AND prior.id=$7 AND prior.mission_id=$2 AND prior.revision=e.revision
      AND prior.approval_id=$8 AND prior.local_day=$9::date AND prior.local_day<e.local_day
      AND prior.status IN ('complete','expired') AND prior.manifest_hash=$10
      AND NOT EXISTS (SELECT 1 FROM acquisition_outbound_items i
        WHERE i.tenant_id='10' AND i.status IN ('attempted','uncertain'))`,
    [next.programId,mission.id,next.id,next.localDay,next.manifestHash,previous.payload.preparedArtifactRevision,
      old.id,previous.id,old.localDay,old.manifestHash]);
  const p = rows[0];
  need(rows.length === 1 && String(p.authorized_by) === String(actor)
    && p.scope_hash === hash(missionScope(mission)) && !p.policy.preparationOnly
    && Number.isFinite(+new Date(p.checked_at)) && !windowReason(p.policy,new Date(p.checked_at),true)
    && currentApproval(p,snapshot).id === previous.id, 'anchor_v3_prior_approval_changed');
  sourceOnly(p,snapshot,null,true);
  const entries = p.frozen;
  need(Array.isArray(entries) && entries.length > 0 && hash(entries) === next.manifestHash
    && hash(entries.map(r=>r.candidateId)) === hash(next.candidateIds)
    && new Set(next.candidateIds).size === entries.length
    && entries.length <= await limit(db,p,next.localDay), 'anchor_v3_frozen_day_changed');
  for (const entry of entries) {
    await module.exports.recheck(db,mission,entry,p.policy,new Date(p.checked_at));
  }
}
module.exports.currentApproval = currentApproval;
module.exports.assertNewDay = assertNewDay;
