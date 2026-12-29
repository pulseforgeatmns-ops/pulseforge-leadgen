'use strict';

// The proposed window is fixed. No flags, prices or candidate identifiers are
// inferred from a cron payload, and a plan returned by inspect() has no authority.
const { createHash } = require('node:crypto');
const { hash, error } = require('./scoutBoundedAcquisitionBudget');
const { GovernedOutboundStore, ownershipNameKey } = require('./governedOutboundStore');
const { classifyInventoryOwnership, OWNERSHIP_KINDS } = require('./outboundInventory');
const { resolveOfficialEnrichmentDomain, isObservedEmailProvenance } = require('../utils/canonicalEmailEligibility');
const { usableFacilityEmail } = require('../utils/contactRoleMatching');
const { companyRecipientReason } = require('../utils/governedContactEligibility');
const { buildEnrichmentEligibilitySql } = require('../utils/scoutEnrichmentEligibility');
const H = require('../utils/scoutUnenrichedQueueHygiene');
const Q = require('./acquisitionFacilityBuyerQualification');
const V = require('../utils/replenishmentVertical');
const budget = require('./anchorTriggerEventResearchBudget');
const { evaluateTargetingRationale, facilityBuyerRationaleFromRecord } = require('../utils/targetingRationaleGate');
const { loadPaigeEvidenceAuthority } = require('./paigeEvidenceAuthority');
const controls = Object.freeze({
  PF_DB_RUNTIME_ROLE: 'pulseforge_runtime', PF_DISABLE_BACKGROUND_WORKERS: '1', ANCHOR_RESEARCH_PROVIDERS_PAUSED: 'true',
  ANCHOR_MAX_OUTBOUND_CONTROL_ENABLED: 'false', ANCHOR_EMAIL_RECOVERY_MAINTENANCE: 'false',
  ANCHOR_GOVERNED_PREPARATION_ENABLED: 'false', ANCHOR_GOVERNED_OUTBOUND_ENABLED: 'false',
  ANCHOR_GOVERNED_OUTBOUND_SCHEDULER_ENABLED: 'false', GOVERNED_OUTBOUND_EXECUTION_CLOCK_ENABLED: 'false',
});
const limits = Object.freeze({ hunter: 1, prospeo: 0, bouncer: 1 });
const subjectKey = id => createHash('sha256').update(id).digest('hex').slice(0,16);
const digest = x => typeof x === 'string' && /^[a-f0-9]{64}$/.test(x);
const validSelection = (items, valid) => Array.isArray(items) && items.length >= 1 && items.length <= 5 &&
  items.every(valid) && new Set(items).size === items.length;
const ref = x => typeof x === 'string' && x.trim().length > 0;
function requireGate(ok, code) {
  if (!ok) throw error('scout_queue_' + code);
}
function exact(obj, keys) {
  return !!obj && typeof obj === 'object' && Object.keys(obj).sort().join(',') === keys.split(' ').sort().join(',');
}
function dates(start) {
  const d = new Date(start + 'T12:00:00Z');
  requireGate(/^\d{4}-\d\d-\d\d$/.test(start) && Number.isFinite(+d) &&
    d.toISOString().slice(0, 10) === start && d.getUTCDay() % 6 !== 0, 'start');
  const days = [];
  while (days.length < 5) {
    if (d.getUTCDay() % 6) days.push(d.toISOString().slice(0, 10));
    d.setUTCDate(d.getUTCDate() + 1);
  }
  return days;
}
function authority(env = process.env) {
  requireGate(env.SCOUT_P0_QUEUE_ENABLED === 'true' &&
    Object.entries(controls).every(([k,v]) => env[k] === v), 'controls');
  let a;
  try { a = JSON.parse(env.SCOUT_P0_QUEUE_AUTHORITY); } catch { throw error('scout_queue_authority'); }
  requireGate(exact(a,'tenantId release programId missionId binding start slots approvalRef internalHandoff prices') &&
    a.tenantId === '10' && a.release === env.RENDER_GIT_COMMIT && /^[0-9a-f]{40}$/.test(a.release) &&
    ref(a.programId) && ref(a.missionId) && digest(a.binding) && ref(a.approvalRef) &&
    a.internalHandoff === true && validSelection(a.slots,digest), 'authority');
  requireGate(exact(a.prices,'hunter bouncer'), 'prices');
  for (const quote of Object.values(a.prices)) {
    requireGate(exact(quote,'maxMicros reference verified verifiedAt validUntil') && quote.verified === true && ref(quote.reference) &&
      Number.isSafeInteger(quote.maxMicros) && quote.maxMicros > 0 && quote.maxMicros <= 200000 &&
      [quote.verifiedAt,quote.validUntil].every(t => typeof t === 'string' && /Z$/.test(t) &&
        Number.isFinite(Date.parse(t))) && Date.parse(quote.verifiedAt) < Date.parse(quote.validUntil), 'price');
  }
  return { ...a, days: dates(a.start), id: hash(a) };
}

// Use the database clock, including when the service restarts across DST.
async function windowAt(db, a) {
  const { rows: [r] } = await db.query(
    "SELECT t AS instant, to_char(t AT TIME ZONE 'America/New_York','YYYY-MM-DD HH24:MI') AS eastern FROM clock_timestamp() t");
  const [day, time] = r.eastern.split(' ');
  const index = a.days.indexOf(day);
  requireGate(index >= 0 && time >= '17:00' && time < '17:15', 'outside_window');
  for (const quote of Object.values(a.prices)) {
    requireGate(Date.parse(quote.verifiedAt) <= +r.instant && +r.instant < Date.parse(quote.validUntil), 'quote_expired');
  }
  return { index, day, slot: a.slots[index] ?? null };
}

async function binding(db,previousAuthority=null) {
  const store = new GovernedOutboundStore(db, '10');
  const program = await store.program();
  // A paused bootstrap may supply provenance only to intake and transition.
  // Scheduler, admission and planner calls always require a live shadow.
  const paused=program?.mode==='paused' && !!previousAuthority;
  requireGate((paused || program?.mode === 'shadow') && program.tenant_id === '10', 'program');
  const W=require('./scoutQueueWindow');
  if (!paused && program.policy?.scoutQueueOnly) {
    requireGate(!await W.closure(db,program),'closure');
  }
  const control = require('./maxOutboundControlLoop');
  const source = (await db.query(
    "SELECT id,objective,target_segment,status,payload FROM acquisition_missions WHERE tenant_id='10' AND id=$1",
    [program.source_mission_id])).rows[0];
  const cfg = (await db.query('SELECT service_area FROM clients WHERE id=10 AND active IS TRUE')).rows[0];
  requireGate(source && source.payload?.id === source.id && String(source?.payload?.tenantId) === '10' &&
    source.payload.structuredMission?.immutable === true && !source.payload.planCancelled &&
    !source.payload.researchOnly && !source.payload.structuredMission.researchOnly &&
    !source.payload.revokedAt && !source.payload.structuredMission.revokedAt &&
    !source.payload.structuredMission.triggerEventResearchBudget?.revokedAt &&
    !/^mission_anchor_facility_research_/.test(source.id) &&
    !/cancel|revok|paused|expired/i.test([source.status,source.payload.status].join(' ')) &&
    program.policy && cfg, 'mission');
  const scope = control.sourceScope(source);
  const segments = scope.eligibleSubsegments.length ? scope.eligibleSubsegments : [scope.segment];
  const verticals = segments.some(x => x === 'managed_facilities' || V.MISSION_SCOPED_FACILITIES_VERTICALS.includes(x))
    ? V.missionCompatibleVerticals({ missionSegments: segments }) : V.ENRICHABLE_SCOUT_VERTICALS;
  const mission = budget.resolveTriggerEventResearchBudgetAuthorization(source, { tenantId: '10' });
  const predecessorCycle = await require('./scoutQueueSuccessor').continuity(
    db,program,source,new Set(),paused ? previousAuthority : null);
  const keys = { tenantId:'10', programId:program.id, missionId:source.id,
    binding:hash([program.id, program.policy, program.policy_hash, program.scope_hash,
      program.authorized_at, program.authorized_by, source, cfg]) };
  return { store, program, source, cfg, verticals, mission, keys, scope, predecessorCycle,
    window:predecessorCycle ? program.policy.scoutWindow : undefined };
}
// The activation binding additionally commits to the ordered selection.
// Per-candidate admission continues to bind the underlying mission policy.
function cohortKeys(keys, slots) {
  return {...keys,binding:hash([keys.binding,slots])};
}
async function authorize(db, a) {
  requireGate(authority().id === a.id, 'changed');
  const state = await require('./anchorEmailRecovery').loadRecoveryState(db);
  requireGate(state.mode === 'legacy' && state.retired && state.retirement?.approvalRef, 'maintenance');
  const uncertainty = await require('./anchorEmailRecoveryIntegration').uncertaintyState(db,'10');
  requireGate(uncertainty?.blocking_uncertain === 0, 'containment');
  const ctx = await binding(db);
  const m = ctx.mission;
  if (ctx.predecessorCycle) {
    const {prices,budgetScope,receiptTypes}=require('./scoutQueueWindow');
    requireGate(Object.entries(prices).every(([k,v])=>a.prices[k].maxMicros===v), 'reviewed_limits');
    if (ctx.window) {
      const w=ctx.window;
      requireGate(a.start===w.start && a.release===w.release && hash(a.days)===hash(w.days) &&
        a.slots.length===w.reviews.length && !w.history.some(x=>x.authority===a.id) &&
        Object.values(a.prices).every(x=>Date.parse(x.validUntil)>=Date.parse(w.expiresAt)), 'window');
      const drift=await db.query(`SELECT 1 FROM api_usage_events WHERE tenant_id=10
        AND mission_id=$1 AND usage->>'budgetScope'=$2 AND usage->>'authority' IS DISTINCT FROM $3
        UNION ALL SELECT 1 FROM acquisition_outbound_events WHERE tenant_id='10'
        AND program_id=$4 AND event_type=ANY($5::text[]) AND payload->>'authority' IS DISTINCT FROM $3 LIMIT 1`,
      [ctx.source.id,budgetScope,a.id,ctx.program.id,receiptTypes]);
      requireGate(!drift.rowCount,'authority_changed');
      await require('./scoutQueueAdmission').operator(db,ctx.program.authorized_by,'manager');
    }
  }
  const raw = ctx.source.payload.structuredMission.triggerEventResearchBudget;
  requireGate(Object.entries(cohortKeys(ctx.keys,a.slots)).every(([k,v]) => a[k] === v) && m.ok &&
    raw.targetingHash === m.targetingHash && exact(raw.limits?.contactEnrichment, 'hunter prospeo bouncer') &&
    Object.entries(limits).every(([k,v]) => raw.limits.contactEnrichment[k] === v) &&
    Number.isFinite(raw.limits.cycleUsd) && m.limits.cycleUsd > 0 &&
    raw.limits.google_places?.text_search === 0 && raw.limits.google_places.place_details === 0 &&
    raw.limits.serpQueries === 0 &&
    (ctx.predecessorCycle || !await budget.shouldDeferContactEnrichment(db, m)), 'mission_authority');
  return ctx;
}

async function candidates(db, ctx, lockId = null) {
  const eligibility = buildEnrichmentEligibilitySql({verticals:'$1::text[]',retryInterval:"INTERVAL '168 hours'"});
  const rows = (await db.query("SELECT * FROM scout_unenriched WHERE client_id=10 AND source='max_buffer_replenishment' AND (" +
    eligibility + ")='eligible_now' " + (lockId ? 'AND id=$2 FOR UPDATE' : 'ORDER BY id'),
  lockId ? [ctx.verticals,lockId] : [ctx.verticals])).rows;
  const result = await db.query(`SELECT candidate_id, record_hash FROM acquisition_candidate_decisions
    WHERE tenant_id='10' AND candidate_id=ANY($1::text[]) AND disposition='pursue'
      AND record->'policyVersions' ? 'scoutQueueAdmission'`,[rows.map(x=>x.id)]);
  const admissions = new Map(result.rows.map(x=>[x.candidate_id,x.record_hash]));
  return rows.map(row => ({row,key:hash([hash(row),admissions.get(row.id) || null])}));
}

function preliminary(row, ctx) {
  row = require('./scoutQueueReview').qualificationRow(row,ctx);
  const domain = resolveOfficialEnrichmentDomain(row);
  const area = require('../scripts/promoteUnenriched').promotionServiceAreaMatch(row,ctx.cfg,ctx.source.payload);
  requireGate(domain && !H.permanentMissionMismatch(row,ctx.cfg,ctx.source.payload) && area !== null &&
    !H.deferPaidVerificationBeforeBouncer(row), 'preliminary');
  const evidence = H.extractQualificationEvidenceFromNotes(row.notes);
  requireGate(Q.hasSubstantiveBuyerEvidence(evidence,{company:row}) &&
    Q.hasSubstantiveBuyerEvidence(Q.normalizedEvidenceRows({ evidence }),{company:row}), 'preliminary');
  return { domain, evidence, area, qualificationRow:row };
}

async function qualify(db, ctx, row, contact) {
  preliminary(row,ctx);
  const admission = await require('./scoutQueueAdmission').readCurrent(db,ctx,row);
  const result = await evaluate(db,ctx,row,admission.evidence,contact);
  return {...result,slot:admission.slot,admissionId:admission.id};
}
async function evaluate(db, ctx, row, evidence, contact) {
  const {domain,area,qualificationRow} = preliminary(row,ctx);
  const id = String(row.id);
  const authority = await loadPaigeEvidenceAuthority(db,{tenantId:'10',candidateId:id,row:{evidence}});
  const scoped = require('./paigeGovernancePolicy').checkScopedEvidence({candidateId:id,evidence},
    {tenantId:'10',candidateId:id,...authority});
  requireGate(scoped.ok,scoped.code);
  requireGate(!['str_manager','realtor'].includes(row.vertical) && !require('./maxOutboundControlLoop').missionCandidateReason({
      ...row, company_name:row.company, company_location:row.location, service_area_match:area,
    },ctx.scope,'10'), 'admission');
  const { rationale } = facilityBuyerRationaleFromRecord({ evidence });
  const evaluation = Q.evaluateFacilityBuyerCandidate({candidateId:id,name:row.company,location:row.location,vertical:row.vertical,
    targetingAlignment:{facilityBuyer:true}, rationale, evidence}, {tenantId:'10', ...authority});
  requireGate(evaluation.eligible && evaluateTargetingRationale({...evaluation,tenantId:'10'},row).allowed, 'evidence_authority');
  await assertCleanIdentity(db,ctx,qualificationRow,contact);
  return { domain, evaluation, qualificationRow };
}

async function assertCleanIdentity(db,ctx,row,contact) {
  const id=String(row.id);
  const domain=resolveOfficialEnrichmentDomain(row);
  const entry = { company:row.company, domain, website:row.website_url, location:row.location,
    candidateId:id, queueId:id, email:contact?.email };
  const owner = await classifyInventoryOwnership(ctx.store,entry,{clientId:10,policy:ctx.program.policy});
  requireGate(owner.kind === OWNERSHIP_KINDS.CLEAR, 'ownership');
  requireGate(!await ctx.store.preContactSuppression(entry, { unenrichedQueue:true }), 'quarantine');
  if (contact) {
    requireGate(usableFacilityEmail(contact.email,domain) && isObservedEmailProvenance(contact.source?.join('+')) &&
      !companyRecipientReason(entry) && require('../utils/replenishmentPaidVerification')
        .replenishmentPaidVerificationGate(contact.email,{ clientId:10,scoutUnenrichedRecord:row }).allowed &&
      !await ctx.store.suppression(entry), 'contact');
    // An unverified CRM address can be unowned. Recovery only promotes new
    // contacts, so reject that collision before reserving verification.
    const existing = await db.query(
      'SELECT 1 FROM prospects WHERE client_id=10 AND lower(trim(email))=lower(trim($1::text)) LIMIT 1',
      [contact.email]);
    requireGate(existing.rowCount === 0, 'duplicate_contact');
  }
}

// Subject keys select a pre-approval proposal only. At execution the only
// acceptable inputs are the ordered, complete row + admission digests.
async function inspect(db, {subjects, approved} = {}) {
  const ctx = await binding(db);
  let rows = await candidates(db,ctx);
  if (subjects !== undefined) {
    requireGate(!approved && validSelection(subjects,x=>typeof x==='string' && /^[a-f0-9]{16}$/.test(x)), 'selection');
    rows = rows.filter(({row})=>subjects.includes(subjectKey(row.id)));
    requireGate(rows.length === subjects.length &&
      new Set(rows.map(({row})=>subjectKey(row.id))).size === subjects.length, 'selection');
  }
  if (approved !== undefined) {
    requireGate(validSelection(approved,digest),'manifest');
    rows = rows.filter(({key})=>approved.includes(key));
  }
  const day = ctx.predecessorCycle ? row=>require('./scoutQueueReview').cohortDay(row,ctx) : null;
  if (ctx.window) rows=rows.filter(x=>day(x.row)>0);
  if (day) {
    const rank = x => day(x.row) ?? 3;
    rows.sort((a,b)=>rank(a)-rank(b));
  }
  const slots = [], selectedRows = [], holds = {}, seen = new Set();
  let preliminaryPass = 0;
  for (const {row,key} of rows) {
    try {
      preliminary(row,ctx);
      preliminaryPass++;
      const contact = require('./scoutFacilityBuyerEvidenceCompletion').readPendingContactResolution(row.notes);
      const { domain, slot } = await qualify(db,ctx,row,contact);
      requireGate(slot === key, 'candidate_changed');
      const name = ownershipNameKey(row.company);
      requireGate(!seen.has(name) && !seen.has(domain), 'duplicate');
      seen.add(name); seen.add(domain);
      slots.push(key);
      selectedRows.push(row);
    } catch (e) {
      if (!e.code?.startsWith('scout_queue_')) throw e;
      if (e.code !== 'scout_queue_preliminary') holds[e.code] = (holds[e.code] || 0) + 1;
    }
  }
  // Selected rows are all-or-nothing. On the reviewed successor even an
  // unscoped preview must start with day one and preserve the reviewed order.
  const ordered = !day || selectedRows.every((row,i)=>
    day(row)===i+1 && (!subjects || subjects[i]===subjectKey(row.id)));
  const ready = ordered && (!ctx.window || slots.length===ctx.window.reviews.length) && slots.length > 0 && (!subjects || slots.length === subjects.length) &&
    (!approved || hash(slots) === hash(approved));
  const selected = slots.slice(0,5);
  const proposal = ready ? {...cohortKeys(ctx.keys,selected),slots:selected} : null;
  return { preliminaryPass, eligible:slots.length, holds, proposal };
}
module.exports = { assertCleanIdentity, controls, limits, requireGate, authority, windowAt, authorize, binding, candidates, preliminary, evaluate, qualify, inspect, dates, subjectKey };
