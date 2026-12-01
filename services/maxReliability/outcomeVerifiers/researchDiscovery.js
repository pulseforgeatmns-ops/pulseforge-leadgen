'use strict';

/**
 * MAX-P0-006 -- `research_candidates_verified_10` (verification kind `discovery_evidence`): did this objective's research-only cycles retain enough GENUINELY NEW, UNIQUE, in-area
 * businesses of the tenant's target kinds? Re-read from the durable research ledger on every verification, so a count survives cycles,
 * UTC day boundaries and restarts and each business counts once (unique canonical domain and name key).
 *
 * MILESTONE SEMANTICS: 10 independently verified RESEARCH CANDIDATES is the FIRST discovery milestone. It is NOT "fully qualified prospects":
 * ICP scoring and reachability (decision-maker + contact) are the NEXT milestone and every existing qualification/outreach gate is untouched.
 * A research candidate is not outreach authorization: it reads no ICP score, reachability, hold, DNC or setter state and never
 * changes any of them. The specialist's report is only a hint of progress; nothing it says is evidence.
 */
const E = require('./evidence');
const { ANCHOR_FACILITY_TIERS } = require('../../../config/anchorFacilityTiers');
const { matchServiceAreaFromLocation } = require('../../../utils/serviceArea');

const KIND = 'discovery_evidence';
const PREDICATE = 'research_candidates_verified_10';
const RECOMMENDATION = 'research_discovery_milestone_recorded_10';
const PREDICATES = Object.freeze([PREDICATE, RECOMMENDATION]);
const TARGET = 10;
const norm = (v) => String(v || '').toLowerCase().trim();

/** The approved facility-buyer categories plus the approved sub-segments. Admission already scoped the retained row; this is an independent re-check. */
function targetVerticals() {
  const t = ANCHOR_FACILITY_TIERS || {};
  return new Set([...Object.keys(t.tierByCategory || {}), ...((t.scope && t.scope.eligibleSubsegments) || [])].map(norm));
}
const areas = (raw) => (Array.isArray(raw) ? raw : typeof raw === 'string' ? raw.replace(/^\{|\}$/g, '').split(',') : [])
  .map((a) => String(a).replace(/^"|"$/g, '').trim()).filter(Boolean);

/** Unique, net-new, in-area, target-vertical candidates. Pure, so tests can drive it with rows. */
function qualify(rows, { serviceArea, startedAt, verticals = targetVerticals() }) {
  const startedMs = E.toMs(startedAt); const seenDomain = new Set(); const seenName = new Set(); const qualified = [];
  if (startedMs === null) return qualified;
  for (const r of rows) {
    const found = E.toMs(r.discovered_at);
    if (found === null || found < startedMs) continue;
    if (r.previously_known !== false) continue; // already known to the tenant (NULL fails closed)
    if (!verticals.has(norm(r.vertical))) continue;
    if (!matchServiceAreaFromLocation(r.location, serviceArea)) continue;
    const d = norm(r.domain); const n = norm(r.name_key);
    if (!d || !n || seenDomain.has(d) || seenName.has(n)) continue;
    seenDomain.add(d); seenName.add(n); qualified.push(r);
  }
  return qualified;
}

async function progress(shared) {
  const { ctx, window } = shared;
  const rows = await ctx.read('research_candidates', {});
  if (rows.length >= 200) return { error: E.pending(KIND, 'evidence_truncated') };
  if (rows.some((r) => !E.sameTenant(r.tenant, ctx.tenantId))) return { error: E.unverifiable(KIND, 'tenant_mismatch') };
  const client = (await ctx.read('client_service_area', {}))[0];
  const serviceArea = client ? areas(client.service_area) : [];
  if (!serviceArea.length) return { error: E.unverifiable(KIND, 'service_area_unavailable') };
  return { qualified: qualify(rows, { serviceArea, startedAt: window.startedAt }), retained: rows.length };
}

async function verify(predicateId, requirement, shared) {
  if (predicateId === RECOMMENDATION) return verifyRecommendation(requirement, shared);
  const memo = shared.memo.research || (shared.memo.research = {});
  const p = memo.p || (memo.p = await progress(shared));
  if (p.error) return p.error;
  const refs = p.qualified.slice(0, 8).map((r) => E.ref('research_candidate', r.id));
  if (p.qualified.length >= TARGET) return E.observation(KIND, 'verified', 'observed', refs);
  // Below target is not a failure: the objective waits for its next research window. Only budget/deadline exhaustion ends it.
  return E.observation(KIND, 'pending', 'observed', refs, 'below_target');
}

/**
 * The plan's fixed `recommend` step. It may be recorded only once the research target is independently re-established from the ledger, and
 * its own report must be the well-formed research-ledger note (it carries no prospect ids and authorizes no outreach).
 */
async function verifyRecommendation(requirement, shared) {
  const step = shared.stepFor(requirement.subjectStep);
  if (!step) return E.unverifiable(KIND, 'subject_step_missing');
  const row = (await shared.ctx.read('family_task', { taskId: step.taskId }))[0];
  if (!row) return E.unverifiable(KIND, 'step_not_in_family');
  const rr = row.result_ref;
  if (!rr || E.isSyntheticMarker(rr.provenance) || rr.basis !== 'research_ledger' || !Array.isArray(rr.recommendations)) return E.unverifiable(KIND, 'deliverable_schema_invalid');
  return verify(PREDICATE, { ...requirement, subjectStep: 'observe' }, shared);
}

module.exports = { KIND, PREDICATE, RECOMMENDATION, PREDICATES, TARGET, qualify, verify, progress };
