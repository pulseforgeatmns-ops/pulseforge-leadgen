'use strict';

/**
 * MAX-P0-005 Package D-B -- `discovery_evidence`: did Scout discovery establish genuinely QUALIFIED and UNIQUE prospects?
 *
 * Counting persisted rows is not the question. A claimed prospect counts only if the tenant's own record, re-read now, is: real (not
 * fixture/synthetic), net-new to this objective (created after it began and not a business the tenant already knew), qualified by the
 * SAME gates that decide setter visibility (ICP score, service-area match, not do-not-contact, not terminal, no outreach hold),
 * reachable (email or phone), and carrying an established business identity. Rows sharing a business identity count once.
 * The specialist's own report is only a LOCATOR of claimed ids; it is never evidence.
 */
const E = require('./evidence');
const { passesSoftGate, isHardExcluded } = require('../../../utils/setterVisibility');

const KIND = 'discovery_evidence';
const MIN_QUALIFIED = 1;
const MAX_CLAIMED_IDS = 50;
const ID_RE = /^[A-Za-z0-9-]{1,40}$/;

/** Claimed prospect ids from a step report: `resultRef.prospectIds` and `prospect:<id>` evidence refs. */
function locate(step) {
  const ids = [];
  const rr = step.resultRef;
  if (rr && Array.isArray(rr.prospectIds)) for (const v of rr.prospectIds) ids.push(v);
  for (const r of Array.isArray(step.evidenceRefs) ? step.evidenceRefs : []) if (typeof r === 'string' && r.startsWith('prospect:')) ids.push(r.slice(9));
  const unique = [...new Set(ids.map((v) => (typeof v === 'number' ? String(v) : v)))];
  const valid = unique.every((v) => typeof v === 'string' && ID_RE.test(v));
  return { ids: unique, valid, synthetic: !!(rr && E.isSyntheticMarker(rr.provenance)) };
}

/**
 * Evaluate the claimed prospects of one reported step. Returns { observation, qualified } where `qualified` is the unique, net-new,
 * qualified set (used by the deliverable adapter). `shared` carries the reader and the memo so each step is read once per run.
 */
async function evaluateStep(shared, stepTask) {
  const memo = shared.memo.discovery || (shared.memo.discovery = new Map());
  if (memo.has(stepTask.taskId)) return memo.get(stepTask.taskId);
  const out = await evaluate(shared, stepTask);
  memo.set(stepTask.taskId, out);
  return out;
}

async function evaluate(shared, stepTask) {
  const { ctx, window } = shared;
  const fail = (o) => ({ observation: o, qualified: [] });
  const row = (await ctx.read('family_task', { taskId: stepTask.taskId }))[0];
  if (!row) return fail(E.unverifiable(KIND, 'step_not_in_family'));
  const reported = { resultRef: row.result_ref, evidenceRefs: row.evidence_refs };
  const loc = locate(reported);
  if (loc.synthetic) return fail(E.unverifiable(KIND, 'synthetic_evidence'));
  if (!loc.valid) return fail(E.unverifiable(KIND, 'locator_invalid'));
  if (!loc.ids.length) return fail(E.unverifiable(KIND, 'locator_missing'));
  if (loc.ids.length > MAX_CLAIMED_IDS) return fail(E.unverifiable(KIND, 'locator_too_large'));

  const rows = await ctx.read('scout_prospects', { ids: loc.ids.join(',') });
  if (rows.length >= 200) return fail(E.pending(KIND, 'evidence_truncated'));
  const found = rows.filter((r) => E.sameTenant(r.tenant, ctx.tenantId)); // the query is tenant-scoped; the row is checked again
  if (found.length !== rows.length) return fail(E.unverifiable(KIND, 'tenant_mismatch'));
  const missing = loc.ids.filter((id) => !found.some((r) => r.id === id));
  if (missing.length) return fail(E.contradicted(KIND, 'claimed_prospects_absent'));

  const startedMs = E.toMs(window.startedAt);
  // N1: the tenant record's own `is_synthetic` flag is authoritative; anything but an explicit `false` (including NULL) is not real evidence,
  // whatever source, provenance or do_not_contact say.
  const real = found.filter((r) => r.is_synthetic === false && !E.isSyntheticMarker(r.source));
  if (!real.length) return fail(E.unverifiable(KIND, 'synthetic_evidence'));
  // Freshness is per qualifying record, against the DATABASE clock. A missing bound/clock fails closed; a future-dated record fails the step
  // closed; a stale record is excluded (it never rides on another record's freshness) and, if that leaves the claim unsupported, the step is
  // pending `evidence_stale` (refreshable) rather than contradicted.
  const nowMs = E.toMs(real[0] && real[0].db_now); const bound = ctx.evidenceFreshnessMs;
  if (!Number.isSafeInteger(bound) || bound < 0 || nowMs === null) return fail(E.unverifiable(KIND, 'freshness_unavailable'));
  const seen = new Set(); const qualified = []; let staleExcluded = 0;
  for (const r of real.sort((a, b) => (a.id < b.id ? -1 : 1))) {
    const created = E.toMs(r.created_at);
    const score = E.toNum(r.icp_score);
    const gate = { status: r.status, do_not_contact: r.do_not_contact === true, ao_outreach_review_required: r.ao_outreach_review_required === true, icp_score: score === null ? 0 : score, service_area_match: r.service_area_match, client_id: r.tenant };
    if (created === null || startedMs === null || created < startedMs) continue; // not net-new to this objective
    if (r.previously_known === true) continue; // the tenant already knew this business
    if (r.review_held === true) continue; // tenant outreach review hold, including a held same-company sibling
    if (isHardExcluded(gate) || !passesSoftGate(gate)) continue; // same qualification authority as setter visibility
    if (!(r.email || r.phone)) continue; // unreachable
    if (!r.ident) continue; // no established business identity: cannot be shown unique
    if (created > nowMs) return fail(E.unverifiable(KIND, 'evidence_future_dated'));
    if (nowMs - created > bound) { staleExcluded += 1; continue; } // stale: never contributes, and never claims the business identity
    if (seen.has(r.ident)) continue; // duplicate of another claimed business
    seen.add(r.ident); qualified.push({ id: r.id, ident: r.ident });
  }
  const claimed = reported.resultRef && E.toNum(reported.resultRef.count);
  if (!qualified.length) return fail(staleExcluded ? E.pending(KIND, 'evidence_stale') : E.contradicted(KIND, 'no_qualified_unique_prospects', real.slice(0, 3).map((r) => E.ref('prospect', r.id))));
  if (claimed !== null && claimed !== undefined && claimed > qualified.length) {
    if (staleExcluded) return { observation: E.pending(KIND, 'evidence_stale'), qualified: [] };
    return { observation: E.contradicted(KIND, 'claimed_count_unsupported', qualified.slice(0, 5).map((q) => E.ref('prospect', q.id))), qualified };
  }
  if (qualified.length < MIN_QUALIFIED) return fail(E.pending(KIND, 'below_minimum'));
  return { observation: E.observation(KIND, 'verified', 'observed', qualified.slice(0, 8).map((q) => E.ref('prospect', q.id))), qualified };
}

/** Predicate adapter: the subject step is the effective step the catalog names. */
async function verify(predicateId, requirement, shared) {
  const step = shared.stepFor(requirement.subjectStep);
  if (!step) return E.unverifiable(KIND, 'subject_step_missing');
  return (await evaluateStep(shared, step)).observation;
}

module.exports = { KIND, MIN_QUALIFIED, MAX_CLAIMED_IDS, locate, evaluateStep, verify };
