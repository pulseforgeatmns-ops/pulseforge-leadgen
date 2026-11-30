'use strict';

/**
 * MAX-P0-005 Package D-B -- `specialist_deliverable`: does a specialist's reported deliverable meet its declared contract AND agree with
 * the evidence? The verdict says the deliverable is well-formed and consistent with independently verified discovery, nothing more:
 * a self-reported "success" is never outcome proof.
 *
 * Scout `recommend` deliverable: { recommendations: [{ prospectId, rationale? }] } (1-50). Every recommended prospect must be in the
 * unique, net-new, qualified set the discovery adapter establishes from the effective `observe` step. Recommending anything else
 * contradicts the evidence.
 */
const E = require('./evidence');
const discovery = require('./discovery');

const KIND = 'specialist_deliverable';
const MAX_RECS = 50;
const ID_RE = /^[A-Za-z0-9-]{1,40}$/;

function shape(rr) {
  if (!rr || typeof rr !== 'object' || Array.isArray(rr)) return null;
  const recs = rr.recommendations;
  if (!Array.isArray(recs) || recs.length < 1 || recs.length > MAX_RECS) return null;
  const ids = [];
  for (const r of recs) {
    if (!r || typeof r !== 'object' || typeof r.prospectId !== 'string' || !ID_RE.test(r.prospectId)) return null;
    if (r.rationale !== undefined && (typeof r.rationale !== 'string' || r.rationale.length > 500)) return null;
    ids.push(r.prospectId);
  }
  return new Set(ids).size === ids.length ? ids : null;
}

async function verify(predicateId, requirement, shared) {
  const { ctx } = shared;
  const step = shared.stepFor(requirement.subjectStep);
  if (!step) return E.unverifiable(KIND, 'subject_step_missing');
  const row = (await ctx.read('family_task', { taskId: step.taskId }))[0];
  if (!row) return E.unverifiable(KIND, 'step_not_in_family');
  if (E.isSyntheticMarker(row.result_ref && row.result_ref.provenance)) return E.unverifiable(KIND, 'synthetic_evidence');
  const ids = shape(row.result_ref);
  if (!ids) return E.unverifiable(KIND, 'deliverable_schema_invalid');
  const upstream = shared.stepFor('observe');
  if (!upstream) return E.unverifiable(KIND, 'upstream_step_missing');
  const found = await discovery.evaluateStep(shared, upstream);
  if (found.observation.outcome === 'pending' || found.observation.outcome === 'unverifiable') return E.observation(KIND, found.observation.outcome, 'observed', [], found.observation.reasonCode);
  const allowed = new Set(found.qualified.map((q) => q.id));
  const outside = ids.filter((id) => !allowed.has(id));
  if (outside.length) return E.contradicted(KIND, 'recommendation_not_in_verified_set', [E.ref('task', step.taskId)]);
  return E.observation(KIND, 'verified', 'observed', [E.ref('task', step.taskId), ...ids.slice(0, 6).map((id) => E.ref('prospect', id))]);
}

module.exports = { KIND, MAX_RECS, shape, verify };
