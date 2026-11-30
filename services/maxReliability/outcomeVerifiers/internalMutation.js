'use strict';

/**
 * MAX-P0-005 Package D-B -- `internal_mutation`: did an internal change the specialist says it committed actually commit?
 *
 * The specialist's claim `{ mutation: { objectiveId, expect: { status?, currentPhase? } } }` only says WHERE to look. The tenant's
 * operator objective is re-read; every expected field must match exactly, and the row must have been committed after the objective
 * began. A mismatch contradicts the claim; a row that is not there (or not this tenant's) cannot establish it.
 */
const E = require('./evidence');

const KIND = 'internal_mutation';
const FIELDS = Object.freeze({ status: 'status', currentPhase: 'current_phase' });

async function verify(predicateId, requirement, shared) {
  const { ctx, window } = shared;
  const step = shared.stepFor(requirement.subjectStep);
  if (!step) return E.unverifiable(KIND, 'subject_step_missing');
  const row = (await ctx.read('family_task', { taskId: step.taskId }))[0];
  const m = row && row.result_ref && row.result_ref.mutation;
  if (!m || typeof m.objectiveId !== 'string' || !m.expect || typeof m.expect !== 'object') return E.unverifiable(KIND, 'claim_locator_missing');
  const keys = Object.keys(m.expect);
  if (!keys.length || keys.some((k) => !Object.prototype.hasOwnProperty.call(FIELDS, k) || typeof m.expect[k] !== 'string')) return E.unverifiable(KIND, 'claim_shape_invalid');
  // N2: the claim may only concern THIS family's own objective, not another objective of the same tenant.
  if (m.objectiveId !== String(ctx.objectiveId)) return E.unverifiable(KIND, 'target_not_family_objective');
  const seen = (await ctx.read('objective_state', { objectiveId: m.objectiveId }))[0];
  if (!seen || !E.sameTenant(seen.tenant_id, ctx.tenantId)) return E.unverifiable(KIND, 'target_not_found');
  const committedMs = E.toMs(seen.updated_at); const startedMs = E.toMs(window.startedAt);
  if (committedMs === null || startedMs === null) return E.unverifiable(KIND, 'commit_time_unreadable');
  if (committedMs < startedMs) return E.contradicted(KIND, 'change_predates_objective', [E.ref('objective', seen.id)]);
  if (keys.some((k) => seen[FIELDS[k]] !== m.expect[k])) return E.contradicted(KIND, 'committed_state_differs', [E.ref('objective', seen.id)]);
  return E.observation(KIND, 'verified', 'observed', [E.ref('objective', seen.id)]);
}

module.exports = { KIND, verify };
