'use strict';

/**
 * MAX-P0-005 Package G -- tenant-scoped, read-only objective status. Every statement is a SELECT (or a public read of the task store);
 * nothing here can write, claim, dispatch or change a flag-gated behavior, so it is available while every P0-005 flag is off.
 * The view is assembled from several reads, so it is taken twice around the root's own version and re-read once if the root moved.
 */
const { createDurableExecutionOwnership } = require('./durableExecutionOwnership');
const { projectObjectiveStatus } = require('../../packages/max/workspace/ObjectiveStatus');
const { toMicro } = require('../../packages/max/objectiveOrchestration/ObjectiveBudget');
const { INTERNAL_VERIFIER_SPECIALIST } = require('../../packages/max/objectiveOrchestration/ObjectivePlan');

const version = (root) => `${root.state}|${root.updated_at instanceof Date ? root.updated_at.toISOString() : String(root.updated_at)}|${root.fenceEpoch}`;

async function readOnce(pool, store, tenantId, rootTaskId) {
  const root = await store.get({ tenantId, taskId: rootTaskId });
  if (!root || !root.executionScope || root.executionScope.kind !== 'objective_orchestration' || root.executionScope.role !== 'root') return null;
  const contract = root.immutableInput && root.immutableInput.contract;
  if (!contract) return null;
  const progress = await store.getObjectiveProgress({ tenantId, rootTaskId });
  if (!progress) return null;
  const ids = progress.effectiveStepIds.map(String);
  const admitted = (await pool.query(`SELECT detail->>'planFingerprint' AS fp FROM max_durable_execution_task_events WHERE tenant_id=$1 AND task_id=$2 AND event='objective_plan_admitted' ORDER BY id LIMIT 1`, [tenantId, rootTaskId])).rows[0];
  const admittedFingerprint = admitted && admitted.fp ? admitted.fp : null;
  const rows = ids.length
    ? (await pool.query(`SELECT id::text AS id, state, execution_scope->>'role' AS role, execution_scope->>'kind' AS kind, specialist, parent_task_id::text AS parent,
         immutable_input->>'planFingerprint' AS plan_fp, escalation_reason, recovery_reason, cancellation_reason
         FROM max_durable_execution_tasks WHERE tenant_id=$1 AND parent_task_id=$2 AND id::text = ANY($3::text[])`, [tenantId, rootTaskId, ids])).rows
    : [];
  const byId = new Map(rows.map((r) => [r.id, r]));
  // Same predicate as the store's CANONICAL_VERIFIER_SQL: objective scope, verifier role, the internal verifier specialist, a child of this root, bound to the admitted plan.
  const canonical = (r) => !!r.role && r.role === 'verifier' && r.kind === 'objective_orchestration' && r.specialist === INTERNAL_VERIFIER_SPECIALIST
    && r.parent === String(rootTaskId) && !!admittedFingerprint && r.plan_fp === admittedFingerprint;
  const steps = progress.steps.map((s) => { const r = byId.get(String(s.taskId)) || {}; return { taskId: String(s.taskId), stepId: s.stepId, role: r.role || null, canonical: canonical(r), state: s.state, dependencies: s.dependencies,
    escalationReason: r.escalation_reason || null, recoveryReason: r.recovery_reason || null, cancellationReason: r.cancellation_reason || null }; });
  const verifier = steps.find((s) => s.role === 'verifier' && s.canonical === true);
  const verdict = verifier
    ? (await pool.query(`SELECT detail FROM max_durable_execution_task_events WHERE tenant_id=$1 AND task_id=$2 AND event='objective_verdict_applied' ORDER BY id DESC LIMIT 1`, [tenantId, verifier.taskId])).rows[0]
    : null;
  const corrections = Number((await pool.query('SELECT count(*)::int AS n FROM max_p005_objective_supersessions WHERE tenant_id=$1 AND root_task_id=$2', [tenantId, rootTaskId])).rows[0].n);
  const spent = await store.getObjectiveBudget({ tenantId, rootTaskId });
  const budget = {};
  for (const [dimension, cap] of Object.entries((contract.budget && contract.budget.caps) || {})) {
    const s = spent[dimension] || { settledMicro: '0', reservedMicro: '0' };
    budget[dimension] = { capMicro: String(toMicro(Number(cap))), settledMicro: s.settledMicro, reservedMicro: s.reservedMicro };
  }
  const control = await store.getObjectiveControl({ tenantId, rootTaskId });
  const clock = (await pool.query('SELECT clock_timestamp() AS now')).rows[0].now; const nowMs = clock instanceof Date ? clock.getTime() : Date.parse(clock);
  return { root, contract, progress, view: projectObjectiveStatus({
    root: { id: root.id, state: root.state, escalationReason: root.escalationReason || root.escalation_reason, recoveryReason: root.recoveryReason || root.recovery_reason },
    steps, budget, control, verdict: verdict ? verdict.detail : null, successPredicates: contract.successPredicates, corrections, nowMs, deadlineAt: contract.deadlineAt,
  }) };
}

/**
 * @returns {Promise<null | { status: object, pendingActions: object[], consistent: boolean, observedAt: string }>} null when the id is not an objective root of this tenant
 */
async function readObjectiveStatus(pool, { tenantId, rootTaskId } = {}) {
  const t = String(tenantId == null ? '' : tenantId).trim(); const r = String(rootTaskId == null ? '' : rootTaskId).trim();
  if (!t || !r) throw Object.assign(new Error('tenantId and rootTaskId are required.'), { code: 'objective_status_invalid' });
  const store = createDurableExecutionOwnership(pool);
  let consistent = false; let out = null;
  for (let attempt = 0; attempt < 2 && !consistent; attempt += 1) {
    const before = await store.get({ tenantId: t, taskId: r });
    out = await readOnce(pool, store, t, r);
    if (!out) return null;
    const after = await store.get({ tenantId: t, taskId: r });
    consistent = !!before && !!after && version(before) === version(after);
  }
  return { status: out.view, pendingActions: out.progress.pendingActions, consistent, observedAt: new Date().toISOString() };
}

module.exports = { readObjectiveStatus };
