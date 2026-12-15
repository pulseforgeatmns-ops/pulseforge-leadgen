'use strict';

/**
 * MAX-P0-005 Package G -- tenant-scoped, read-only objective status. A single PostgreSQL snapshot covers the graph,
 * verifier, control and budget. A research debit can commit without changing the root version.
 */
const { createDurableExecutionOwnership } = require('./durableExecutionOwnership');
const { projectObjectiveStatus } = require('../../packages/max/workspace/ObjectiveStatus');
const { toMicro } = require('../../packages/max/objectiveOrchestration/ObjectiveBudget');
const { rootLogicalKey, validateObjectiveContract } = require('../../packages/max/objectiveOrchestration/ObjectiveContract');
const { INTERNAL_VERIFIER_SPECIALIST } = require('../../packages/max/objectiveOrchestration/ObjectivePlan');
const { PREDICATES } = require('./researchObjectiveContract');
const research = require('./researchObjectiveBinding');

function validResearchBinding(root, contract) {
  try {
    if (!research.isRootId(root.id) || root.parentTaskId || root.specialist !== 'max_objective' ||
        !root.objectiveId || root.immutableInput?.objectiveId !== root.objectiveId ||
        root.logicalKey !== rootLogicalKey(root.objectiveId)) return false;
    const bound = validateObjectiveContract(contract, { allowExpired: true });
    return bound.allowedProviders.includes('google_places') && bound.allowedSpecialists.includes('scout') &&
      PREDICATES.every(predicate => bound.successPredicates.includes(predicate));
  } catch {
    return false;
  }
}

async function researchBudget(db, root, contract) {
  const caps = contract.budget?.caps;
  const budget = { usd: { capMicro: null }, calls: { capMicro: null } };
  function unavailable(reason) {
    return {
      usd: { ...budget.usd, unavailableReason: reason },
      calls: { ...budget.calls, unavailableReason: reason },
    };
  }
  try {
    budget.usd.capMicro = String(toMicro(caps?.usd));
    budget.calls.capMicro = String(toMicro(caps?.calls));
    if (caps.usd <= 0 || caps.calls <= 0) return unavailable('research_caps_invalid');
  } catch {
    return unavailable('research_caps_invalid');
  }
  if (!validResearchBinding(root, contract)) return unavailable('research_binding_invalid');
  let totals;
  try {
    totals = await research.objectiveDebitTotals(db, root.id, { checkIntegrity: true });
  } catch {
    return unavailable('research_ledger_unavailable');
  }
  if (totals?.invalid !== 0 || !Number.isSafeInteger(totals.calls) || totals.calls < 0 ||
      typeof totals.micros !== 'string' || !/^(0|[1-9][0-9]*)$/.test(totals.micros) ||
      (totals.micros === '0') !== (totals.calls === 0)) {
    return unavailable('research_debits_invalid');
  }
  budget.usd.debitedMicro = totals.micros;
  budget.calls.debitedMicro = String(BigInt(totals.calls) * 1_000_000n);
  return budget;
}

async function readBudget(db, store, root, contract) {
  const predicates = contract.successPredicates;
  // A partial research contract must never fall back to generic events.
  const anchor = root.tenantId === research.TENANT &&
    (!Array.isArray(predicates) || !predicates.length || PREDICATES.some(p => predicates.includes(p)));
  const caps = contract.budget?.caps;
  const dimensions = caps && typeof caps === 'object' && !Array.isArray(caps) ? Object.entries(caps) : [];
  const generic = dimensions
    .filter(([dimension]) => !anchor || (dimension !== 'usd' && dimension !== 'calls'));
  const budget = {};
  if (generic.length) {
    const spent = await store.getObjectiveBudget({ tenantId: root.tenantId, rootTaskId: root.id });
    for (const [dimension, cap] of generic) {
      const s = spent[dimension] || { settledMicro: '0', reservedMicro: '0' };
      budget[dimension] = { capMicro: String(toMicro(Number(cap))), settledMicro: s.settledMicro, reservedMicro: s.reservedMicro };
    }
  }
  if (anchor) Object.assign(budget, await researchBudget(db, root, contract));
  return budget;
}

async function readSnapshot(client, tenantId, taskId) {
  const store = createDurableExecutionOwnership(client);
  const root = await store.get({ tenantId, taskId });
  if (!root || !root.executionScope || root.executionScope.kind !== 'objective_orchestration' || root.executionScope.role !== 'root') return null;
  const contract = root.immutableInput?.contract || {};
  const rootTaskId = root.id;
  const progress = await store.getObjectiveProgress({ tenantId, rootTaskId });
  if (!progress) return null;
  const ids = progress.effectiveStepIds.map(String);
  const admitted = (await client.query(`SELECT detail->>'planFingerprint' AS fp FROM max_durable_execution_task_events WHERE tenant_id=$1 AND task_id=$2 AND event='objective_plan_admitted' ORDER BY id LIMIT 1`, [tenantId, rootTaskId])).rows[0];
  const admittedFingerprint = admitted && admitted.fp ? admitted.fp : null;
  const rows = ids.length
    ? (await client.query(`SELECT id::text AS id, state, execution_scope->>'role' AS role, execution_scope->>'kind' AS kind, specialist, parent_task_id::text AS parent,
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
    ? (await client.query(`SELECT detail FROM max_durable_execution_task_events WHERE tenant_id=$1 AND task_id=$2 AND event='objective_verdict_applied' ORDER BY id DESC LIMIT 1`, [tenantId, verifier.taskId])).rows[0]
    : null;
  const corrections = Number((await client.query('SELECT count(*)::int AS n FROM max_p005_objective_supersessions WHERE tenant_id=$1 AND root_task_id=$2', [tenantId, rootTaskId])).rows[0].n);
  const control = await store.getObjectiveControl({ tenantId, rootTaskId });
  const clock = (await client.query('SELECT transaction_timestamp() AS now')).rows[0].now;
  const nowMs = new Date(clock).getTime();
  // Read the ledger last so even a missing relation cannot abort an independent status or verifier read.
  const budget = await readBudget(client, store, root, contract);
  const status = projectObjectiveStatus({
    root: { id: root.id, state: root.state, escalationReason: root.escalationReason || root.escalation_reason, recoveryReason: root.recoveryReason || root.recovery_reason },
    steps, budget, control, verdict: verdict ? verdict.detail : null, successPredicates: contract.successPredicates, corrections, nowMs, deadlineAt: contract.deadlineAt,
  });
  return { status, pendingActions: progress.pendingActions, consistent: true, observedAt: new Date(nowMs).toISOString() };
}

/**
 * @returns {Promise<null | { status: object, pendingActions: object[], consistent: boolean, observedAt: string }>} null when the id is not an objective root of this tenant
 */
async function readObjectiveStatus(pool, { tenantId, rootTaskId } = {}) {
  const t = String(tenantId == null ? '' : tenantId).trim(); const r = String(rootTaskId == null ? '' : rootTaskId).trim();
  if (!t || !r) throw Object.assign(new Error('tenantId and rootTaskId are required.'), { code: 'objective_status_invalid' });
  const client = await pool.connect();
  // pg also emits an error on a checked-out client when a backend disconnects.
  let broken;
  const onError = (error) => { broken = error; };
  client.on('error', onError);
  try {
    await client.query('BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY');
    return await readSnapshot(client, t, r);
  } finally {
    try { await client.query('ROLLBACK'); } catch (error) { broken = error; }
    client.removeListener('error', onError);
    client.release(broken);
  }
}

module.exports = { readObjectiveStatus };
