'use strict';

/**
 * MAX-P0-005 Package B / B1-01-R1 -- real-PostgreSQL compatibility of derived
 * child tasks with the unmodified Package A uniqueness predicate (F1/F9).
 * Disposable instance only; real Package A migrations; no memory substitutes.
 */

const { test, before, after } = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');

const { startDisposablePostgres } = require('./helpers/disposablePostgres');
const { createTrackedPostgresPool, closePostgresPool, closePostgresFixture } = require('./helpers/closePostgresPool');
const { createDurableExecutionOwnership } = require('../services/maxReliability/durableExecutionOwnership');
const objectives = require('../services/operatorObjectives');
const C = require('../packages/max/objectiveOrchestration/ObjectiveContract');
const P = require('../packages/max/objectiveOrchestration/ObjectivePlan');
const policy = require('../services/maxReliability/objectiveAdmissionAuthorization');

// Interventions are authorized and flag-gated by the store itself (R1-A): fixture-only positive policy and flags.
const ORIGINAL_AUTHORIZER = policy.authorizeObjectiveAdmission;
const SAVED_ENV = { a: process.env.MAX_AUTONOMOUS_OBJECTIVES, d: process.env.MAX_DURABLE_TASKS };
const actor = (tenantId) => ({ id: `operator-${tenantId}`, authorizedTenantId: tenantId });

const MIG = (f) => fs.readFileSync(path.join(__dirname, '../migrations', f), 'utf8');
const MIGRATIONS = ['2026-08-13-operator-objectives.sql', '2026-11-25-max-p0-003-reliability-core.sql',
  '2026-11-25-max-p0-004-durable-execution-ownership.sql', '2026-11-27-max-p0-005-package-a-contract-roots.sql',
  // The B2 preflight now fails loudly without these prerequisites (R1-C).
  '2026-08-16-specialist-delegation.sql', '2026-08-17-specialist-result-payload.sql', '2026-11-29-max-p0-005-package-b-durable-admission.sql', '2026-12-02-max-p0-005-package-c-graph-progression.sql', '2026-12-03-max-p0-005-package-c-corrections.sql'];
const ROOT_INDEX = 'max_durable_execution_tasks_one_objective_root';

let fixture; let pool; let tasks; let interventionPools = [];
before(async () => {
  const instance = await startDisposablePostgres('max-p0-005-b101r1-');
  pool = createTrackedPostgresPool({ connectionString: instance.connectionString, max: 8 });
  fixture = { instance, pool };
  for (const f of MIGRATIONS) await pool.query(MIG(f));
  tasks = createDurableExecutionOwnership(pool);
  process.env.MAX_AUTONOMOUS_OBJECTIVES = 'true'; process.env.MAX_DURABLE_TASKS = 'true';
  policy.authorizeObjectiveAdmission = async (p, candidate, tenantId) => (
    p && candidate && candidate.id && String(candidate.authorizedTenantId) === String(tenantId)
      ? { authorized: true, policy: 'isolated_postgres_objective_admission_fixture', actorId: String(candidate.id) } : { authorized: false });
});

test('B3-17 stale intervention is rejected after successful admission with no new durable side effects', async () => {
  const o = await objectives.createOperatorObjective({ tenantId: 'b2-stale', scope: 'operator', title: 'b2 stale', objectiveText: 'x' }, { pool });
  const root = (await tasks.accept(C.rootTaskInput({ tenantId: 'b2-stale', objective: o, contract: contract() }))).task;
  await pool.query(`INSERT INTO max_durable_execution_task_events(task_id, tenant_id, fence_epoch, event, detail)
    VALUES ($1, $2, $3, 'objective_plan_admitted', $4::jsonb)`,
  [root.id, 'b2-stale', root.fenceEpoch, JSON.stringify({ planIdentity: 'test-admitted-plan' })]);

  await assert.rejects(
    tasks.recordObjectiveIntervention({ tenantId: 'b2-stale', rootTaskId: root.id, reason: 'insufficient_context', interventionIdentity: 'stale-refusal', actor: actor('b2-stale') }),
    error => error.code === 'objective_plan_already_admitted'
  );

  const [interventions, children, admitted] = await Promise.all([
    pool.query(`SELECT count(*)::int AS n FROM max_durable_execution_task_events WHERE tenant_id=$1 AND task_id=$2 AND event='objective_intervention'`, ['b2-stale', root.id]),
    pool.query(`SELECT count(*)::int AS n FROM max_durable_execution_tasks WHERE tenant_id=$1 AND parent_task_id=$2`, ['b2-stale', root.id]),
    pool.query(`SELECT count(*)::int AS n FROM max_durable_execution_task_events WHERE tenant_id=$1 AND task_id=$2 AND event='objective_plan_admitted'`, ['b2-stale', root.id]),
  ]);
  assert.equal(interventions.rows[0].n, 0, 'stale refusal writes no intervention event');
  assert.equal(children.rows[0].n, 0, 'stale refusal creates no child tasks');
  assert.equal(admitted.rows[0].n, 1, 'stale refusal cannot alter the admitted plan');
});

test('B3-16 durable interventions replay, serialize, and leave no admission artifacts', async () => {
  const o = await objectives.createOperatorObjective({ tenantId: 'b2i', scope: 'operator', title: 'b2i', objectiveText: 'x' }, { pool });
  const root = (await tasks.accept(C.rootTaskInput({ tenantId: 'b2i', objective: o, contract: contract() }))).task;
  const aPool = createTrackedPostgresPool({ connectionString: fixture.instance.connectionString, max: 2 });
  const bPool = createTrackedPostgresPool({ connectionString: fixture.instance.connectionString, max: 2 });
  interventionPools.push(aPool, bPool);
  const a = createDurableExecutionOwnership(aPool);
  const b = createDurableExecutionOwnership(bPool);
  const input = { tenantId: 'b2i', rootTaskId: root.id, reason: 'insufficient_context', interventionIdentity: 'same', actor: actor('b2i') };
  const results = await Promise.all(Array.from({ length: 10 }, () => Promise.resolve().then(() => a.recordObjectiveIntervention(input))));
  assert.equal(results.filter(x => x.recorded).length, 1);
  assert.equal((await pool.query("SELECT count(*)::int AS n FROM max_durable_execution_task_events WHERE tenant_id='b2i' AND task_id=$1 AND event='objective_intervention'", [root.id])).rows[0].n, 1);
  assert.equal((await pool.query("SELECT count(*)::int AS n FROM max_durable_execution_tasks WHERE tenant_id='b2i' AND parent_task_id=$1", [root.id])).rows[0].n, 0);
  // contract().plan.maxReplans is 2, so refusal capacity is maxReplans + 1 = 3.
  for (let n = 1; n <= 2; n += 1) await b.recordObjectiveIntervention({ ...input, interventionIdentity: `distinct-${n}` });
  await assert.rejects(a.recordObjectiveIntervention({ ...input, interventionIdentity: 'over' }), e => e.code === 'planning_attempts_exhausted');
  await assert.rejects(a.recordObjectiveIntervention({ ...input, tenantId: 'other', actor: actor('other') }), e => e.code === 'durable_task_not_found');
});
after(async () => {
  policy.authorizeObjectiveAdmission = ORIGINAL_AUTHORIZER;
  for (const [k, v] of [['MAX_AUTONOMOUS_OBJECTIVES', SAVED_ENV.a], ['MAX_DURABLE_TASKS', SAVED_ENV.d]]) { if (v === undefined) delete process.env[k]; else process.env[k] = v; }
  let cleanupError;
  try {
    await Promise.all(interventionPools.map(pool => closePostgresPool(pool)));
  } catch (error) {
    cleanupError = error;
  }
  try {
    if (fixture) await closePostgresFixture(fixture.pool, fixture.instance);
  } catch (error) {
    if (cleanupError) throw new AggregateError([cleanupError, error], 'Intervention pools and fixture cleanup failed');
    throw error;
  }
  if (cleanupError) throw cleanupError;
});

const NOW = Date.now(); const HOUR = 3600 * 1000;
const contract = () => C.validateObjectiveContract({
  successPredicates: ['lead_list_ready', 'evidence_verified'], allowedSpecialists: ['scout'], allowedProviders: ['deterministic_fixture'],
  evidenceFreshnessMs: 60_000, deadlineAt: new Date(NOW + HOUR).toISOString(),
  plan: { maxSteps: 5, maxChildren: 5, maxReplans: 2, maxRetries: 4 }, budget: { caps: { usd: 1, calls: 10 } },
  wakeConditions: ['objective_accepted'],
  verification: { initialPollMs: 5000, maxPollMs: 60_000, maxAttempts: 3, backoffMultiplier: 2, deadlineAt: new Date(NOW + HOUR / 2).toISOString() },
  escalationPolicy: 'operator',
});

test('R1-F1 root, Scout children and the internal verification child coexist under the exact Package A root index', async () => {
  const o = await objectives.createOperatorObjective({ tenantId: 'b1', scope: 'operator', title: 'b1', objectiveText: 'Verify a safe result.' }, { pool });
  const c = contract();
  const root = (await tasks.accept(C.rootTaskInput({ tenantId: 'b1', objective: o, contract: c }))).task;
  const plan = P.buildScoutPlan({ tenantId: 'b1', objectiveId: o.id, contract: c, context: { evidenceRefs: ['a', 'b', 'c'], capturedAt: new Date(NOW - 1000).toISOString() }, now: NOW });
  const kids = P.deriveChildTaskInputs({ plan, contract: c, tenantId: 'b1', objectiveId: o.id, rootTaskId: root.id, now: Date.now() });
  assert.equal(kids.length, 3);
  const ids = {};
  for (const k of kids) {
    const r = await tasks.accept({ ...k, dependencyTaskIds: (k.dependencyRefs || []).map(d => ids[d.stepId]).filter(Boolean) });
    assert.equal(r.accepted, true, k.executionScope.stepId);
    ids[k.executionScope.stepId] = r.task.id;
  }
  const rows = (await pool.query('SELECT specialist, execution_scope->>\'role\' AS role, logical_key FROM max_durable_execution_tasks WHERE tenant_id=$1 AND objective_id=$2', ['b1', o.id])).rows;
  assert.equal(rows.length, 4);
  const rootShaped = rows.filter(r => r.specialist === 'max_objective' || r.role === 'root');
  assert.equal(rootShaped.length, 1, 'exactly one root-shaped row');
  assert.ok(rows.some(r => r.specialist === P.INTERNAL_VERIFIER_SPECIALIST && r.role === P.VERIFIER_SCOPE_ROLE));
  // Replay of any child is idempotent, never a conflict.
  const again = await tasks.accept({ ...kids[2], dependencyTaskIds: [ids.recommend] });
  assert.equal(again.replay, true);
});

test('R1-F1 the original representation (verifier as max_objective) still collides, proving the index is unchanged', async () => {
  const o = await objectives.createOperatorObjective({ tenantId: 'b2', scope: 'operator', title: 'b2', objectiveText: 'x' }, { pool });
  const c = contract();
  await tasks.accept(C.rootTaskInput({ tenantId: 'b2', objective: o, contract: c }));
  await assert.rejects(pool.query(`INSERT INTO max_durable_execution_tasks
    (id, tenant_id, objective_id, logical_key, input_fingerprint, specialist, execution_scope, immutable_input, state)
    VALUES (gen_random_uuid(), 'b2', $1, 'old-verifier', repeat('c',64), 'max_objective', '{"role":"step"}', '{}', 'queued')`, [o.id]),
  (e) => e.code === '23505' && e.constraint === ROOT_INDEX);
});

test('R1-F9 a child key can never equal a root key, including hostile objective ids (key-level)', async () => {
  const c = contract();
  for (const hostile of ['O', 'O:plan:r1:step', 'a:b:root', 'root']) {
    // Root key for the hostile id and the child key a naive format would produce.
    const rootKey = C.rootLogicalKey(hostile);
    for (const sid of ['observe', 'recommend', 'verify']) assert.notEqual(P.stepLogicalKey(hostile, 1, sid), rootKey);
  }
  assert.notEqual(C.rootLogicalKey('O:plan:r1:step'), P.stepLogicalKey('O', 1, 'root'));
  assert.ok(c);
});

/* ---- B1-01-R1 reconciliation: real-database negative controls and Package A invariants ---- */

const insert = (tenant, objective, key, specialist, scope = '{}') => pool.query(
  `INSERT INTO max_durable_execution_tasks (id, tenant_id, objective_id, logical_key, input_fingerprint, specialist, execution_scope, immutable_input, state)
   VALUES (gen_random_uuid(), $1, $2, $3, repeat('e',64), $4, $5, '{}', 'queued')`, [tenant, objective, key, specialist, scope]);
async function admitAll(tenantId, objective, c) {
  const root = (await tasks.accept(C.rootTaskInput({ tenantId, objective, contract: c }))).task;
  const plan = P.buildScoutPlan({ tenantId, objectiveId: objective.id, contract: c, context: { evidenceRefs: ['a'], capturedAt: new Date(Date.now() - 1000).toISOString() }, now: Date.now() });
  const ids = {}; const out = [];
  for (const k of P.deriveChildTaskInputs({ plan, contract: c, tenantId, objectiveId: objective.id, rootTaskId: root.id, now: Date.now() })) {
    const r = await tasks.accept({ ...k, dependencyTaskIds: k.dependencyRefs.map(d => ids[d.stepId]) });
    ids[k.executionScope.stepId] = r.task.id; out.push(r);
  }
  return { root, plan, kids: out };
}

test('R1-F1 Package A invariants survive children: second root refused, wake registers, migration re-runs, index valid', async () => {
  const c = contract();
  const o = await objectives.createOperatorObjective({ tenantId: 'b3', scope: 'operator', title: 'b3', objectiveText: 'x' }, { pool });
  const { root, kids } = await admitAll('b3', o, c);
  assert.deepEqual(kids.map(k => k.accepted), [true, true, true]);
  await assert.rejects(insert('b3', o.id, 'second-root', 'x', '{"kind":"objective_orchestration","role":"root"}'), (e) => e.code === '23505' && e.constraint === ROOT_INDEX);
  await assert.rejects(insert('b3', o.id, 'second-root-2', 'max_objective'), (e) => e.code === '23505' && e.constraint === ROOT_INDEX);
  const wake = C.wakeIdentity({ objectiveId: String(o.id), rootTaskId: String(root.id), reason: 'objective_accepted', version: c.version });
  assert.ok(await tasks.registerObjectiveWake({ tenantId: 'b3', taskId: root.id, wakeIdentity: wake, reason: 'objective_accepted' }));
  await pool.query(MIG(MIGRATIONS[3])); // preflight counts roots with children present; must not raise
  await pool.query(MIG(MIGRATIONS[3])); // and again: idempotent
  const idx = await pool.query('SELECT indisunique, indisvalid, indisready FROM pg_index WHERE indexrelid=to_regclass($1)', [ROOT_INDEX]);
  assert.deepEqual([idx.rows[0].indisunique, idx.rows[0].indisvalid, idx.rows[0].indisready], [true, true, true]);
  const rows = (await pool.query('SELECT specialist, execution_scope->>\'role\' AS role FROM max_durable_execution_tasks WHERE tenant_id=$1 AND objective_id=$2', ['b3', o.id])).rows;
  assert.equal(rows.filter(r => r.specialist === 'max_objective' || r.role === 'root').length, 1, 'only the root is root-classified');
});

test('R1-F9 the legacy key format collides under the real UNIQUE(tenant_id, logical_key); the new format coexists', async () => {
  const c = contract();
  const legacy = (id, step) => `objective:${id}:plan:r1:step:${step}`;
  assert.equal(legacy('A', 'root'), C.rootLogicalKey('A:plan:r1:step'));
  await insert('b4', 'A', legacy('A', 'root'), 'scout');
  await assert.rejects(insert('b4', 'A:plan:r1:step', C.rootLogicalKey('A:plan:r1:step'), 'max_objective', '{"kind":"objective_orchestration","role":"root"}'), (e) => e.code === '23505');
  // Reviewed format: the adversarial root and a full child set for each objective are accepted side by side.
  const A = await admitAll('b4b', { id: 'A' }, c);
  const E = await admitAll('b4b', { id: 'A:plan:r1:step' }, c);
  assert.ok(A.kids.every(k => k.accepted) && E.kids.every(k => k.accepted));
  const keys = (await pool.query('SELECT logical_key FROM max_durable_execution_tasks WHERE tenant_id=$1', ['b4b'])).rows.map(r => r.logical_key);
  assert.equal(keys.length, 8);
  assert.equal(new Set(keys).size, 8);
});

test('R1-F9 child replay is idempotent; a changed plan under the same keys is refused', async () => {
  const c = contract();
  const o = await objectives.createOperatorObjective({ tenantId: 'b5', scope: 'operator', title: 'b5', objectiveText: 'x' }, { pool });
  const { root, plan, kids } = await admitAll('b5', o, c);
  const ids = {}; for (const k of kids) ids[k.task.execution_scope ? k.task.execution_scope.stepId : k.task.executionScope.stepId] = k.task.id;
  for (const k of P.deriveChildTaskInputs({ plan, contract: c, tenantId: 'b5', objectiveId: o.id, rootTaskId: root.id, now: Date.now() })) {
    const r = await tasks.accept({ ...k, dependencyTaskIds: k.dependencyRefs.map(d => ids[d.stepId]) });
    assert.equal(r.replay, true);
    assert.equal(r.task.id, ids[k.executionScope.stepId]);
  }
  const other = P.buildScoutPlan({ tenantId: 'b5', objectiveId: o.id, contract: c, context: { evidenceRefs: ['different'], capturedAt: new Date(Date.now() - 500).toISOString() }, now: Date.now() });
  const changed = P.deriveChildTaskInputs({ plan: other, contract: c, tenantId: 'b5', objectiveId: o.id, rootTaskId: root.id, now: Date.now() })[0];
  await assert.rejects(tasks.accept(changed), (e) => e.code === 'durable_task_key_reused');
});
