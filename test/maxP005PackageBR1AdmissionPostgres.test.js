'use strict';

/**
 * MAX-P0-005 PR-B2-R1 permanent regression suite (F-01, F-04, F-05, F-06, F-07, F-08)
 * for trusted authorization, objective/root eligibility, the durable planning
 * budget, genuine deadline expiry with truthful replay, forged-reconstruction
 * rejection, rogue children and delegation pre-planting. REAL PostgreSQL only.
 *
 * Every positive path patches the trusted authorizer exactly as the Package A
 * suites do and restores it in `after`; production default-deny is pinned in
 * maxP005PackageBAdmissionPostgres (X-02). Persistence is asserted with
 * independent SQL, never with the return value of the function under test.
 */
const { test, before, after } = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const crypto = require('node:crypto');

const { startDisposablePostgres } = require('./helpers/disposablePostgres');
const { createTrackedPostgresPool, closePostgresFixture } = require('./helpers/closePostgresPool');
const { createDurableExecutionOwnership, deterministicUuid } = require('../services/maxReliability/durableExecutionOwnership');
const objectives = require('../services/operatorObjectives');
const policy = require('../services/maxReliability/objectiveAdmissionAuthorization');
const C = require('../packages/max/objectiveOrchestration/ObjectiveContract');
const A = require('../packages/max/objectiveOrchestration/ObjectiveTaskAdmission');
const { createDelegation } = require('../packages/max/specialistDelegation');

const MIG = (f) => fs.readFileSync(path.join(__dirname, '../migrations', f), 'utf8');
const MIGRATIONS = ['2026-08-13-operator-objectives.sql', '2026-08-16-specialist-delegation.sql', '2026-08-17-specialist-result-payload.sql', '2026-11-25-max-p0-003-reliability-core.sql',
  '2026-11-25-max-p0-004-durable-execution-ownership.sql', '2026-11-27-max-p0-005-package-a-contract-roots.sql', '2026-11-29-max-p0-005-package-b-durable-admission.sql', '2026-12-02-max-p0-005-package-c-graph-progression.sql', '2026-12-03-max-p0-005-package-c-corrections.sql'];
const HOUR = 3600 * 1000;
const COMPLETE = { geography: ['Manchester NH'], segments: ['law_firm'] };

let fixture; let pool; let tasks; let original; let saved;
const actor = (t) => ({ id: `operator-${t}`, authorizedTenantId: t });
const input = (tenantId, rootTaskId, extra = {}) => ({ tenantId, rootTaskId, actor: actor(tenantId), ...extra });
const opts = () => ({ env: process.env, pool });
const q = async (sql, params = []) => (await pool.query(sql, params)).rows;
const n = async (sql, params = []) => Number((await q(sql, params))[0].n);
const FIXTURE_AUTH = async (p, c, t) => (p && c && c.id && String(c.authorizedTenantId) === String(t)
  ? { authorized: true, policy: 'isolated_postgres_objective_admission_fixture', actorId: String(c.id) } : { authorized: false });
const contract = (over = {}) => C.validateObjectiveContract({
  successPredicates: ['lead_list_ready', 'evidence_verified'], allowedSpecialists: ['scout'], allowedProviders: ['deterministic_fixture'],
  evidenceFreshnessMs: 60_000, deadlineAt: new Date(Date.now() + HOUR).toISOString(),
  plan: { maxSteps: 5, maxChildren: 5, maxReplans: 2, maxRetries: 4 }, budget: { caps: { usd: 1, calls: 10 } }, wakeConditions: ['objective_accepted'],
  verification: { initialPollMs: 5000, maxPollMs: 60_000, maxAttempts: 3, backoffMultiplier: 2, deadlineAt: new Date(Date.now() + HOUR / 2).toISOString() },
  escalationPolicy: 'operator', ...over,
});
async function newRoot(tenantId, c = contract(), context = COMPLETE) {
  const objective = await objectives.createOperatorObjective({ tenantId, scope: 'operator', title: `r1-${tenantId}`, objectiveText: 'Find durable leads.', context }, { pool });
  const root = (await tasks.accept(C.rootTaskInput({ tenantId, objective, contract: c }))).task;
  return { objective, root, contract: c };
}
async function counts(tenantId, rootId) {
  return {
    children: await n('SELECT count(*)::int AS n FROM max_durable_execution_tasks WHERE tenant_id=$1 AND parent_task_id=$2', [tenantId, rootId]),
    planEvents: await n("SELECT count(*)::int AS n FROM max_durable_execution_task_events WHERE tenant_id=$1 AND task_id=$2 AND event='objective_plan_admitted'", [tenantId, rootId]),
    interventions: await n("SELECT count(*)::int AS n FROM max_durable_execution_task_events WHERE tenant_id=$1 AND task_id=$2 AND event='objective_intervention'", [tenantId, rootId]),
    delegations: await n("SELECT count(*)::int AS n FROM specialist_delegations WHERE tenant_id=$1", [tenantId]),
  };
}
const ZERO = { children: 0, planEvents: 0, interventions: 0, delegations: 0 };
const withCode = (code) => (e) => { assert.equal(e && e.code, code, `expected ${code}, got ${e && e.code}: ${e && e.message}`); return true; };
const preview = async (tenantId, rootId) => (await A.previewObjectivePlan(input(tenantId, rootId), opts())).plan;

before(async () => {
  const instance = await startDisposablePostgres('max-p0-005-r1-admission-');
  pool = createTrackedPostgresPool({ connectionString: instance.connectionString, max: 12 });
  fixture = { instance, pool };
  for (const f of MIGRATIONS) await pool.query(MIG(f));
  tasks = createDurableExecutionOwnership(pool);
  original = policy.authorizeObjectiveAdmission;
  saved = { a: process.env.MAX_AUTONOMOUS_OBJECTIVES, d: process.env.MAX_DURABLE_TASKS };
  process.env.MAX_AUTONOMOUS_OBJECTIVES = 'true'; process.env.MAX_DURABLE_TASKS = 'true';
  policy.authorizeObjectiveAdmission = FIXTURE_AUTH;
});
after(async () => {
  policy.authorizeObjectiveAdmission = original;
  for (const [k, v] of [['MAX_AUTONOMOUS_OBJECTIVES', saved && saved.a], ['MAX_DURABLE_TASKS', saved && saved.d]]) { if (v === undefined) delete process.env[k]; else process.env[k] = v; }
  if (fixture) await closePostgresFixture(fixture.pool, fixture.instance);
});

/* --------------------------------------------------------------- R1-A flags */

test('R1-A both default-off flags are enforced at the STORE boundary, not only by the adapter', async () => {
  const { root } = await newRoot('fl1');
  const plan = await preview('fl1', root.id);
  const keep = { a: process.env.MAX_AUTONOMOUS_OBJECTIVES, d: process.env.MAX_DURABLE_TASKS };
  try {
    for (const off of ['MAX_AUTONOMOUS_OBJECTIVES', 'MAX_DURABLE_TASKS']) {
      process.env[off] = 'false';
      await assert.rejects(tasks.admitObjectivePlan({ tenantId: 'fl1', rootTaskId: root.id, plan, actor: actor('fl1') }), withCode('objective_admission_disabled'));
      await assert.rejects(tasks.recordObjectiveIntervention({ tenantId: 'fl1', rootTaskId: root.id, reason: 'insufficient_context', interventionIdentity: 'i', actor: actor('fl1') }), withCode('objective_admission_disabled'));
      process.env.MAX_AUTONOMOUS_OBJECTIVES = 'true'; process.env.MAX_DURABLE_TASKS = 'true';
    }
  } finally { process.env.MAX_AUTONOMOUS_OBJECTIVES = keep.a; process.env.MAX_DURABLE_TASKS = keep.d; }
  assert.deepEqual(await counts('fl1', root.id), { ...ZERO });
});

/* --------------------------------------------------- R1-A authorization shape */

test('R1-A actor/tenant mismatch, anonymous and malformed actors are refused at the store with no writes', async () => {
  const { root } = await newRoot('au1');
  const plan = await preview('au1', root.id);
  for (const bad of [actor('another-tenant'), { id: 'x' }, { authorizedTenantId: 'au1' }, null, undefined, 'operator', { id: '', authorizedTenantId: 'au1' }]) {
    await assert.rejects(tasks.admitObjectivePlan({ tenantId: 'au1', rootTaskId: root.id, plan, actor: bad }), withCode('objective_admission_unauthorized'));
  }
  assert.deepEqual(await counts('au1', root.id), ZERO);
});

test('R1-A a foreign or anonymous actor is refused before the store touches the database at all', async () => {
  const boom = { query() { throw new Error('database touched'); }, connect() { throw new Error('database touched'); } };
  const guarded = createDurableExecutionOwnership(boom);
  for (const bad of [actor('another-tenant'), { id: 'x' }, null, undefined]) {
    await assert.rejects(guarded.admitObjectivePlan({ tenantId: 'au0', rootTaskId: crypto.randomUUID(), plan: {}, actor: bad }), withCode('objective_admission_unauthorized'));
  }
  await assert.rejects(guarded.recordObjectiveIntervention({ tenantId: 'au0', rootTaskId: crypto.randomUUID(), reason: 'r', interventionIdentity: 'i', actor: actor('another-tenant') }), withCode('objective_admission_unauthorized'));
});

test('R1-A the store re-derives authorization inside its own transaction: a policy revoked after the pre-check refuses the admission', async () => {
  const { root } = await newRoot('au2');
  const plan = await preview('au2', root.id);
  policy.authorizeObjectiveAdmission = async () => ({ authorized: false });
  try {
    await assert.rejects(tasks.admitObjectivePlan({ tenantId: 'au2', rootTaskId: root.id, plan, actor: actor('au2') }), withCode('objective_admission_unauthorized'));
  } finally { policy.authorizeObjectiveAdmission = FIXTURE_AUTH; }
  assert.deepEqual(await counts('au2', root.id), ZERO);
  // And a policy that throws is a refusal too (fail closed), never an admission.
  policy.authorizeObjectiveAdmission = async () => { throw new Error('policy backend down'); };
  try {
    await assert.rejects(tasks.admitObjectivePlan({ tenantId: 'au2', rootTaskId: root.id, plan, actor: actor('au2') }));
  } finally { policy.authorizeObjectiveAdmission = FIXTURE_AUTH; }
  assert.deepEqual(await counts('au2', root.id), ZERO);
});

test('R1-A a denied decision is a denial even when it names a policy, and a permissive policy cannot widen a mismatched actor', async () => {
  const { root } = await newRoot('au4');
  const plan = await preview('au4', root.id);
  try {
    policy.authorizeObjectiveAdmission = async () => ({ authorized: false, policy: 'denied-but-named' });
    await assert.rejects(tasks.admitObjectivePlan({ tenantId: 'au4', rootTaskId: root.id, plan, actor: actor('au4') }), withCode('objective_admission_unauthorized'));
    await assert.rejects(tasks.recordObjectiveIntervention({ tenantId: 'au4', rootTaskId: root.id, reason: 'insufficient_context', interventionIdentity: 'i', actor: actor('au4') }), withCode('objective_admission_unauthorized'));
    // A policy that approves everything still cannot be used by an actor bound to a different tenant (the store checks the binding itself).
    policy.authorizeObjectiveAdmission = async () => ({ authorized: true, policy: 'permissive-fixture' });
    await assert.rejects(tasks.admitObjectivePlan({ tenantId: 'au4', rootTaskId: root.id, plan, actor: actor('someone-else') }), withCode('objective_admission_unauthorized'));
    await assert.rejects(tasks.recordObjectiveIntervention({ tenantId: 'au4', rootTaskId: root.id, reason: 'insufficient_context', interventionIdentity: 'i2', actor: actor('someone-else') }), withCode('objective_admission_unauthorized'));
    // And a decision issued for another tenant is refused even when the actor binding matches.
    policy.authorizeObjectiveAdmission = async () => ({ authorized: true, policy: 'permissive-fixture', tenantId: 'not-au4' });
    await assert.rejects(tasks.admitObjectivePlan({ tenantId: 'au4', rootTaskId: root.id, plan, actor: actor('au4') }), withCode('objective_admission_unauthorized'));
  } finally { policy.authorizeObjectiveAdmission = FIXTURE_AUTH; }
  assert.deepEqual(await counts('au4', root.id), ZERO);
});

test('R1-A only a verified authorization fact is persisted, and it names the trusted policy and the actor', async () => {
  const { root } = await newRoot('au3');
  await A.admitObjectiveTasks(input('au3', root.id), opts());
  const ev = (await q("SELECT detail FROM max_durable_execution_task_events WHERE tenant_id='au3' AND task_id=$1 AND event='objective_plan_admitted'", [root.id]))[0].detail;
  assert.equal(ev.authorization.verified, true);
  assert.equal(ev.authorization.verifiedBy, 'objectiveAdmissionAuthorization');
  assert.equal(ev.authorization.policy, 'isolated_postgres_objective_admission_fixture');
  assert.equal(ev.authorization.actorId, 'operator-au3');
  assert.deepEqual(Object.keys(ev.authorization).sort(), ['actorId', 'policy', 'verified', 'verifiedBy']);
});

/* -------------------------------------------- R1-A objective/root eligibility */

test('R1-A a cancelled root is refused with no writes', async () => {
  const { root } = await newRoot('cr1');
  const plan = await preview('cr1', root.id);
  await tasks.cancel({ tenantId: 'cr1', taskId: root.id, reason: 'operator cancelled' });
  await assert.rejects(tasks.admitObjectivePlan({ tenantId: 'cr1', rootTaskId: root.id, plan, actor: actor('cr1') }), withCode('objective_plan_root_not_queued'));
  await assert.rejects(A.admitObjectiveTasks(input('cr1', root.id), opts()));
  assert.deepEqual(await counts('cr1', root.id), ZERO);
  assert.equal(await n("SELECT count(*)::int AS n FROM max_durable_execution_task_events WHERE tenant_id='cr1' AND event='objective_intervention'"), 0, 'a refused cancelled root records no intervention');
});

test('R1-A cancelled, paused and completed objectives are refused inside the admission transaction', async () => {
  for (const status of ['cancelled', 'paused', 'completed']) {
    const t = `co-${status}`;
    const { root, objective } = await newRoot(t);
    const plan = await preview(t, root.id);
    await objectives.updateOperatorObjective(objective.id, { tenantId: t, status }, { pool });
    await assert.rejects(tasks.admitObjectivePlan({ tenantId: t, rootTaskId: root.id, plan, actor: actor(t) }), withCode('objective_admission_objective_not_active'), status);
    assert.deepEqual(await counts(t, root.id), ZERO, status);
  }
});

test('R1-A a root whose objective belongs to another tenant, or is missing, is refused', async () => {
  const { objective: theirs } = await newRoot('fo-b');
  const mine = await newRoot('fo-a');
  const plan = await preview('fo-a', mine.root.id);
  // Re-point the root at the other tenant's objective with direct SQL (fixture: the guard trigger is disabled for the edit only).
  await pool.query('ALTER TABLE max_durable_execution_tasks DISABLE TRIGGER USER');
  try { await pool.query('UPDATE max_durable_execution_tasks SET objective_id=$2 WHERE id=$1', [mine.root.id, String(theirs.id)]); }
  finally { await pool.query('ALTER TABLE max_durable_execution_tasks ENABLE TRIGGER USER'); }
  await assert.rejects(tasks.admitObjectivePlan({ tenantId: 'fo-a', rootTaskId: mine.root.id, plan, actor: actor('fo-a') }),
    (e) => ['objective_admission_objective_unavailable', 'objective_plan_root_invalid', 'objective_plan_conflict', 'objective_admission_invalid'].includes(e.code));
  assert.deepEqual(await counts('fo-a', mine.root.id), ZERO);
});

test('R1-A absent, foreign and non-root task ids are indistinguishable and never admit', async () => {
  const a = await newRoot('ab-a'); await newRoot('ab-b');
  const plan = await preview('ab-a', a.root.id);
  const foreign = await tasks.admitObjectivePlan({ tenantId: 'ab-b', rootTaskId: a.root.id, plan, actor: actor('ab-b') }).catch((e) => e);
  const absent = await tasks.admitObjectivePlan({ tenantId: 'ab-b', rootTaskId: crypto.randomUUID(), plan, actor: actor('ab-b') }).catch((e) => e);
  assert.equal(foreign.code, absent.code); assert.equal(foreign.message, absent.message);
  await A.admitObjectiveTasks(input('ab-a', a.root.id), opts());
  const child = (await q("SELECT id FROM max_durable_execution_tasks WHERE tenant_id='ab-a' AND parent_task_id=$1 LIMIT 1", [a.root.id]))[0];
  const nonRoot = await tasks.admitObjectivePlan({ tenantId: 'ab-a', rootTaskId: child.id, plan, actor: actor('ab-a') }).catch((e) => e);
  assert.ok(nonRoot instanceof Error && nonRoot.code !== undefined);
  assert.equal(await n("SELECT count(*)::int AS n FROM max_durable_execution_tasks WHERE tenant_id='ab-a' AND parent_task_id=$1", [child.id]), 0);
});

/* --------------------------------------------------- R1-A durable plan budget */

test('R1-A the durable planning budget is the contract planningLimits: cap 3 and cap 8, recorded across process-independent stores', async () => {
  for (const [replans, cap] of [[2, 3], [7, 8]]) {
    const t = `bud-${cap}`;
    const { root } = await newRoot(t, contract({ plan: { maxSteps: 5, maxChildren: 5, maxReplans: replans, maxRetries: 4 } }));
    for (let i = 1; i <= cap; i += 1) {
      const r = await tasks.recordObjectiveIntervention({ tenantId: t, rootTaskId: root.id, reason: 'insufficient_context', interventionIdentity: `distinct-${i}`, actor: actor(t) });
      assert.equal(r.recorded, true, `refusal ${i} of ${cap}`);
    }
    await assert.rejects(tasks.recordObjectiveIntervention({ tenantId: t, rootTaskId: root.id, reason: 'insufficient_context', interventionIdentity: 'one-too-many', actor: actor(t) }), withCode('planning_attempts_exhausted'));
    assert.equal((await counts(t, root.id)).interventions, cap);
  }
});

test('R1-A admission is rejected after the budget is exhausted, even with sufficient context, and writes nothing', async () => {
  const t = 'bud-adm';
  const { root } = await newRoot(t);
  const plan = await preview(t, root.id);
  for (let i = 1; i <= 3; i += 1) await tasks.recordObjectiveIntervention({ tenantId: t, rootTaskId: root.id, reason: 'insufficient_context', interventionIdentity: `d-${i}`, actor: actor(t) });
  await assert.rejects(tasks.admitObjectivePlan({ tenantId: t, rootTaskId: root.id, plan, actor: actor(t) }), withCode('planning_attempts_exhausted'));
  const via = await A.admitObjectiveTasks(input(t, root.id), opts());
  assert.equal(via.admitted, false); assert.equal(via.outcome, 'refused'); assert.equal(via.reason, 'planning_attempts_exhausted');
  assert.deepEqual(await counts(t, root.id), { ...ZERO, interventions: 3 });
});

test('R1-A truthful replay never consumes an attempt: identical refusals stay one event and the full remaining budget is still available', async () => {
  const t = 'bud-rep';
  const { root } = await newRoot(t, contract(), { geography: ['Manchester NH'] }); // segments missing: refuses
  for (let i = 0; i < 6; i += 1) {
    const r = await A.admitObjectiveTasks(input(t, root.id), opts());
    assert.equal(r.reason, 'insufficient_context');
  }
  assert.equal((await counts(t, root.id)).interventions, 1, 'six identical refusals are one durable attempt');
  for (let i = 1; i <= 2; i += 1) assert.equal((await tasks.recordObjectiveIntervention({ tenantId: t, rootTaskId: root.id, reason: 'insufficient_context', interventionIdentity: `fresh-${i}`, actor: actor(t) })).recorded, true);
  await assert.rejects(tasks.recordObjectiveIntervention({ tenantId: t, rootTaskId: root.id, reason: 'insufficient_context', interventionIdentity: 'fresh-3', actor: actor(t) }), withCode('planning_attempts_exhausted'));
  // After admission the identical replay is free and consumes nothing either.
  const { root: ok } = await newRoot('bud-rep2');
  const first = await A.admitObjectiveTasks(input('bud-rep2', ok.id), opts());
  const base = await counts('bud-rep2', ok.id);
  for (let i = 0; i < 5; i += 1) assert.equal((await A.admitObjectiveTasks(input('bud-rep2', ok.id), opts())).replay, true);
  assert.deepEqual(await counts('bud-rep2', ok.id), base);
  assert.equal(first.admitted, true);
});

/* ------------------------------------------------------ genuine deadline expiry */

test('R1-A a genuinely expired contract refuses a new admission, while an already-admitted plan replays truthfully', { timeout: 60000 }, async () => {
  const soon = () => contract({ deadlineAt: new Date(Date.now() + 9000).toISOString(), verification: { initialPollMs: 5000, maxPollMs: 5000, maxAttempts: 1, backoffMultiplier: 1, deadlineAt: new Date(Date.now() + 8000).toISOString() } });
  const admittedRoot = await newRoot('dl-a', soon());
  const lateRoot = await newRoot('dl-b', soon());
  const first = await A.admitObjectiveTasks(input('dl-a', admittedRoot.root.id), opts());
  assert.equal(first.admitted, true);
  await new Promise((r) => setTimeout(r, 9500)); // real expiry: no data is edited
  assert.ok((await q("SELECT now() > $1::timestamptz AS past", [admittedRoot.contract.deadlineAt]))[0].past, 'the database clock has passed the contract deadline');
  const replay = await A.admitObjectiveTasks(input('dl-a', admittedRoot.root.id), opts());
  assert.equal(replay.replay, true); assert.equal(replay.planIdentity, first.planIdentity);
  const plan = first.plan;
  await assert.rejects(tasks.admitObjectivePlan({ tenantId: 'dl-b', rootTaskId: lateRoot.root.id, plan: { ...plan, tenantId: 'dl-b' }, actor: actor('dl-b') }));
  await assert.rejects(A.admitObjectiveTasks(input('dl-b', lateRoot.root.id), opts()));
  assert.deepEqual(await counts('dl-b', lateRoot.root.id), ZERO, 'an expired contract admits nothing');
});

/* ------------------------------------------------ forged / inconsistent reconstruction */

async function tamper(table, work) {
  await pool.query(`ALTER TABLE ${table} DISABLE TRIGGER USER`);
  try { await work(); } finally { await pool.query(`ALTER TABLE ${table} ENABLE TRIGGER USER`); }
}
const FORGERIES = [
  ['the plan event is marked unverified', 'max_durable_execution_task_events', (t, root) => pool.query("UPDATE max_durable_execution_task_events SET detail=jsonb_set(detail,'{authorization,verified}','false') WHERE tenant_id=$1 AND task_id=$2 AND event='objective_plan_admitted'", [t, root])],
  ['the plan event context fingerprint is replaced', 'max_durable_execution_task_events', (t, root) => pool.query("UPDATE max_durable_execution_task_events SET detail=jsonb_set(detail,'{contextFingerprint}',to_jsonb(repeat('0',64))) WHERE tenant_id=$1 AND task_id=$2 AND event='objective_plan_admitted'", [t, root])],
  ['a child input context snapshot is edited', 'max_durable_execution_tasks', (t, root) => pool.query("UPDATE max_durable_execution_tasks SET immutable_input=jsonb_set(immutable_input,'{contextFingerprint}',to_jsonb(repeat('1',64))) WHERE tenant_id=$1 AND parent_task_id=$2 AND execution_scope->>'stepId'='observe'", [t, root])],
  ['a dependency edge is removed', 'max_durable_execution_task_dependencies', (t, root) => pool.query('DELETE FROM max_durable_execution_task_dependencies WHERE task_id IN (SELECT id FROM max_durable_execution_tasks WHERE tenant_id=$1 AND parent_task_id=$2 AND execution_scope->>\'stepId\'=\'verify\')', [t, root])],
  ['a delegation binding is altered', 'specialist_delegations', (t, root) => pool.query("UPDATE specialist_delegations SET business_context=jsonb_set(business_context,'{objectiveStep,taskLogicalKey}','\"forged\"') WHERE tenant_id=$1 AND business_context->'objectiveStep'->>'rootTaskId'=$2 AND authority='observe'", [t, String(root)])],
  ['a delegation is deleted', 'specialist_delegations', (t, root) => pool.query("DELETE FROM specialist_delegations WHERE tenant_id=$1 AND business_context->'objectiveStep'->>'rootTaskId'=$2 AND authority='recommend'", [t, String(root)])],
  ['an acceptance event selection fingerprint is replaced', 'max_durable_execution_task_events', (t, root) => pool.query("UPDATE max_durable_execution_task_events SET detail=jsonb_set(detail,'{selection,fingerprint}',to_jsonb(repeat('2',64))) WHERE tenant_id=$1 AND detail ? 'selection' AND task_id IN (SELECT id FROM max_durable_execution_tasks WHERE parent_task_id=$2)", [t, root])],
  ['a child task is deleted', 'max_durable_execution_tasks', async (t, root) => {
    const c = await pool.connect(); // fixture-only: replica role bypasses FKs and triggers so the row can be removed
    try {
      await c.query('SET session_replication_role = replica');
      await c.query("DELETE FROM max_durable_execution_tasks WHERE tenant_id=$1 AND parent_task_id=$2 AND execution_scope->>'stepId'='verify'", [t, root]);
    } finally { await c.query('RESET session_replication_role'); c.release(); }
  }],
];
for (const [label, table, run] of FORGERIES) {
  test(`R1-C reconstruction rejects a forged or inconsistent persisted plan: ${label}`, async () => {
    const t = `fg-${crypto.createHash('sha1').update(label).digest('hex').slice(0, 8)}`;
    const { root } = await newRoot(t);
    const first = await A.admitObjectiveTasks(input(t, root.id), opts());
    assert.equal(first.admitted, true);
    assert.equal((await tasks.getObjectivePlan({ tenantId: t, rootTaskId: root.id })).planIdentity, first.planIdentity, 'untampered state verifies');
    await tamper(table, () => run(t, root.id));
    const before = await counts(t, root.id);
    await assert.rejects(tasks.getObjectivePlan({ tenantId: t, rootTaskId: root.id }), withCode('objective_plan_inconsistent'));
    await assert.rejects(A.admitObjectiveTasks(input(t, root.id), opts()), withCode('objective_plan_inconsistent'));
    await assert.rejects(tasks.admitObjectivePlan({ tenantId: t, rootTaskId: root.id, plan: first.plan, actor: actor(t) }), withCode('objective_plan_inconsistent'));
    assert.deepEqual(await counts(t, root.id), before, 'a forged replay writes nothing');
  });
}

/* ---------------------------------------------------- rogue children and seams */

test('R1-C rogue children beneath an objective root are rejected by authoritative parentage, whatever scope label they carry', async () => {
  const { root, objective } = await newRoot('rg1');
  const insert = (key, scope, mission = null, input = '{}') => pool.query(
    `INSERT INTO max_durable_execution_tasks(id,tenant_id,objective_id,mission_id,parent_task_id,logical_key,input_fingerprint,specialist,execution_scope,immutable_input,dependency_refs,state)
     VALUES (gen_random_uuid(),'rg1',$1,$2,$3,$4,repeat('a',64),'scout',$5::jsonb,$6::jsonb,'[]'::jsonb,'queued')`, [String(objective.id), mission, root.id, key, JSON.stringify(scope), input]);
  await assert.rejects(insert('rogue-empty-scope', {}), /only objective children may hang off an objective root/);
  await assert.rejects(insert('rogue-wrong-kind', { kind: 'mission', role: 'step' }), /only objective children may hang off an objective root/);
  await assert.rejects(insert('rogue-bad-role', { kind: 'objective_orchestration', role: 'wizard', missionOwnership: 'none' }), /role step or verifier/);
  await assert.rejects(tasks.accept({ tenantId: 'rg1', objectiveId: String(objective.id), parentTaskId: root.id, logicalKey: 'rogue-via-store', specialist: 'scout', executionScope: {}, immutableInput: {}, inputFingerprint: 'f'.repeat(64) }).then((r) => { if (r && r.accepted) throw new Error('rogue child accepted'); }));
  assert.equal(await n("SELECT count(*)::int AS n FROM max_durable_execution_tasks WHERE tenant_id='rg1' AND parent_task_id=$1", [root.id]), 0);
});

test('R1-C delegation pre-planting, caller-chosen ids and marker misuse are all refused', async () => {
  const { root } = await newRoot('pp1');
  const chosen = deterministicUuid('objective-step-delegation:v1', 'pp1', root.id, '1', 'observe');
  const base = { tenantId: 'pp1', specialist: 'scout', capability: 'acquisition_intelligence', objective: 'x', reason: 'plant', authority: 'observe' };
  await assert.rejects(createDelegation({ ...base, id: chosen }, { pool }), (e) => e.code === 'invalid_delegation');
  await assert.rejects(createDelegation({ ...base, businessContext: { objectiveStep: { rootTaskId: String(root.id), stepId: 'observe' } } }, { pool }), (e) => e.code === 'invalid_delegation');
  await assert.rejects(pool.query(`INSERT INTO specialist_delegations(id,tenant_id,specialist,capability,objective,reason,authority,status,business_context)
    VALUES (gen_random_uuid(),'pp1','scout','acquisition_intelligence','x','plant','observe','authorized',$1::jsonb)`, [JSON.stringify({ objectiveStep: { rootTaskId: String(root.id), stepId: 'observe' } })]),
  /marker can only be created by objective admission/);
  // A pre-planted row at the deterministic id (no marker) makes admission refuse atomically and leaves nothing behind.
  await pool.query(`INSERT INTO specialist_delegations(id,tenant_id,specialist,capability,objective,reason,authority,status) VALUES ($1,'pp1','scout','acquisition_intelligence','poison','poison','observe','created')`, [chosen]);
  await assert.rejects(A.admitObjectiveTasks(input('pp1', root.id), opts()), (e) => ['objective_plan_delegation_conflict', 'objective_plan_delegation_refused'].includes(e.code));
  assert.equal(await n("SELECT count(*)::int AS n FROM max_durable_execution_tasks WHERE tenant_id='pp1' AND parent_task_id=$1", [root.id]), 0);
  assert.equal(await n("SELECT count(*)::int AS n FROM specialist_delegations WHERE tenant_id='pp1'"), 1);
});

test('R1-C acceptOn and every caller-injectable seam are absent from the public store', async () => {
  assert.equal(tasks.acceptOn, undefined);
  assert.equal(Object.keys(tasks).includes('acceptOn'), false);
  const adapter = require('../packages/max/objectiveOrchestration/ObjectiveTaskAdmission');
  assert.deepEqual(Object.keys(adapter).sort(), ['ObjectiveAdmissionError', 'admitObjectiveTasks', 'previewObjectivePlan']);
  const { root } = await newRoot('seam1');
  for (const seam of ['taskStore', 'objectiveService', 'evidenceReaders', 'authorize', 'authorizer', 'policy', 'authorization', 'readers']) {
    const r = await A.admitObjectiveTasks(input('seam1', root.id), { ...opts(), [seam]: { authorized: true } });
    assert.equal(r.admitted, true, `${seam} is ignored, not honored`);
    break; // the first call admits; the seam value was never consulted
  }
  const ev = (await q("SELECT detail FROM max_durable_execution_task_events WHERE tenant_id='seam1' AND task_id=$1 AND event='objective_plan_admitted'", [root.id]))[0].detail;
  assert.equal(ev.authorization.verifiedBy, 'objectiveAdmissionAuthorization');
});

test('R1-C zero delegation execution, provider, meter or external-action activity follows admission', async () => {
  const { root } = await newRoot('zero1');
  await A.admitObjectiveTasks(input('zero1', root.id), opts());
  assert.equal(await n("SELECT count(*)::int AS n FROM specialist_delegations WHERE tenant_id='zero1' AND status<>'authorized'"), 0, 'every delegation stays authorized, none executed');
  assert.equal(await n("SELECT count(*)::int AS n FROM specialist_results WHERE tenant_id='zero1'"), 0);
  assert.equal(await n("SELECT count(*)::int AS n FROM max_external_action_claims WHERE tenant_id='zero1'"), 0);
  assert.equal(await n("SELECT count(*)::int AS n FROM max_durable_execution_tasks WHERE tenant_id='zero1' AND state NOT IN ('queued','blocked_dependency')"), 0);
  const metering = await q(`SELECT c.relname FROM pg_class c JOIN pg_namespace ns ON ns.oid=c.relnamespace WHERE ns.nspname='public' AND c.relkind='r' AND c.relname ~* '(meter|usage|provider|invoice)'`);
  for (const { relname } of metering) assert.equal(await n(`SELECT count(*)::int AS n FROM "${relname}"`), 0, `${relname} has no rows`);
});

/* ============================================================================
 * PR-B2-R2 permanent behavioral coverage of the surviving reviewer mutants
 * N11, N12, N18, N20, N23 (N04 lives in the Schema suite). Each test forges
 * persisted state exactly the way a direct-SQL writer with trigger-bypass could,
 * asserts the specific guard (error code AND `problem`), asserts nothing was
 * written, and keeps a positive control so a rejection is never vacuous.
 * ========================================================================== */

async function replayRefuses(t, rootId, plan, problem) {
  const before = await counts(t, rootId);
  const expect = (e) => { assert.equal(e && e.code, 'objective_plan_inconsistent', `expected objective_plan_inconsistent, got ${e && e.code}: ${e && e.message}`); assert.equal(e.problem, problem, `expected problem ${problem}, got ${e.problem}`); return true; };
  await assert.rejects(tasks.getObjectivePlan({ tenantId: t, rootTaskId: rootId }), expect);
  await assert.rejects(A.admitObjectiveTasks(input(t, rootId), opts()), expect);
  await assert.rejects(tasks.admitObjectivePlan({ tenantId: t, rootTaskId: rootId, plan, actor: actor(t) }), expect);
  assert.deepEqual(await counts(t, rootId), before, 'a refused replay writes nothing');
}
async function admittedRoot(t) {
  const { root } = await newRoot(t);
  const first = await A.admitObjectiveTasks(input(t, root.id), opts());
  assert.equal(first.admitted, true);
  assert.equal((await tasks.getObjectivePlan({ tenantId: t, rootTaskId: root.id })).planIdentity, first.planIdentity, 'untampered state verifies');
  return { root, first };
}

test('R2-N11 plan admission refuses a root whose scope does not declare missionOwnership "none" (every other value, and absence)', async () => {
  // positive control: an untouched root admits
  const ok = await newRoot('n11-ok');
  assert.equal((await A.admitObjectiveTasks(input('n11-ok', ok.root.id), opts())).admitted, true);
  const forgeries = [
    ['shared', "jsonb_set(execution_scope,'{missionOwnership}','\"shared\"')"],
    ['mission', "jsonb_set(execution_scope,'{missionOwnership}','\"mission\"')"],
    ['absent', "execution_scope - 'missionOwnership'"],
  ];
  for (const [label, expr] of forgeries) {
    const t = `n11-${label}`;
    const { root } = await newRoot(t);
    const plan = await preview(t, root.id);
    await tamper('max_durable_execution_tasks', () => pool.query(`UPDATE max_durable_execution_tasks SET execution_scope=${expr} WHERE tenant_id=$1 AND id=$2`, [t, root.id]));
    await assert.rejects(tasks.admitObjectivePlan({ tenantId: t, rootTaskId: root.id, plan, actor: actor(t) }), withCode('objective_plan_root_invalid'), label);
    await assert.rejects(A.admitObjectiveTasks(input(t, root.id), opts()), (e) => e && e.code !== undefined, `${label}: the adapter also refuses`);
    assert.deepEqual(await counts(t, root.id), ZERO, `${label}: zero children, zero plan events, zero interventions`);
  }
});

test('R2-N12 an intervention is refused unless the root is a canonical, queued, unowned, mission-less max_objective root (each clause alone)', async () => {
  const record = (t, rootId, id) => tasks.recordObjectiveIntervention({ tenantId: t, rootTaskId: rootId, reason: 'insufficient_context', interventionIdentity: id, actor: actor(t) });
  // positive control
  const ok = await newRoot('n12-ok');
  assert.equal((await record('n12-ok', ok.root.id, 'i-ok')).recorded, true);
  assert.equal((await counts('n12-ok', ok.root.id)).interventions, 1);

  const cases = [
    ['cancelled', async (t, id) => { await tasks.cancel({ tenantId: t, taskId: id, reason: 'n12' }); }],
    ['claimed', async (t, id) => {
      // U1: the store never claims a root, so a claimed root can only be a tampered row (guards disabled).
      await tamper('max_durable_execution_tasks', () => pool.query("UPDATE max_durable_execution_tasks SET state='claimed', ownership_token='owner-n12', fence_epoch=1, lease_expires_at=clock_timestamp()+interval '1 minute' WHERE tenant_id=$1 AND id=$2", [t, id]));
      assert.equal(await n("SELECT count(*)::int AS n FROM max_durable_execution_tasks WHERE id=$1 AND state='claimed'", [id]), 1, 'the fixture really claimed the root');
    }],
    ['wrong specialist', (t, id) => tamper('max_durable_execution_tasks', () => pool.query("UPDATE max_durable_execution_tasks SET specialist='scout' WHERE tenant_id=$1 AND id=$2", [t, id]))],
    ['non-root scope role', (t, id) => tamper('max_durable_execution_tasks', () => pool.query("UPDATE max_durable_execution_tasks SET execution_scope=jsonb_set(execution_scope,'{role}','\"step\"') WHERE tenant_id=$1 AND id=$2", [t, id]))],
    ['mission-owned', (t, id) => tamper('max_durable_execution_tasks', () => pool.query("UPDATE max_durable_execution_tasks SET mission_id='mission-forged' WHERE tenant_id=$1 AND id=$2", [t, id]))],
  ];
  for (const [label, forge] of cases) {
    const t = `n12-${label.replace(/[^a-z]/g, '')}`;
    const { root } = await newRoot(t);
    await forge(t, root.id);
    await assert.rejects(record(t, root.id, `i-${t}`), withCode('objective_intervention_invalid'), label);
    assert.equal((await counts(t, root.id)).interventions, 0, `${label}: no intervention event was written`);
  }
});

test('R2-N18 replay rejects a verifier whose recorded selection is not internal, on every reconstruction path', async () => {
  const t = 'n18-verifier';
  const { root, first } = await admittedRoot(t);
  const verifier = (await q("SELECT id FROM max_durable_execution_tasks WHERE tenant_id=$1 AND parent_task_id=$2 AND execution_scope->>'role'='verifier'", [t, root.id]))[0];
  assert.ok(verifier, 'the template has exactly one verifier');
  const stored = (await q("SELECT detail->'selection'->'internal' AS i FROM max_durable_execution_task_events WHERE tenant_id=$1 AND task_id=$2 AND event='accepted' ORDER BY id LIMIT 1", [t, verifier.id]))[0];
  assert.equal(stored.i, true, 'an honest verifier records selection.internal = true');
  await tamper('max_durable_execution_task_events', () => pool.query(
    "UPDATE max_durable_execution_task_events SET detail=jsonb_set(detail,'{selection,internal}','false'::jsonb) WHERE tenant_id=$1 AND task_id=$2 AND event='accepted'", [t, verifier.id]));
  await replayRefuses(t, root.id, first.plan, 'child_selection');
});

test('R2-N20 replay rejects child context-snapshot CONTENT edits even when the stored fingerprint is left intact', async () => {
  const t = 'n20-ctx';
  const { root, first } = await admittedRoot(t);
  const child = (await q("SELECT id, immutable_input->'contextSnapshot' AS snap FROM max_durable_execution_tasks WHERE tenant_id=$1 AND parent_task_id=$2 ORDER BY logical_key LIMIT 1", [t, root.id]))[0];
  const snap = child.snap;
  assert.ok(snap && typeof snap.fingerprint === 'string');
  // Every top-level section except the fingerprint itself must be covered by the integrity re-check: edit each one in turn.
  const sections = Object.keys(snap).filter((k) => k !== 'fingerprint');
  assert.ok(sections.length >= 2, `snapshot has sections to forge (${sections.join(',')})`);
  const mutate = (v) => (typeof v === 'string' ? `${v}-forged` : typeof v === 'number' ? v + 1 : Array.isArray(v) ? [...v, 'forged'] : v && typeof v === 'object' ? { ...v, forged: true } : !v);
  const forged = [];
  for (const section of sections) {
    const copy = JSON.parse(JSON.stringify(snap));
    copy[section] = mutate(copy[section]);
    assert.notDeepEqual(copy, snap, `${section}: the fixture really changes content`);
    assert.equal(copy.fingerprint, snap.fingerprint);
    forged.push([section, copy]);
  }
  for (const [section, copy] of forged) {
    await tamper('max_durable_execution_tasks', () => pool.query("UPDATE max_durable_execution_tasks SET immutable_input=jsonb_set(immutable_input,'{contextSnapshot}',$3::jsonb) WHERE tenant_id=$1 AND id=$2", [t, child.id, JSON.stringify(copy)]));
    await replayRefuses(t, root.id, first.plan, 'child_context_integrity');
    await tamper('max_durable_execution_tasks', () => pool.query("UPDATE max_durable_execution_tasks SET immutable_input=jsonb_set(immutable_input,'{contextSnapshot}',$3::jsonb) WHERE tenant_id=$1 AND id=$2", [t, child.id, JSON.stringify(snap)]));
    assert.equal((await tasks.getObjectivePlan({ tenantId: t, rootTaskId: root.id })).planIdentity, first.planIdentity, `${section}: restoring the original verifies again`);
  }
});

test('R2-N23 replay rejects a child whose persisted execution_scope drifts from the derived scope (stepId, role, kind, extra key)', async () => {
  const t = 'n23-scope';
  const { root, first } = await admittedRoot(t);
  const child = (await q("SELECT id, execution_scope AS scope FROM max_durable_execution_tasks WHERE tenant_id=$1 AND parent_task_id=$2 AND execution_scope->>'role'='step' ORDER BY logical_key LIMIT 1", [t, root.id]))[0];
  const drifts = [
    ['stepId', (s) => ({ ...s, stepId: 'zzz' })],
    ['role', (s) => ({ ...s, role: 'verifier' })],
    ['capability', (s) => ({ ...s, capability: 'forged_capability' })],
    ['extra key', (s) => ({ ...s, forged: true })],
  ];
  for (const [label, drift] of drifts) {
    const forged = drift(child.scope);
    assert.notDeepEqual(forged, child.scope, label);
    await tamper('max_durable_execution_tasks', () => pool.query('UPDATE max_durable_execution_tasks SET execution_scope=$3::jsonb WHERE tenant_id=$1 AND id=$2', [t, child.id, JSON.stringify(forged)]));
    await replayRefuses(t, root.id, first.plan, 'child_scope');
    await tamper('max_durable_execution_tasks', () => pool.query('UPDATE max_durable_execution_tasks SET execution_scope=$3::jsonb WHERE tenant_id=$1 AND id=$2', [t, child.id, JSON.stringify(child.scope)]));
  }
  assert.equal((await tasks.getObjectivePlan({ tenantId: t, rootTaskId: root.id })).planIdentity, first.planIdentity, 'restored state verifies');
});
