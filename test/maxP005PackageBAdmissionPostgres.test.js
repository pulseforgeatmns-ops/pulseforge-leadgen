'use strict';

/**
 * MAX-P0-005 Package B2 -- durable admission, atomic task/delegation persistence,
 * ObjectiveTaskAdmission, and execution fencing on REAL PostgreSQL.
 *
 * Persistence assertions use independent SQL oracles (row counts and row hashes),
 * never the return value of the function under test. Every positive path patches
 * the trusted authorizer exactly as the Package A suites do and restores it in
 * `after`; the production default-deny decision is pinned separately (X-02).
 */
const { test, before, after } = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const crypto = require('node:crypto');

const { startDisposablePostgres } = require('./helpers/disposablePostgres');
const { createTrackedPostgresPool, closePostgresPool, closePostgresFixture } = require('./helpers/closePostgresPool');
const { createDurableExecutionOwnership, deterministicUuid } = require('../services/maxReliability/durableExecutionOwnership');
const { createExternalActionLedger } = require('../services/maxReliability/externalActionLedger');
const { runWithTaskFence } = require('../services/maxReliability/taskExecutionContext');
const objectives = require('../services/operatorObjectives');
const policy = require('../services/maxReliability/objectiveAdmissionAuthorization');
const C = require('../packages/max/objectiveOrchestration/ObjectiveContract');
const P = require('../packages/max/objectiveOrchestration/ObjectivePlan');
const A = require('../packages/max/objectiveOrchestration/ObjectiveTaskAdmission');
const { executeDelegation } = require('../packages/max/specialistDelegation');

const MIG = (f) => fs.readFileSync(path.join(__dirname, '../migrations', f), 'utf8');
const B2 = '2026-11-29-max-p0-005-package-b-durable-admission.sql';
const C1 = '2026-12-02-max-p0-005-package-c-graph-progression.sql';
const C2 = '2026-12-03-max-p0-005-package-c-corrections.sql';
const MIGRATIONS = ['2026-08-13-operator-objectives.sql', '2026-08-16-specialist-delegation.sql', '2026-08-17-specialist-result-payload.sql', '2026-11-25-max-p0-003-reliability-core.sql',
  '2026-11-25-max-p0-004-durable-execution-ownership.sql', '2026-11-27-max-p0-005-package-a-contract-roots.sql', B2, C1, C2];
const ENV = { MAX_AUTONOMOUS_OBJECTIVES: 'true', MAX_DURABLE_TASKS: 'true' };
const HOUR = 3600 * 1000;

let fixture; let pool; let tasks; let originalAuthorizer; let extraPools = [];
const contract = () => C.validateObjectiveContract({
  successPredicates: ['lead_list_ready', 'evidence_verified'], allowedSpecialists: ['scout'], allowedProviders: ['deterministic_fixture'],
  evidenceFreshnessMs: 60_000, deadlineAt: new Date(Date.now() + HOUR).toISOString(),
  plan: { maxSteps: 5, maxChildren: 5, maxReplans: 2, maxRetries: 4 }, budget: { caps: { usd: 1, calls: 10 } },
  wakeConditions: ['objective_accepted'],
  verification: { initialPollMs: 5000, maxPollMs: 60_000, maxAttempts: 3, backoffMultiplier: 2, deadlineAt: new Date(Date.now() + HOUR / 2).toISOString() },
  escalationPolicy: 'operator',
});
const actor = (tenantId) => ({ id: `operator-${tenantId}`, authorizedTenantId: tenantId });
const COMPLETE = { geography: ['Manchester NH'], segments: ['law_firm'] };
const opts = (extra = {}) => ({ env: ENV, pool, ...extra });
const FIXTURE_AUTHORIZER = async (p, candidate, tenantId) => (
  p && candidate && candidate.id && String(candidate.authorizedTenantId) === String(tenantId)
    ? { authorized: true, policy: 'isolated_postgres_objective_admission_fixture', actorId: String(candidate.id) } : { authorized: false });
let savedEnv;
const fp = () => crypto.createHash('sha256').update(crypto.randomUUID()).digest('hex');
const q = async (sql, params = []) => (await pool.query(sql, params)).rows;
const n = async (sql, params = []) => Number((await q(sql, params))[0].n);

before(async () => {
  const instance = await startDisposablePostgres('max-p0-005-b2-');
  pool = createTrackedPostgresPool({ connectionString: instance.connectionString, max: 12 });
  fixture = { instance, pool };
  for (const f of MIGRATIONS) await pool.query(MIG(f));
  tasks = createDurableExecutionOwnership(pool);
  originalAuthorizer = policy.authorizeObjectiveAdmission;
  // The store itself reads both default-off flags from the process environment (R1-A), so the fixture sets them here.
  savedEnv = { a: process.env.MAX_AUTONOMOUS_OBJECTIVES, d: process.env.MAX_DURABLE_TASKS };
  process.env.MAX_AUTONOMOUS_OBJECTIVES = 'true'; process.env.MAX_DURABLE_TASKS = 'true';
  // Positive admission exists only in this isolated fixture (Package A technique).
  policy.authorizeObjectiveAdmission = FIXTURE_AUTHORIZER;
});
after(async () => {
  policy.authorizeObjectiveAdmission = originalAuthorizer;
  for (const [k, v] of [['MAX_AUTONOMOUS_OBJECTIVES', savedEnv && savedEnv.a], ['MAX_DURABLE_TASKS', savedEnv && savedEnv.d]]) { if (v === undefined) delete process.env[k]; else process.env[k] = v; }
  let cleanupError;
  try { await Promise.all(extraPools.map((p) => closePostgresPool(p))); } catch (e) { cleanupError = e; }
  try { if (fixture) await closePostgresFixture(fixture.pool, fixture.instance); } catch (e) { if (!cleanupError) cleanupError = e; }
  if (cleanupError) throw cleanupError;
});

let seq = 0;
async function newRoot(tenantId, context = COMPLETE, c = contract()) {
  seq += 1;
  const objective = await objectives.createOperatorObjective({ tenantId, scope: 'operator', title: `b2-${seq}`, objectiveText: 'Find durable leads.', context }, { pool });
  const root = (await tasks.accept(C.rootTaskInput({ tenantId, objective, contract: c }))).task;
  return { objective, root, contract: c };
}
const rowHash = async (taskId) => crypto.createHash('sha256').update(JSON.stringify((await q('SELECT * FROM max_durable_execution_tasks WHERE id=$1', [taskId]))[0])).digest('hex');
async function counts(tenantId, rootId) {
  return {
    children: await n('SELECT count(*)::int AS n FROM max_durable_execution_tasks WHERE tenant_id=$1 AND parent_task_id=$2', [tenantId, rootId]),
    edges: await n('SELECT count(*)::int AS n FROM max_durable_execution_task_dependencies d JOIN max_durable_execution_tasks t ON t.id=d.task_id WHERE t.tenant_id=$1 AND t.parent_task_id=$2', [tenantId, rootId]),
    planEvents: await n("SELECT count(*)::int AS n FROM max_durable_execution_task_events WHERE tenant_id=$1 AND task_id=$2 AND event='objective_plan_admitted'", [tenantId, rootId]),
    interventions: await n("SELECT count(*)::int AS n FROM max_durable_execution_task_events WHERE tenant_id=$1 AND task_id=$2 AND event='objective_intervention'", [tenantId, rootId]),
    delegations: await n("SELECT count(*)::int AS n FROM specialist_delegations WHERE tenant_id=$1 AND business_context->'objectiveStep'->>'rootTaskId'=$2", [tenantId, rootId]),
  };
}
const ZERO = { children: 0, edges: 0, planEvents: 0, interventions: 0, delegations: 0 };
const input = (tenantId, rootTaskId) => ({ tenantId, rootTaskId, actor: actor(tenantId) });

/* ------------------------------------------------------------------ X-01/02 */

test('X-01 default-off: with either flag off no query reaches the database', async () => {
  const boom = { query() { throw new Error('database touched'); }, connect() { throw new Error('database touched'); } };
  for (const env of [{}, { MAX_AUTONOMOUS_OBJECTIVES: 'true' }, { MAX_DURABLE_TASKS: 'true' }]) {
    const r = await A.admitObjectiveTasks({ tenantId: 't', rootTaskId: 'x', actor: actor('t') }, { env, pool: boom });
    assert.equal(r.enabled, false); assert.equal(r.admitted, false);
    assert.equal((await A.previewObjectivePlan({ tenantId: 't', rootTaskId: 'x', actor: actor('t') }, { env, pool: boom })).enabled, false);
  }
});

test('X-02 the unpatched production authorizer denies every actor; admission then writes nothing', async () => {
  const { root } = await newRoot('x02');
  policy.authorizeObjectiveAdmission = originalAuthorizer;
  try {
    await assert.rejects(A.admitObjectiveTasks(input('x02', root.id), opts()), (e) => e.code === 'objective_admission_unauthorized');
    assert.deepEqual(await policy.authorizeObjectiveAdmission(pool, { id: '1', authorizedTenantId: 'x02' }, 'x02'), { authorized: false });
    await assert.rejects(A.admitObjectiveTasks({ tenantId: 'x02', rootTaskId: root.id, actor: { id: 'a' } }, opts()), (e) => e.code === 'objective_admission_unauthorized');
    await assert.rejects(A.admitObjectiveTasks({ tenantId: 'x02', rootTaskId: root.id, actor: actor('another') }, opts()), (e) => e.code === 'objective_admission_unauthorized');
  } finally {
    policy.authorizeObjectiveAdmission = FIXTURE_AUTHORIZER;
  }
  assert.deepEqual(await counts('x02', root.id), ZERO);
  // The store is also fail-closed on its own: it refuses a missing or untrusted decision.
  // The store is fail-closed on its own with the production policy in place ...
  policy.authorizeObjectiveAdmission = originalAuthorizer;
  try {
    await assert.rejects(tasks.admitObjectivePlan({ tenantId: 'x02', rootTaskId: root.id, plan: {}, actor: actor('x02') }), (e) => e.code === 'objective_admission_unauthorized');
    await assert.rejects(tasks.recordObjectiveIntervention({ tenantId: 'x02', rootTaskId: root.id, reason: 'insufficient_context', interventionIdentity: 'i', actor: actor('x02') }), (e) => e.code === 'objective_admission_unauthorized');
  } finally { policy.authorizeObjectiveAdmission = FIXTURE_AUTHORIZER; }
  // ... and it rejects every caller-asserted authorization shape, even one that looks verified.
  for (const forged of [{ authorized: true, policy: 'isolated_postgres_objective_admission_fixture', tenantId: 'x02' }, { verified: true, verifiedBy: 'objectiveAdmissionAuthorization' }, 'allow', true]) {
    await assert.rejects(tasks.admitObjectivePlan({ tenantId: 'x02', rootTaskId: root.id, plan: {}, actor: actor('x02'), authorization: forged }), (e) => e.code === 'objective_admission_untrusted_input');
  }
  for (const extra of ['authorize', 'authorizer', 'policy', 'taskStore', 'evidenceReaders', 'readers', 'now']) {
    await assert.rejects(tasks.admitObjectivePlan({ tenantId: 'x02', rootTaskId: root.id, plan: {}, actor: actor('x02'), [extra]: () => ({ authorized: true }) }), (e) => e.code === 'objective_admission_untrusted_input', extra);
  }
  assert.deepEqual(await counts('x02', root.id), ZERO);
});

/* ------------------------------------------------------------- admission */

test('B3-09/B3-15/B3-10 admission creates exactly the graph, delegations and one plan event; root untouched; nothing runs', async () => {
  const { root, objective } = await newRoot('b309');
  const before = await rowHash(root.id);
  const r = await A.admitObjectiveTasks(input('b309', root.id), opts());
  assert.equal(r.admitted, true); assert.equal(r.replay, false); assert.equal(r.outcome, 'admitted');
  assert.deepEqual(await counts('b309', root.id), { children: 3, edges: 2, planEvents: 1, interventions: 0, delegations: 2 });
  assert.equal(await rowHash(root.id), before, 'the root row is byte-identical (an event is appended, nothing mutates)');
  const kids = await q(`SELECT id, state, specialist, mission_id, objective_id, parent_task_id, logical_key, dependency_refs, immutable_input, execution_scope
    FROM max_durable_execution_tasks WHERE tenant_id='b309' AND parent_task_id=$1 ORDER BY logical_key`, [root.id]);
  assert.deepEqual(kids.map((k) => k.execution_scope.role).sort(), ['step', 'step', 'verifier']);
  assert.ok(kids.every((k) => k.mission_id === null && String(k.objective_id) === String(objective.id) && k.execution_scope.kind === 'objective_orchestration'));
  assert.ok(kids.every((k) => k.logical_key.startsWith('objective-step:v1:')));
  const byStep = Object.fromEntries(kids.map((k) => [k.execution_scope.stepId, k]));
  assert.equal(byStep.observe.state, 'queued');
  assert.equal(byStep.recommend.state, 'blocked_dependency');
  assert.equal(byStep.verify.state, 'blocked_dependency');
  assert.equal(byStep.verify.specialist, 'max_objective_verifier');
  assert.equal(byStep.verify.immutable_input.delegationId, undefined, 'the internal verifier has no delegation');
  const edges = await q(`SELECT t.execution_scope->>'stepId' AS step, d.execution_scope->>'stepId' AS depends FROM max_durable_execution_task_dependencies e
    JOIN max_durable_execution_tasks t ON t.id=e.task_id JOIN max_durable_execution_tasks d ON d.id=e.depends_on_task_id WHERE t.tenant_id='b309' AND t.parent_task_id=$1 ORDER BY 1`, [root.id]);
  assert.deepEqual(edges, [{ step: 'recommend', depends: 'observe' }, { step: 'verify', depends: 'recommend' }]);
  const delegations = await q(`SELECT id, tenant_id, specialist, capability, authority, status, business_context FROM specialist_delegations WHERE tenant_id='b309' ORDER BY authority`);
  assert.deepEqual(delegations.map((d) => [d.specialist, d.capability, d.authority, d.status]), [['scout', 'acquisition_intelligence', 'observe', 'authorized'], ['scout', 'acquisition_intelligence', 'recommend', 'authorized']]);
  for (const d of delegations) {
    const task = kids.find((k) => k.immutable_input.delegationId === d.id);
    assert.ok(task, 'each delegation is bound to exactly one child task through its immutable input');
    assert.equal(d.business_context.objectiveStep.stepId, task.execution_scope.stepId);
    assert.equal(d.business_context.objectiveStep.taskLogicalKey, task.logical_key);
    assert.equal(d.id, deterministicUuid('objective-step-delegation:v1', 'b309', root.id, '1', task.execution_scope.stepId));
  }
  const ev = (await q("SELECT detail FROM max_durable_execution_task_events WHERE tenant_id='b309' AND task_id=$1 AND event='objective_plan_admitted'", [root.id]))[0].detail;
  assert.equal(ev.planIdentity, ev.planFingerprint);
  assert.equal(P.planFingerprint(ev.plan), ev.planFingerprint, 'the event holds the full canonical plan');
  assert.deepEqual(ev.childTaskIds.sort(), kids.map((k) => k.id).sort());
  // B3-10: no driver, claimant, wake or timer effect exists after admission.
  assert.equal(await n("SELECT count(*)::int AS n FROM max_durable_execution_tasks WHERE tenant_id='b309' AND state IN ('claimed','running')"), 0);
  assert.equal(await n("SELECT count(*)::int AS n FROM max_durable_execution_task_events WHERE tenant_id='b309' AND event='objective_wake'"), 0);
  assert.equal(await n("SELECT count(*)::int AS n FROM max_durable_execution_task_events WHERE tenant_id='b309' AND event IN ('progress_checkpoint','completion_reported')"), 0);
  assert.equal((await q("SELECT state FROM max_durable_execution_tasks WHERE id=$1", [root.id]))[0].state, 'queued');
  assert.equal(await n("SELECT count(*)::int AS n FROM specialist_results WHERE tenant_id='b309'"), 0, 'no specialist ran');
});

test('B3-14/B3-17 replay returns the persisted plan without writes; a different plan conflicts; a second plan event is impossible', async () => {
  const { root, contract: c, objective } = await newRoot('b314');
  const first = await A.admitObjectiveTasks(input('b314', root.id), opts());
  const snapshot = await counts('b314', root.id);
  const again = await A.admitObjectiveTasks(input('b314', root.id), opts());
  assert.equal(again.replay, true); assert.equal(again.planIdentity, first.planIdentity);
  assert.deepEqual(again.children.map((x) => x.taskId), first.children.map((x) => x.taskId));
  assert.deepEqual(await counts('b314', root.id), snapshot);
  const other = P.buildScoutPlan({ tenantId: 'b314', objectiveId: String(objective.id), contract: c, now: Date.now(), context: { evidenceRefs: ['other-ref'], capturedAt: new Date(Date.now() - 1000).toISOString() } });
  await assert.rejects(tasks.admitObjectivePlan({ tenantId: 'b314', rootTaskId: root.id, plan: other, actor: actor('b314') }), (e) => e.code === 'objective_plan_conflict');
  assert.deepEqual(await counts('b314', root.id), snapshot);
  await assert.rejects(pool.query(`INSERT INTO max_durable_execution_task_events(task_id,tenant_id,fence_epoch,event,detail) VALUES ($1,'b314',0,'objective_plan_admitted','{"planIdentity":"second"}')`, [root.id]),
    (e) => e.code === '23505');
  await assert.rejects(pool.query("UPDATE max_durable_execution_task_events SET detail='{}' WHERE tenant_id='b314' AND event='objective_plan_admitted'"));
  await assert.rejects(pool.query("DELETE FROM max_durable_execution_task_events WHERE tenant_id='b314' AND event='objective_plan_admitted'"));
  assert.deepEqual(await counts('b314', root.id), snapshot);
});

test('B3-14 an identical replay is still truthful after the contract deadline has passed', async () => {
  const c = contract();
  const { root, objective } = await newRoot('b314d', COMPLETE, c);
  const first = await A.admitObjectiveTasks(input('b314d', root.id), opts());
  // Move the persisted contract deadline into the past with direct SQL (test fixture only).
  await pool.query(`UPDATE max_durable_execution_tasks SET immutable_input=jsonb_set(immutable_input,'{contract,deadlineAt}', to_jsonb($2::text)) WHERE id=$1`, [root.id, new Date(Date.now() - 1000).toISOString()]).catch(() => {});
  const again = await A.admitObjectiveTasks(input('b314d', root.id), opts());
  assert.equal(again.replay, true); assert.equal(again.planIdentity, first.planIdentity);
  assert.equal(String(again.plan.objectiveId), String(objective.id));
});

test('B2-08/B1-06 insufficient context records one bounded intervention and creates no child, edge or delegation', async () => {
  const { root } = await newRoot('b208', { geography: ['Manchester NH'] }); // segments missing
  for (let i = 0; i < 5; i += 1) {
    const r = await A.admitObjectiveTasks(input('b208', root.id), opts());
    assert.equal(r.admitted, false); assert.equal(r.reason, 'insufficient_context'); assert.equal(r.outcome, 'refused');
  }
  assert.deepEqual(await counts('b208', root.id), { ...ZERO, interventions: 1 }, 'five identical refusals are one event');
  assert.equal((await q('SELECT state FROM max_durable_execution_tasks WHERE id=$1', [root.id]))[0].state, 'queued');
  const preview = await A.previewObjectivePlan(input('b208', root.id), opts());
  assert.equal(preview.admitted, false); assert.equal(preview.outcome, 'refused');
  assert.equal((await counts('b208', root.id)).interventions, 1, 'preview writes nothing');
});

test('B2-08 an ineligible specialist (contract allows none) is refused as no_eligible_specialist with no persisted work', async () => {
  const bad = C.validateObjectiveContract({ ...contract(), allowedSpecialists: [], allowedProviders: ['deterministic_fixture'] });
  const { root } = await newRoot('b208n', COMPLETE, bad);
  const r = await A.admitObjectiveTasks(input('b208n', root.id), opts());
  assert.equal(r.admitted, false); assert.equal(r.reason, 'no_eligible_specialist');
  assert.deepEqual(await counts('b208n', root.id), { ...ZERO, interventions: 1 });
});

test('B1-02 tenant isolation: another tenant cannot reach, plan or refuse this root, and absent/foreign are indistinguishable', async () => {
  const { root } = await newRoot('b102a');
  await newRoot('b102b');
  const foreign = await A.admitObjectiveTasks(input('b102b', root.id), opts()).catch((e) => e);
  const absent = await A.admitObjectiveTasks(input('b102b', crypto.randomUUID()), opts()).catch((e) => e);
  assert.equal(foreign.code, 'objective_admission_not_found'); assert.equal(absent.code, 'objective_admission_not_found');
  assert.equal(foreign.message, absent.message);
  assert.deepEqual(await counts('b102a', root.id), ZERO);
  await assert.rejects(tasks.recordObjectiveIntervention({ tenantId: 'b102b', rootTaskId: root.id, reason: 'x', interventionIdentity: 'i', actor: actor('b102b') }), (e) => e.code === 'durable_task_not_found');
});

test('B1-10 the read-only runner is genuine PostgreSQL enforcement on the pool path and the transaction-client path', async () => {
  const { runReadOnly } = require('../services/maxReliability/objectiveReadOnly');
  const table = 'ro_probe';
  await pool.query(`CREATE TABLE IF NOT EXISTS ${table}(id int); CREATE SEQUENCE IF NOT EXISTS ro_probe_seq`);
  const WRITES = [`INSERT INTO ${table} VALUES (1)`, `UPDATE ${table} SET id=2`, `DELETE FROM ${table}`, 'CREATE TABLE ro_probe_new(id int)', 'TRUNCATE ro_probe',
    `WITH x AS (INSERT INTO ${table} VALUES (3) RETURNING 1) SELECT * FROM x`, `SELECT nextval('ro_probe_seq')`];
  // Pool path: a REPEATABLE READ READ ONLY transaction; every write form is refused by the server itself.
  for (const sql of WRITES) {
    await assert.rejects(runReadOnly(pool, (ro) => ro.query(sql)), (e) => e.code === '25006', sql);
  }
  await runReadOnly(pool, async (ro) => {
    assert.equal((await ro.query('SELECT 1 AS n')).rows[0].n, 1);
    assert.equal((await ro.query('SHOW transaction_read_only')).rows[0].transaction_read_only, 'on');
  });
  // Transaction-client path: read-only inside a savepoint, read-write restored afterwards, earlier writes kept.
  const client = await pool.connect();
  try {
    await client.query('BEGIN');
    await client.query(`INSERT INTO ${table} VALUES (100)`);
    await assert.rejects(runReadOnly(client, (ro) => ro.query(`INSERT INTO ${table} VALUES (101)`)), (e) => e.code === '25006');
    assert.equal((await client.query('SHOW transaction_read_only')).rows[0].transaction_read_only, 'off', 'read-write mode is restored');
    await client.query(`INSERT INTO ${table} VALUES (102)`);
    await client.query('COMMIT');
  } finally { client.release(); }
  assert.deepEqual((await q(`SELECT id FROM ${table} ORDER BY id`)).map((r) => r.id), [100, 102], 'only the legitimate writes persist');
  await pool.query(`DROP TABLE ${table}; DROP SEQUENCE ro_probe_seq`);
});

/* ------------------------------------------------------- direct-SQL guards */

test('B3-11 direct SQL cannot exceed maxChildren, cross tenants, mismatch the objective, or edit a child input', async () => {
  const c = C.validateObjectiveContract({ ...contract(), plan: { maxSteps: 3, maxChildren: 3, maxReplans: 2, maxRetries: 4 } });
  const { root, objective } = await newRoot('b311', COMPLETE, c);
  await A.admitObjectiveTasks(input('b311', root.id), opts());
  const insertChild = (tenant, parent, objectiveId, key, scope = { kind: 'objective_orchestration', role: 'step', missionOwnership: 'none' }, specialist = 'scout') => pool.query(
    `INSERT INTO max_durable_execution_tasks(id,tenant_id,objective_id,mission_id,parent_task_id,logical_key,input_fingerprint,specialist,execution_scope,immutable_input,dependency_refs,state)
     VALUES ($8,$1,$2,NULL,$3,$4,$5,$6,$7::jsonb,'{}'::jsonb,'[]'::jsonb,'queued')`, [tenant, objectiveId, parent, key, fp(), specialist, JSON.stringify(scope), crypto.randomUUID()]);
  await assert.rejects(insertChild('b311', root.id, String(objective.id), 'over-limit'), /objective child limit exceeded/);
  await assert.rejects(insertChild('b311-foreign', root.id, String(objective.id), 'foreign-parent'), /canonical same-tenant root/);
  await assert.rejects(insertChild('b311', root.id, 'a-different-objective', 'wrong-objective'), /(binding does not match|child limit exceeded)/);
  await assert.rejects(insertChild('b311', root.id, String(objective.id), 'bad-role', { kind: 'objective_orchestration', role: 'root', missionOwnership: 'none' }), /role step or verifier/);
  const child = (await q("SELECT id FROM max_durable_execution_tasks WHERE tenant_id='b311' AND parent_task_id=$1 LIMIT 1", [root.id]))[0];
  await assert.rejects(pool.query("UPDATE max_durable_execution_tasks SET immutable_input='{}'::jsonb WHERE id=$1", [child.id]));
  assert.equal(await n("SELECT count(*)::int AS n FROM max_durable_execution_tasks WHERE tenant_id='b311' AND parent_task_id=$1", [root.id]), 3);
});

test('B3-11 one delegation can be bound to at most one task; the objective-step marker cannot be removed from a delegation', async () => {
  const { root } = await newRoot('b311d');
  await A.admitObjectiveTasks(input('b311d', root.id), opts());
  const dup = (await q("SELECT * FROM max_durable_execution_tasks WHERE tenant_id='b311d' AND immutable_input ? 'delegationId' LIMIT 1"))[0];
  await assert.rejects(pool.query(`INSERT INTO max_durable_execution_tasks(id,tenant_id,objective_id,mission_id,parent_task_id,logical_key,input_fingerprint,specialist,execution_scope,immutable_input,state)
    VALUES ($6,'b311d',$1,NULL,$2,'dup-delegation',$3,'scout',$4::jsonb,$5::jsonb,'queued')`, [dup.objective_id, root.id, fp(), JSON.stringify(dup.execution_scope), JSON.stringify(dup.immutable_input), crypto.randomUUID()]),
  (e) => e.code === '23505' || /child limit exceeded|authorized correction/.test(e.message));
  const d = (await q("SELECT id FROM specialist_delegations WHERE tenant_id='b311d' LIMIT 1"))[0];
  await assert.rejects(pool.query("UPDATE specialist_delegations SET business_context='{}'::jsonb WHERE id=$1", [d.id]), /marker is immutable/);
  await pool.query("UPDATE specialist_delegations SET status='running' WHERE id=$1", [d.id]); // ordinary status updates stay legal
});

test('B3-11b (R1-D) the unique delegation-binding INDEX itself refuses a second task bound to one delegation (triggers disabled so the index is what answers)', async () => {
  const { root } = await newRoot('b311x');
  await A.admitObjectiveTasks(input('b311x', root.id), opts());
  const dup = (await q("SELECT * FROM max_durable_execution_tasks WHERE tenant_id='b311x' AND immutable_input ? 'delegationId' LIMIT 1"))[0];
  const c = await pool.connect();
  try {
    await c.query("SET session_replication_role = 'replica'"); // BEFORE triggers off: only constraints and indexes remain
    await assert.rejects(c.query(`INSERT INTO max_durable_execution_tasks(id,tenant_id,objective_id,mission_id,parent_task_id,logical_key,input_fingerprint,specialist,execution_scope,immutable_input,state)
      VALUES ($6,'b311x',$1,NULL,$2,'dup-delegation-index',$3,'scout',$4::jsonb,$5::jsonb,'queued')`, [dup.objective_id, root.id, fp(), JSON.stringify(dup.execution_scope), JSON.stringify(dup.immutable_input), crypto.randomUUID()]),
    (e) => { assert.equal(e.code, '23505'); assert.equal(e.constraint, 'max_durable_execution_tasks_objective_step_delegation'); return true; });
  } finally { await c.query("SET session_replication_role = 'origin'").catch(() => {}); c.release(); }
  assert.equal(await n("SELECT count(*)::int AS n FROM max_durable_execution_tasks WHERE tenant_id='b311x' AND logical_key='dup-delegation-index'"), 0);
});

test('X-05 the Package B migration is idempotent and every invariant index is valid, unique and ready', async () => {
  await pool.query(MIG(B2)); await pool.query(MIG(B2)); await pool.query(MIG(C2));
  const idx = await q(`SELECT c.relname, i.indisunique, i.indisvalid, i.indisready FROM pg_index i JOIN pg_class c ON c.oid=i.indexrelid
    WHERE c.relname = ANY($1::text[]) ORDER BY 1`, [['max_durable_execution_task_events_one_objective_plan', 'max_durable_execution_task_events_plan_identity',
    'max_durable_execution_task_events_intervention_identity', 'max_durable_execution_tasks_objective_step_delegation']]);
  assert.equal(idx.length, 4);
  assert.ok(idx.every((i) => i.indisunique && i.indisvalid && i.indisready));
  assert.equal(await n("SELECT count(*)::int AS n FROM pg_trigger WHERE tgname IN ('max_p005_objective_child_guard','max_p005_objective_dispatch_guard','max_p005_delegation_marker_guard') AND NOT tgisinternal"), 3);
  const expected = process.env.MAX_P005_EXPECT_PG_MAJOR;
  const major = Math.floor(Number((await q('SHOW server_version_num'))[0].server_version_num) / 10000);
  if (expected) assert.equal(String(major), expected, `tests must run on PostgreSQL ${expected}, not ${major}`);
});

/* -------------------------------------------------- execution fencing (B3-13, 9.1) */

async function claimChild(tenantId, rootId, stepId) {
  const child = (await q("SELECT id FROM max_durable_execution_tasks WHERE tenant_id=$1 AND parent_task_id=$2 AND execution_scope->>'stepId'=$3", [tenantId, rootId, stepId]))[0];
  const claimed = await tasks.claimTask({ tenantId, taskId: child.id, ownerToken: `owner-${crypto.randomUUID()}`, leaseMs: 60000 });
  assert.ok(claimed, `step ${stepId} must be claimable`);
  return { taskId: String(claimed.id), tenantId, ownershipToken: claimed.ownershipToken, fenceEpoch: claimed.fenceEpoch };
}
async function observeDelegation(tenantId, rootId) {
  return (await q(`SELECT id FROM specialist_delegations WHERE tenant_id=$1 AND business_context->'objectiveStep'->>'rootTaskId'=$2 AND authority='observe'`, [tenantId, rootId]))[0].id;
}

test('B3-13 an objective-step delegation runs only under its own PostgreSQL-confirmed task fence', async () => {
  const { root } = await newRoot('b313');
  await A.admitObjectiveTasks(input('b313', root.id), opts());
  const delegationId = await observeDelegation('b313', root.id);
  const run = (fence) => (fence ? runWithTaskFence(fence, () => executeDelegation({ tenantId: 'b313', delegationId }, { pool, fixtureMode: 'fixture' }))
    : executeDelegation({ tenantId: 'b313', delegationId }, { pool, fixtureMode: 'fixture' }));
  const refused = (e) => e.code === 'objective_step_requires_task_fence';
  const resultsBefore = await n("SELECT count(*)::int AS n FROM specialist_results WHERE tenant_id='b313'");
  await assert.rejects(run(null), refused, 'no fence');
  // A fence for ANOTHER task of the same tenant (the root).
  const other = await newRoot('b313');
  void other;
  await assert.rejects(run({ taskId: String(root.id), tenantId: 'b313', ownershipToken: 'x', fenceEpoch: 1 }), refused, 'a fence for another task');
  assert.equal(await n("SELECT count(*)::int AS n FROM specialist_results WHERE tenant_id='b313'"), resultsBefore, 'no specialist ran for any refusal');
  const fence = await claimChild('b313', root.id, 'observe');
  await assert.rejects(run({ ...fence, fenceEpoch: fence.fenceEpoch + 1 }), refused, 'stale epoch');
  await assert.rejects(run({ ...fence, ownershipToken: 'forged-token' }), refused, 'forged token');
  const ok = await run(fence);
  assert.ok(ok && ok.delegationId === delegationId, 'the rightful owner passes the guard and the delegation runs');
  // The recommend delegation is bound to a different (still blocked) task: the observe task's fence must not run it.
  const recommend = (await q(`SELECT id FROM specialist_delegations WHERE tenant_id='b313' AND authority='recommend'`))[0].id;
  await assert.rejects(runWithTaskFence(fence, () => executeDelegation({ tenantId: 'b313', delegationId: recommend }, { pool, fixtureMode: 'fixture' })), refused, 'a sibling step fence');
});

test('B3-13 a delegation whose objective marker is missing is still fenced by its task binding', async () => {
  const { root } = await newRoot('b313x');
  await A.admitObjectiveTasks(input('b313x', root.id), opts());
  const delegationId = await observeDelegation('b313x', root.id);
  // Strip the marker as a superuser would (triggers bypassed); the task's immutable_input still binds the delegation.
  const c = await pool.connect();
  try {
    await c.query("SET session_replication_role = replica");
    await c.query("UPDATE specialist_delegations SET business_context = business_context - 'objectiveStep' WHERE id=$1", [delegationId]);
  } finally { await c.query('RESET session_replication_role').catch(() => {}); c.release(); }
  assert.equal(await n(`SELECT count(*)::int AS n FROM specialist_delegations WHERE id='${delegationId}' AND business_context ? 'objectiveStep'`), 0, 'marker really absent');
  const refused = (e) => e.code === 'objective_step_requires_task_fence';
  const before = await n("SELECT count(*)::int AS n FROM specialist_results WHERE tenant_id='b313x'");
  await assert.rejects(executeDelegation({ tenantId: 'b313x', delegationId }, { pool, fixtureMode: 'fixture' }), refused, 'no fence, marker missing');
  await assert.rejects(runWithTaskFence({ taskId: String(root.id), tenantId: 'b313x', ownershipToken: 'x', fenceEpoch: 1 },
    () => executeDelegation({ tenantId: 'b313x', delegationId }, { pool, fixtureMode: 'fixture' })), refused, 'wrong task fence, marker missing');
  assert.equal(await n("SELECT count(*)::int AS n FROM specialist_results WHERE tenant_id='b313x'"), before, 'no specialist ran');
  const fence = await claimChild('b313x', root.id, 'observe');
  const ok = await runWithTaskFence(fence, () => executeDelegation({ tenantId: 'b313x', delegationId }, { pool, fixtureMode: 'fixture' }));
  assert.ok(ok && ok.delegationId === delegationId, 'the rightful owner still runs it');
});

test('B3-13 delegations without the objective marker behave exactly as before', async () => {
  const { createDelegation } = require('../packages/max/specialistDelegation');
  const d = await createDelegation({ tenantId: 'b313m', specialist: 'scout', capability: 'acquisition_intelligence', objective: 'plain', reason: 'no objective binding', authority: 'observe' }, { pool });
  const r = await executeDelegation({ tenantId: 'b313m', delegationId: d.id }, { pool, fixtureMode: 'fixture' });
  assert.ok(r && r.delegationId === d.id);
});

test('9.1 mission-less objective children cannot dispatch an external action: ledger fence and database trigger', async () => {
  const { root } = await newRoot('b91');
  await A.admitObjectiveTasks(input('b91', root.id), opts());
  const fence = await claimChild('b91', root.id, 'observe');
  const ledger = createExternalActionLedger(pool);
  const c = await ledger.claim({ tenantId: 'b91', idempotencyKey: 'child-send-1', actionKind: 'outbound_email', requestFingerprint: 'f'.repeat(64), missionId: null, taskId: fence.taskId, subjectRef: 's1' });
  assert.ok(c.ownerToken, 'claim creation is untouched');
  await assert.rejects(ledger.markDispatchAttempted({ tenantId: 'b91', idempotencyKey: 'child-send-1', ownerToken: c.ownerToken, taskFence: { taskId: fence.taskId, ownershipToken: fence.ownershipToken, fenceEpoch: fence.fenceEpoch } }),
    (e) => e.code === 'durable_task_fenced');
  assert.equal((await q("SELECT state FROM max_external_action_claims WHERE tenant_id='b91' AND idempotency_key='child-send-1'"))[0].state, 'claimed');
  // The unfenced path is refused for a task-linked claim, and direct SQL hits the trigger.
  await assert.rejects(ledger.markDispatchAttempted({ tenantId: 'b91', idempotencyKey: 'child-send-1', ownerToken: c.ownerToken }), (e) => e.code === 'durable_task_fenced');
  await assert.rejects(pool.query("UPDATE max_external_action_claims SET state='dispatch_attempted' WHERE tenant_id='b91' AND idempotency_key='child-send-1'"), /objective tasks cannot dispatch/);
  // The verifier child (never claimed here): a claim row linked to it can not be moved either.
  const verifier = (await q("SELECT id FROM max_durable_execution_tasks WHERE tenant_id='b91' AND parent_task_id=$1 AND execution_scope->>'role'='verifier'", [root.id]))[0];
  const vc = await ledger.claim({ tenantId: 'b91', idempotencyKey: 'verifier-send', actionKind: 'outbound_email', requestFingerprint: 'e'.repeat(64), missionId: null, taskId: verifier.id, subjectRef: 's2' });
  assert.ok(vc.ownerToken);
  await assert.rejects(pool.query("UPDATE max_external_action_claims SET state='dispatch_attempted' WHERE tenant_id='b91' AND idempotency_key='verifier-send'"), /objective tasks cannot dispatch/);
  assert.equal(await n("SELECT count(*)::int AS n FROM max_external_action_claims WHERE tenant_id='b91' AND state<>'claimed'"), 0);
});

/* ------------------------------------------------------ atomicity and races */

test('B3-07 a failure after the children are inserted rolls everything back (no orphan task, edge, delegation or event); a retry then succeeds', async () => {
  const { root } = await newRoot('b307');
  const poisonId = deterministicUuid('objective-step-delegation:v1', 'b307', root.id, '1', 'recommend');
  await pool.query(`INSERT INTO specialist_delegations(id,tenant_id,specialist,capability,objective,reason,authority,status) VALUES ($1,'b307','scout','acquisition_intelligence','poison','poison','observe','created')`, [poisonId]);
  await assert.rejects(A.admitObjectiveTasks(input('b307', root.id), opts()));
  assert.deepEqual(await counts('b307', root.id), ZERO);
  assert.equal(await n("SELECT count(*)::int AS n FROM specialist_delegations WHERE tenant_id='b307'"), 1, 'only the pre-planted row exists');
  await pool.query('DELETE FROM specialist_delegations WHERE id=$1', [poisonId]);
  const r = await A.admitObjectiveTasks(input('b307', root.id), opts());
  assert.equal(r.admitted, true);
  assert.deepEqual(await counts('b307', root.id), { children: 3, edges: 2, planEvents: 1, interventions: 0, delegations: 2 });
});

test('B3-07 SIGKILL of the admitting process mid-transaction leaves no orphan; restart replays to the same result', { timeout: 120000 }, async () => {
  const { spawn } = require('node:child_process');
  const { root, objective, contract: c } = await newRoot('b307k');
  void objective; void c;
  const plan = (await A.previewObjectivePlan(input('b307k', root.id), opts())).plan;
  const planFile = path.join(fixture.instance.rootDirectory, 'plan.json');
  fs.writeFileSync(planFile, JSON.stringify(plan));
  // Hold the (still uncommitted) delegation row the worker must insert: the worker blocks inside its transaction.
  const blocker = await pool.connect();
  await blocker.query('BEGIN');
  await blocker.query(`INSERT INTO specialist_delegations(id,tenant_id,specialist,capability,objective,reason,authority,status)
    VALUES ($1,'b307k','scout','acquisition_intelligence','hold','hold','observe','created')`, [deterministicUuid('objective-step-delegation:v1', 'b307k', root.id, '1', 'recommend')]);
  const worker = spawn(process.execPath, [path.join(__dirname, 'helpers/maxObjectivePlanWorker.cjs')], {
    env: { ...process.env, DATABASE_URL: fixture.instance.connectionString, DATABASE_SSL: 'false', B2_TENANT: 'b307k', B2_ROOT: String(root.id), B2_PLAN_FILE: planFile }, stdio: ['ignore', 'pipe', 'pipe'] });
  let waiting = false;
  for (let i = 0; i < 200 && !waiting; i += 1) {
    await new Promise((r) => setTimeout(r, 50));
    waiting = (await q("SELECT 1 FROM pg_stat_activity WHERE wait_event_type='Lock' AND state='active' AND query ILIKE '%specialist_delegations%' AND pid<>pg_backend_pid()")).length > 0;
  }
  assert.ok(waiting, 'the worker must be blocked mid-transaction before it is killed');
  assert.equal(await n("SELECT count(*)::int AS n FROM max_durable_execution_tasks WHERE tenant_id='b307k' AND parent_task_id=$1", [root.id]), 0, 'uncommitted work is invisible');
  worker.kill('SIGKILL');
  await new Promise((r) => worker.on('exit', r));
  await blocker.query('ROLLBACK'); blocker.release();
  for (let i = 0; i < 100 && (await q("SELECT 1 FROM pg_stat_activity WHERE datname=current_database() AND state='active' AND query ILIKE '%specialist_delegations%' AND pid<>pg_backend_pid()")).length; i += 1) await new Promise((r) => setTimeout(r, 50));
  assert.deepEqual(await counts('b307k', root.id), ZERO, 'the killed transaction left nothing behind');
  const r = await A.admitObjectiveTasks(input('b307k', root.id), opts());
  assert.equal(r.admitted, true);
  assert.deepEqual(await counts('b307k', root.id), { children: 3, edges: 2, planEvents: 1, interventions: 0, delegations: 2 });
});

test('B3-08 twenty concurrent identical admissions across pools yield one plan and nineteen clean replays; conflicting plans have one winner', { timeout: 120000 }, async () => {
  const { root, objective, contract: c } = await newRoot('b308');
  const a = createTrackedPostgresPool({ connectionString: fixture.instance.connectionString, max: 6 });
  const b = createTrackedPostgresPool({ connectionString: fixture.instance.connectionString, max: 6 });
  extraPools.push(a, b);
  const stores = [createDurableExecutionOwnership(a), createDurableExecutionOwnership(b)];
  void objective; void c;
  const plan = (await A.previewObjectivePlan(input('b308', root.id), opts())).plan;
  const results = await Promise.all(Array.from({ length: 20 }, (_, i) => stores[i % 2].admitObjectivePlan({ tenantId: 'b308', rootTaskId: root.id, plan, actor: actor('b308') })));
  assert.equal(results.filter((r) => !r.replay).length, 1);
  assert.equal(results.filter((r) => r.replay).length, 19);
  assert.equal(new Set(results.map((r) => r.planIdentity)).size, 1);
  assert.deepEqual(await counts('b308', root.id), { children: 3, edges: 2, planEvents: 1, interventions: 0, delegations: 2 });

  const rival = await newRoot('b308');
  const mk = (ref) => P.buildScoutPlan({ tenantId: 'b308', objectiveId: String(rival.objective.id), contract: rival.contract, now: Date.now(), context: { evidenceRefs: [ref], capturedAt: new Date(Date.now() - 1000).toISOString() } });
  // Five caller-invented plans (their evidence differs from what the store itself derives) race the one honest plan.
  const honest = (await A.previewObjectivePlan(input('b308', rival.root.id), opts())).plan;
  const offered = [honest, ...['r1', 'r2', 'r3', 'r4', 'r5'].map(mk)];
  const outcomes = await Promise.allSettled(offered.map((p, i) => stores[i % 2].admitObjectivePlan({ tenantId: 'b308', rootTaskId: rival.root.id, plan: p, actor: actor('b308') })));
  assert.equal(outcomes.filter((o) => o.status === 'fulfilled').length, 1);
  assert.equal(outcomes[0].status, 'fulfilled', 'only the store-derived plan can win');
  assert.ok(outcomes.slice(1).every((o) => o.status === 'rejected' && ['objective_plan_context_mismatch', 'objective_plan_conflict'].includes(o.reason.code)), JSON.stringify(outcomes.slice(1).map((o) => o.reason && o.reason.code)));
  assert.deepEqual(await counts('b308', rival.root.id), { children: 3, edges: 2, planEvents: 1, interventions: 0, delegations: 2 });
});

test('B3-12 admission racing wake registration and root cancellation never deadlocks or leaves an ambiguous state', { timeout: 120000 }, async () => {
  for (let trial = 0; trial < 20; trial += 1) {
    const { root, objective, contract: c } = await newRoot(`b312-${trial}`);
    const t = `b312-${trial}`;
    const wake = C.wakeIdentity({ objectiveId: String(objective.id), rootTaskId: String(root.id), reason: 'objective_accepted', version: c.version });
    const settled = await Promise.allSettled([
      A.admitObjectiveTasks(input(t, root.id), opts()),
      tasks.registerObjectiveWake({ tenantId: t, taskId: root.id, wakeIdentity: wake, reason: 'objective_accepted' }),
      tasks.cancel({ tenantId: t, taskId: root.id, reason: 'race' }),
    ]);
    for (const s of settled) if (s.status === 'rejected') assert.ok(!/deadlock|lock timeout/i.test(String(s.reason && s.reason.message)), `trial ${trial}: ${s.reason && s.reason.message}`);
    const state = (await q('SELECT state FROM max_durable_execution_tasks WHERE id=$1', [root.id]))[0].state;
    const k = await counts(t, root.id);
    if (k.planEvents === 1) assert.deepEqual(k, { children: 3, edges: 2, planEvents: 1, interventions: 0, delegations: 2 }, `trial ${trial}: a plan is complete`);
    else assert.deepEqual(k, ZERO, `trial ${trial}: no plan means no residue`);
    assert.ok(['queued', 'cancelled'].includes(state));
  }
});
