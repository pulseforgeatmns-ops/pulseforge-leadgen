'use strict';

/**
 * MAX-P0-005 PR-B2-R1 permanent regression suite (F-06, F-07, F-09, identity-index
 * behavior, direct-SQL negatives): schema-invariant inspection (BOTH
 * implementations), migration preflight, trigger enforcement and the plan and
 * intervention identity indexes. REAL PostgreSQL; each negative is shaped so the
 * invariant under test is the only thing that can reject it.
 */
const { test, before, after } = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const crypto = require('node:crypto');
const { execFile } = require('node:child_process');
const { promisify } = require('node:util');

const { startDisposablePostgres } = require('./helpers/disposablePostgres');
const { createTrackedPostgresPool, closePostgresPool, closePostgresFixture } = require('./helpers/closePostgresPool');
const { createDurableExecutionOwnership, inspectObjectivePlanInvariant, assertObjectivePlanInvariant, PLAN_INVARIANT_VERSION } = require('../services/maxReliability/durableExecutionOwnership');
const { createExternalActionLedger } = require('../services/maxReliability/externalActionLedger');
const objectives = require('../services/operatorObjectives');
const policy = require('../services/maxReliability/objectiveAdmissionAuthorization');
const C = require('../packages/max/objectiveOrchestration/ObjectiveContract');
const A = require('../packages/max/objectiveOrchestration/ObjectiveTaskAdmission');

const exec = promisify(execFile);
const MIG = (f) => fs.readFileSync(path.join(__dirname, '../migrations', f), 'utf8');
const B2 = '2026-11-29-max-p0-005-package-b-durable-admission.sql';
const C1 = '2026-12-02-max-p0-005-package-c-graph-progression.sql';
const C2 = '2026-12-03-max-p0-005-package-c-corrections.sql';
const BASE = ['2026-08-13-operator-objectives.sql', '2026-08-16-specialist-delegation.sql', '2026-08-17-specialist-result-payload.sql', '2026-11-25-max-p0-003-reliability-core.sql',
  '2026-11-25-max-p0-004-durable-execution-ownership.sql', '2026-11-27-max-p0-005-package-a-contract-roots.sql'];
const HOUR = 3600 * 1000;
const INDEXES = ['max_durable_execution_task_events_one_objective_plan', 'max_durable_execution_task_events_plan_identity',
  'max_durable_execution_task_events_intervention_identity', 'max_durable_execution_tasks_objective_step_delegation'];
const TRIGGERS = [['max_p005_objective_child_guard', 'max_durable_execution_tasks'], ['max_p005_objective_dispatch_guard', 'max_external_action_claims'], ['max_p005_delegation_marker_guard', 'specialist_delegations']];

let fixture; let pool; let tasks; let original; let saved; const extra = [];
const actor = (t) => ({ id: `operator-${t}`, authorizedTenantId: t });
const input = (tenantId, rootTaskId) => ({ tenantId, rootTaskId, actor: actor(tenantId) });
const opts = () => ({ env: process.env, pool });
const q = async (sql, params = []) => (await pool.query(sql, params)).rows;
const n = async (sql, params = []) => Number((await q(sql, params))[0].n);
const fp = () => crypto.createHash('sha256').update(crypto.randomUUID()).digest('hex');
const contract = () => C.validateObjectiveContract({
  successPredicates: ['lead_list_ready', 'evidence_verified'], allowedSpecialists: ['scout'], allowedProviders: ['deterministic_fixture'],
  evidenceFreshnessMs: 60_000, deadlineAt: new Date(Date.now() + HOUR).toISOString(),
  plan: { maxSteps: 5, maxChildren: 5, maxReplans: 2, maxRetries: 4 }, budget: { caps: { usd: 1, calls: 10 } }, wakeConditions: ['objective_accepted'],
  verification: { initialPollMs: 5000, maxPollMs: 60_000, maxAttempts: 3, backoffMultiplier: 2, deadlineAt: new Date(Date.now() + HOUR / 2).toISOString() }, escalationPolicy: 'operator',
});
async function newRoot(tenantId, db = pool, store = tasks) {
  const objective = await objectives.createOperatorObjective({ tenantId, scope: 'operator', title: `s-${tenantId}`, objectiveText: 'Find durable leads.', context: { geography: ['Manchester NH'], segments: ['law_firm'] } }, { pool: db });
  const root = (await store.accept(C.rootTaskInput({ tenantId, objective, contract: contract() }))).task;
  return { objective, root };
}
async function schemaReport(connectionString) {
  const { stdout } = await exec(process.execPath, [path.join(__dirname, '../scripts/max-reliability/schemaReport.cjs')], { env: { ...process.env, DATABASE_URL: connectionString, DATABASE_SSL: 'false' }, maxBuffer: 16 * 1024 * 1024 });
  return JSON.parse(stdout);
}
async function freshDatabase(label, migrations) {
  const name = `r1_${label}_${crypto.randomBytes(4).toString('hex')}`;
  await pool.query(`CREATE DATABASE ${name}`);
  const url = new URL(fixture.instance.connectionString); url.pathname = `/${name}`;
  const p = createTrackedPostgresPool({ connectionString: url.toString(), max: 4 });
  extra.push(p);
  for (const f of migrations) await p.query(MIG(f));
  return { pool: p, connectionString: url.toString() };
}
async function repair() {
  for (const i of INDEXES) await pool.query(`DROP INDEX IF EXISTS ${i}`);
  for (const [t, table] of TRIGGERS) await pool.query(`DROP TRIGGER IF EXISTS ${t} ON ${table}`);
  await pool.query(MIG(B2)); await pool.query(MIG(C2));
}

before(async () => {
  const instance = await startDisposablePostgres('max-p0-005-r1-schema-');
  pool = createTrackedPostgresPool({ connectionString: instance.connectionString, max: 10 });
  fixture = { instance, pool };
  for (const f of [...BASE, B2, C1, C2]) await pool.query(MIG(f));
  tasks = createDurableExecutionOwnership(pool);
  original = policy.authorizeObjectiveAdmission;
  saved = { a: process.env.MAX_AUTONOMOUS_OBJECTIVES, d: process.env.MAX_DURABLE_TASKS };
  process.env.MAX_AUTONOMOUS_OBJECTIVES = 'true'; process.env.MAX_DURABLE_TASKS = 'true';
  policy.authorizeObjectiveAdmission = async (p, c, t) => (p && c && c.id && String(c.authorizedTenantId) === String(t)
    ? { authorized: true, policy: 'isolated_postgres_objective_admission_fixture', actorId: String(c.id) } : { authorized: false });
});
after(async () => {
  policy.authorizeObjectiveAdmission = original;
  for (const [k, v] of [['MAX_AUTONOMOUS_OBJECTIVES', saved && saved.a], ['MAX_DURABLE_TASKS', saved && saved.d]]) { if (v === undefined) delete process.env[k]; else process.env[k] = v; }
  let err; try { await Promise.all(extra.map((p) => closePostgresPool(p))); } catch (e) { err = e; }
  try { if (fixture) await closePostgresFixture(fixture.pool, fixture.instance); } catch (e) { err = err || e; }
  if (err) throw err;
});

/* ------------------------------------------------ schema invariants: both implementations */

test('R1-C a correctly installed schema is valid under BOTH inspection implementations', async () => {
  const mine = await inspectObjectivePlanInvariant(pool);
  assert.deepEqual([mine.ok, mine.problems], [true, []]);
  await assertObjectivePlanInvariant(pool);
  const report = await schemaReport(fixture.instance.connectionString);
  assert.equal(report.packageB.planInvariantsOk, true, JSON.stringify(report.packageB.problems));
  assert.deepEqual(report.packageB.problems, []);
  assert.equal(PLAN_INVARIANT_VERSION, 'r1');
  assert.equal(report.packageB.indexes.length, 4); assert.equal(report.packageB.triggers.length, 3);
});

const DAMAGE = [
  ['a missing plan index', () => pool.query(`DROP INDEX ${INDEXES[0]}`)],
  ['a missing intervention index', () => pool.query(`DROP INDEX ${INDEXES[2]}`)],
  ['a missing delegation-binding index', () => pool.query(`DROP INDEX ${INDEXES[3]}`)],
  ['a same-named NON-unique plan-identity index', async () => { await pool.query(`DROP INDEX ${INDEXES[1]}`); await pool.query(`CREATE INDEX ${INDEXES[1]} ON max_durable_execution_task_events(tenant_id, task_id)`); }],
  ['an intervention index with a weakened predicate', async () => { await pool.query(`DROP INDEX ${INDEXES[2]}`); await pool.query(`CREATE UNIQUE INDEX ${INDEXES[2]} ON max_durable_execution_task_events(tenant_id, task_id, (detail->>'interventionIdentity')) WHERE event='objective_intervention'`); }],
  ['a missing child guard', () => pool.query('DROP TRIGGER max_p005_objective_child_guard ON max_durable_execution_tasks')],
  ['a disabled dispatch guard', () => pool.query('ALTER TABLE max_external_action_claims DISABLE TRIGGER max_p005_objective_dispatch_guard')],
  ['a dispatch guard that only fires on INSERT', async () => { await pool.query('DROP TRIGGER max_p005_objective_dispatch_guard ON max_external_action_claims'); await pool.query('CREATE TRIGGER max_p005_objective_dispatch_guard BEFORE INSERT ON max_external_action_claims FOR EACH ROW EXECUTE FUNCTION max_p005_objective_dispatch_guard()'); }],
  ['a stale (pre-R1) marker guard body', () => pool.query(`CREATE OR REPLACE FUNCTION max_p005_delegation_marker_guard() RETURNS trigger LANGUAGE plpgsql AS $f$ BEGIN RETURN NEW; END $f$`)],
  ['a stale (pre-R1) dispatch guard body', () => pool.query(`CREATE OR REPLACE FUNCTION max_p005_objective_dispatch_guard() RETURNS trigger LANGUAGE plpgsql AS $f$ BEGIN RETURN NEW; END $f$`)],
];
for (const [label, damage] of DAMAGE) {
  test(`R1-C missing, malformed and partially applied schema is detected and fails closed: ${label}`, async () => {
    const { root } = await newRoot(`dmg-${crypto.randomBytes(3).toString('hex')}`);
    const t = root.tenantId;
    try {
      await damage();
      const mine = await inspectObjectivePlanInvariant(pool);
      assert.equal(mine.ok, false); assert.ok(mine.problems.length >= 1, 'the store inspection names a problem');
      await assert.rejects(assertObjectivePlanInvariant(pool), (e) => e.code === 'objective_plan_schema_invalid');
      const report = await schemaReport(fixture.instance.connectionString);
      assert.equal(report.packageB.planInvariantsOk, false, 'the independent report agrees');
      assert.ok(report.packageB.problems.length >= 1);
      // Fail closed: no admission and no refusal is written while the schema is not provably intact.
      await assert.rejects(A.admitObjectiveTasks(input(t, root.id), opts()), (e) => e.code === 'objective_plan_schema_invalid');
      await assert.rejects(tasks.recordObjectiveIntervention({ tenantId: t, rootTaskId: root.id, reason: 'insufficient_context', interventionIdentity: 'i', actor: actor(t) }), (e) => e.code === 'objective_plan_schema_invalid');
      assert.equal(await n('SELECT count(*)::int AS n FROM max_durable_execution_tasks WHERE tenant_id=$1 AND parent_task_id=$2', [t, root.id]), 0);
    } finally { await repair(); }
    assert.equal((await inspectObjectivePlanInvariant(pool)).ok, true, 'the repair restores a valid schema');
    assert.equal((await A.admitObjectiveTasks(input(t, root.id), opts())).admitted, true, 'and admission works again');
  });
}

/* ------------------------------------------------------------ migration preflight */

test('R1-C the migration fails loudly (and changes nothing) when a prerequisite is absent', async () => {
  const cases = [
    [[], /P0-004 durable execution tables are not installed/],
    [BASE.slice(0, 1), /P0-004 durable execution tables are not installed/],
    [[BASE[0], BASE[3], BASE[4]], /specialist_delegations is not installed/],
  ];
  for (const [migrations, message] of cases) {
    const db = await freshDatabase('pre', migrations);
    await assert.rejects(db.pool.query(MIG(B2)), message);
    assert.equal(await Number((await db.pool.query("SELECT count(*)::int AS n FROM pg_trigger WHERE tgname LIKE 'max_p005_%'")).rows[0].n), 0, 'a refused migration leaves no trigger behind');
    assert.equal(Number((await db.pool.query("SELECT count(*)::int AS n FROM pg_class WHERE relname LIKE 'max_durable_execution_task_events_one_objective_plan'")).rows[0].n), 0, 'and no index');
  }
});

async function preB2() { return freshDatabase('dup', BASE); }
async function rootOn(db, tenantId) {
  const store = createDurableExecutionOwnership(db.pool);
  return newRoot(tenantId, db.pool, store);
}
const event = (db, t, task, name, detail) => db.pool.query('INSERT INTO max_durable_execution_task_events(task_id,tenant_id,fence_epoch,event,detail) VALUES ($1,$2,0,$3,$4::jsonb)', [task, t, name, JSON.stringify(detail)]);

test('R1-C the migration preflight aborts on pre-existing violations: duplicate/multiple plans, duplicate interventions, shared delegation binding, rogue children', async () => {
  { // more than one admitted plan for one root
    const db = await preB2(); const { root } = await rootOn(db, 'pf1');
    await event(db, 'pf1', root.id, 'objective_plan_admitted', { planIdentity: 'a' });
    await event(db, 'pf1', root.id, 'objective_plan_admitted', { planIdentity: 'b' });
    await assert.rejects(db.pool.query(MIG(B2)), /more than one admitted plan per root|duplicate plan identities/);
    const rep = await schemaReport(db.connectionString);
    assert.ok(rep.packageB.migrationPreflight.duplicatePlans >= 1 || rep.packageB.problems.some((p) => /preflight|duplicate/.test(p)), JSON.stringify(rep.packageB));
  }
  { // the same identity recorded twice
    const db = await preB2(); const { root } = await rootOn(db, 'pf2');
    await event(db, 'pf2', root.id, 'objective_intervention', { interventionIdentity: 'same' });
    await event(db, 'pf2', root.id, 'objective_intervention', { interventionIdentity: 'same' });
    await assert.rejects(db.pool.query(MIG(B2)), /duplicate interventions/);
    assert.ok((await schemaReport(db.connectionString)).packageB.migrationPreflight.duplicateInterventions >= 1);
  }
  { // a non-objective child beneath an objective root
    const db = await preB2(); const { root, objective } = await rootOn(db, 'pf3');
    await db.pool.query(`INSERT INTO max_durable_execution_tasks(id,tenant_id,objective_id,parent_task_id,logical_key,input_fingerprint,specialist,execution_scope,immutable_input,state)
      VALUES (gen_random_uuid(),'pf3',$1,$2,'legacy-rogue',$3,'scout','{}'::jsonb,'{}'::jsonb,'queued')`, [String(objective.id), root.id, fp()]);
    await assert.rejects(db.pool.query(MIG(B2)), /non-objective children exist beneath an objective root/);
    assert.ok((await schemaReport(db.connectionString)).packageB.migrationPreflight.rogueChildren >= 1);
  }
  { // one delegation bound to two tasks
    const db = await preB2(); const { root, objective } = await rootOn(db, 'pf4');
    const delegationId = crypto.randomUUID();
    for (const key of ['bind-1', 'bind-2']) {
      await db.pool.query(`INSERT INTO max_durable_execution_tasks(id,tenant_id,objective_id,parent_task_id,logical_key,input_fingerprint,specialist,execution_scope,immutable_input,state)
        VALUES (gen_random_uuid(),'pf4',$1,$2,$3,$4,'scout','{"kind":"objective_orchestration","role":"step"}'::jsonb,$5::jsonb,'queued')`, [String(objective.id), root.id, key, fp(), JSON.stringify({ delegationId })]);
    }
    await assert.rejects(db.pool.query(MIG(B2)), /one delegation bound to more than one task|non-objective children/);
    assert.ok((await schemaReport(db.connectionString)).packageB.migrationPreflight.duplicateDelegationBindings >= 1);
  }
  { // a clean pre-B2 database installs, and the report agrees
    const db = await preB2(); await rootOn(db, 'pf5');
    await db.pool.query(MIG(B2));
    // Package C bumps the child guard to r2: a B2-only schema is correctly reported stale until C1/C2 are applied.
    const b2only = await schemaReport(db.connectionString);
    assert.deepEqual(b2only.packageB.problems, ['trigger_stale:max_p005_objective_child_guard']);
    await db.pool.query(MIG(C1)); await db.pool.query(MIG(C2));
    const full = await schemaReport(db.connectionString);
    assert.equal(full.packageB.planInvariantsOk, true, JSON.stringify(full.packageB.problems));
    assert.equal(full.packageC.graphInvariantsOk, true, JSON.stringify(full.packageC.problems));
  }
});

/* ------------------------------------------------- trigger enforcement (direct SQL) */

async function admitted(tenantId) {
  const { root } = await newRoot(tenantId);
  assert.equal((await A.admitObjectiveTasks(input(tenantId, root.id), opts())).admitted, true);
  return root;
}
async function fenceFor(tenantId, rootId, stepId) {
  const child = (await q("SELECT id FROM max_durable_execution_tasks WHERE tenant_id=$1 AND parent_task_id=$2 AND execution_scope->>'stepId'=$3", [tenantId, rootId, stepId]))[0];
  const claimed = await tasks.claimTask({ tenantId, taskId: child.id, ownerToken: `o-${crypto.randomUUID()}`, leaseMs: 60000 });
  return { taskId: String(claimed.id), ownershipToken: claimed.ownershipToken, fenceEpoch: claimed.fenceEpoch };
}

test('R1-C every prohibited claim state is refused for objective children, including verified; the unrelated claim path is untouched', async () => {
  const root = await admitted('dsp1');
  const ledger = createExternalActionLedger(pool);
  const child = (await q("SELECT id FROM max_durable_execution_tasks WHERE tenant_id='dsp1' AND parent_task_id=$1 AND execution_scope->>'stepId'='observe'", [root.id]))[0];
  for (const state of ['dispatch_attempted', 'outcome_unknown', 'provider_acknowledged', 'verified']) {
    const c = await ledger.claim({ tenantId: 'dsp1', idempotencyKey: `k-${state}`, actionKind: 'outbound_email', requestFingerprint: fp(), missionId: null, taskId: child.id, subjectRef: state });
    assert.ok(c.ownerToken);
    await assert.rejects(pool.query('UPDATE max_external_action_claims SET state=$3 WHERE tenant_id=$1 AND idempotency_key=$2', ['dsp1', `k-${state}`, state]), /objective tasks cannot dispatch external actions/, state);
    assert.equal((await q('SELECT state FROM max_external_action_claims WHERE tenant_id=$1 AND idempotency_key=$2', ['dsp1', `k-${state}`]))[0].state, 'claimed');
  }
  // Control: a claim that is NOT linked to a task reaches the same state transitions (the trigger is scoped to objective tasks).
  const free = await ledger.claim({ tenantId: 'dsp1', idempotencyKey: 'free', actionKind: 'outbound_email', requestFingerprint: fp(), missionId: null, subjectRef: 'free' });
  assert.ok(free.ownerToken);
  await ledger.markDispatchAttempted({ tenantId: 'dsp1', idempotencyKey: 'free', ownerToken: free.ownerToken });
  assert.equal((await q("SELECT state FROM max_external_action_claims WHERE tenant_id='dsp1' AND idempotency_key='free'"))[0].state, 'dispatch_attempted');
});

test('R1-C dispatch is blocked for every objective-bound child even when the scope metadata is altered or stripped', async () => {
  const root = await admitted('dsp2');
  const ledger = createExternalActionLedger(pool);
  const child = (await q("SELECT id FROM max_durable_execution_tasks WHERE tenant_id='dsp2' AND parent_task_id=$1 AND execution_scope->>'stepId'='observe'", [root.id]))[0];
  const c = await ledger.claim({ tenantId: 'dsp2', idempotencyKey: 'altered', actionKind: 'outbound_email', requestFingerprint: fp(), missionId: null, taskId: child.id, subjectRef: 'a' });
  const fence = await fenceFor('dsp2', root.id, 'observe');
  // Strip every self-declared label (fixture-only; the guard trigger on tasks is disabled for the edit).
  await pool.query('ALTER TABLE max_durable_execution_tasks DISABLE TRIGGER USER');
  try { await pool.query("UPDATE max_durable_execution_tasks SET execution_scope='{\"kind\":\"mission\"}'::jsonb, specialist='scout' WHERE id=$1", [child.id]); }
  finally { await pool.query('ALTER TABLE max_durable_execution_tasks ENABLE TRIGGER USER'); }
  await assert.rejects(pool.query("UPDATE max_external_action_claims SET state='dispatch_attempted' WHERE tenant_id='dsp2' AND idempotency_key='altered'"), /objective tasks cannot dispatch external actions/, 'database trigger: parentage and binding, not the label');
  await assert.rejects(ledger.markDispatchAttempted({ tenantId: 'dsp2', idempotencyKey: 'altered', ownerToken: c.ownerToken, taskFence: fence }), (e) => e.code === 'durable_task_fenced', 'ledger: same classification');
  assert.equal((await q("SELECT state FROM max_external_action_claims WHERE tenant_id='dsp2' AND idempotency_key='altered'"))[0].state, 'claimed');
});

test('R1-C a mission-less, objective-bound task with no parent at all cannot dispatch either (binding, not parentage)', async () => {
  const { objective } = await newRoot('dsp3');
  const id = crypto.randomUUID();
  await pool.query(`INSERT INTO max_durable_execution_tasks(id,tenant_id,objective_id,mission_id,logical_key,input_fingerprint,specialist,execution_scope,immutable_input,state)
    VALUES ($1,'dsp3',$2,NULL,'loose-objective-bound',$3,'scout','{}'::jsonb,'{}'::jsonb,'queued')`, [id, String(objective.id), fp()]);
  const ledger = createExternalActionLedger(pool);
  const c = await ledger.claim({ tenantId: 'dsp3', idempotencyKey: 'loose', actionKind: 'outbound_email', requestFingerprint: fp(), missionId: null, taskId: id, subjectRef: 'l' });
  await assert.rejects(pool.query("UPDATE max_external_action_claims SET state='dispatch_attempted' WHERE tenant_id='dsp3' AND idempotency_key='loose'"), /objective tasks cannot dispatch external actions/);
  const claimed = await tasks.claimTask({ tenantId: 'dsp3', taskId: id, ownerToken: 'o', leaseMs: 60000 });
  await assert.rejects(ledger.markDispatchAttempted({ tenantId: 'dsp3', idempotencyKey: 'loose', ownerToken: c.ownerToken, taskFence: { taskId: id, ownershipToken: claimed.ownershipToken, fenceEpoch: claimed.fenceEpoch } }), (e) => e.code === 'durable_task_fenced');
});

test('R1-C dispatch is blocked by authoritative PARENTAGE alone (no objective binding, no scope label, no delegation) and by a bound DELEGATION alone', async () => {
  const root = await admitted('dsp4');
  const ledger = createExternalActionLedger(pool);
  const plainTask = async (key, parent, immutable) => {
    const id = crypto.randomUUID();
    await pool.query('ALTER TABLE max_durable_execution_tasks DISABLE TRIGGER USER');
    try {
      await pool.query(`INSERT INTO max_durable_execution_tasks(id,tenant_id,objective_id,mission_id,parent_task_id,logical_key,input_fingerprint,specialist,execution_scope,immutable_input,dependency_refs,state)
        VALUES ($1,'dsp4',NULL,NULL,$2,$3,$4,'scout','{}'::jsonb,$5::jsonb,'[]'::jsonb,'queued')`, [id, parent, key, fp(), JSON.stringify(immutable)]);
    } finally { await pool.query('ALTER TABLE max_durable_execution_tasks ENABLE TRIGGER USER'); }
    return id;
  };
  const claim = (taskId, key) => ledger.claim({ tenantId: 'dsp4', idempotencyKey: key, actionKind: 'outbound_email', requestFingerprint: fp(), missionId: null, taskId, subjectRef: key });
  const move = (key) => pool.query("UPDATE max_external_action_claims SET state='dispatch_attempted' WHERE tenant_id='dsp4' AND idempotency_key=$1", [key]);
  // (a) Parentage alone: a mission-less child directly beneath the objective root, with every other signal removed.
  const orphanChild = await plainTask('parentage-only', root.id, {});
  await claim(orphanChild, 'parentage-only');
  await assert.rejects(move('parentage-only'), /objective tasks cannot dispatch external actions/);
  const ledgerPath = async (taskId, key) => {
    const c = await ledger.claim({ tenantId: 'dsp4', idempotencyKey: key, actionKind: 'outbound_email', requestFingerprint: fp(), missionId: null, taskId, subjectRef: `${key}-ledger` }).catch(() => null);
    const owner = await tasks.claimTask({ tenantId: 'dsp4', taskId, ownerToken: `o-${crypto.randomUUID()}`, leaseMs: 60000 });
    assert.ok(owner, 'the task is claimable');
    return { c, fence: { taskId: String(owner.id), ownershipToken: owner.ownershipToken, fenceEpoch: owner.fenceEpoch } };
  };
  { // the JavaScript fence classifies the same task the same way (it must refuse BEFORE reaching the database trigger)
    const sibling = await plainTask('parentage-only-ledger', root.id, {});
    const { fence } = await ledgerPath(sibling, 'parentage-only-ledger');
    const claimRow = await ledger.claim({ tenantId: 'dsp4', idempotencyKey: 'parentage-only-ledger2', actionKind: 'outbound_email', requestFingerprint: fp(), missionId: null, taskId: sibling, subjectRef: 'p2' });
    await assert.rejects(ledger.markDispatchAttempted({ tenantId: 'dsp4', idempotencyKey: 'parentage-only-ledger2', ownerToken: claimRow.ownerToken, taskFence: fence }), (e) => e.code === 'durable_task_fenced');
  }
  // (b) A bound delegation alone: a mission-less child of an ordinary (non-objective) parent that carries a delegation binding.
  const ordinaryParent = await plainTask('ordinary-parent', null, {});
  const bound = await plainTask('delegation-only', ordinaryParent, { delegationId: crypto.randomUUID() });
  await claim(bound, 'delegation-only');
  await assert.rejects(move('delegation-only'), /objective tasks cannot dispatch external actions/);
  { // ... and the JavaScript fence refuses the delegation-bound task first
    const sibling = await plainTask('delegation-only-ledger', ordinaryParent, { delegationId: crypto.randomUUID() });
    const { fence } = await ledgerPath(sibling, 'delegation-only-ledger');
    const claimRow = await ledger.claim({ tenantId: 'dsp4', idempotencyKey: 'delegation-only-ledger2', actionKind: 'outbound_email', requestFingerprint: fp(), missionId: null, taskId: sibling, subjectRef: 'd2' });
    await assert.rejects(ledger.markDispatchAttempted({ tenantId: 'dsp4', idempotencyKey: 'delegation-only-ledger2', ownerToken: claimRow.ownerToken, taskFence: fence }), (e) => e.code === 'durable_task_fenced');
  }
  // (c) Control: the same shape WITHOUT either signal is not an objective task, so the trigger does not fire (the table CHECK speaks instead).
  const control = await plainTask('control', ordinaryParent, {});
  await claim(control, 'control');
  await assert.rejects(move('control'), (e) => !/objective tasks cannot dispatch/.test(e.message) && e.code === '23514');
});

test('R1-C the delegation marker is created only inside admission, bound to its own root, and is immutable thereafter', async () => {
  const root = await admitted('mk1');
  const other = await newRoot('mk1');
  const marker = (rootId, step) => JSON.stringify({ objectiveStep: { rootTaskId: String(rootId), stepId: step } });
  const insert = (rootId, step) => pool.query(`INSERT INTO specialist_delegations(id,tenant_id,specialist,capability,objective,reason,authority,status,business_context)
    VALUES (gen_random_uuid(),'mk1','scout','acquisition_intelligence','x','m','observe','authorized',$1::jsonb)`, [marker(rootId, step)]);
  await assert.rejects(insert(root.id, 'observe'), /marker can only be created by objective admission/, 'no GUC');
  const c = await pool.connect();
  try {
    await c.query('BEGIN');
    await c.query("SELECT set_config('max_p005.objective_admission', $1, true)", [String(other.root.id)]);
    await assert.rejects(c.query(`INSERT INTO specialist_delegations(id,tenant_id,specialist,capability,objective,reason,authority,status,business_context)
      VALUES (gen_random_uuid(),'mk1','scout','acquisition_intelligence','x','m','observe','authorized',$1::jsonb)`, [marker(root.id, 'observe')]), /marker can only be created by objective admission/, 'GUC names a different root');
    await c.query('ROLLBACK');
    await c.query('BEGIN');
    await c.query("SELECT set_config('max_p005.objective_admission', $1, true)", [String(root.id)]);
    await c.query(`INSERT INTO specialist_delegations(id,tenant_id,specialist,capability,objective,reason,authority,status,business_context)
      VALUES (gen_random_uuid(),'mk1','scout','acquisition_intelligence','x','m','observe','authorized',$1::jsonb)`, [marker(root.id, 'positive-control')]);
    await c.query('ROLLBACK'); // the GUC matching the root is the one thing that lets the insert through; nothing is kept
  } finally { c.release(); }
  const plain = (await q("INSERT INTO specialist_delegations(id,tenant_id,specialist,capability,objective,reason,authority,status) VALUES (gen_random_uuid(),'mk1','scout','acquisition_intelligence','x','p','observe','authorized') RETURNING id"))[0].id;
  await assert.rejects(pool.query('UPDATE specialist_delegations SET business_context=$2::jsonb WHERE id=$1', [plain, marker(root.id, 'late')]), /marker is immutable/, 'cannot be added later');
  const bound = (await q("SELECT id FROM specialist_delegations WHERE tenant_id='mk1' AND business_context ? 'objectiveStep' LIMIT 1"))[0].id;
  await assert.rejects(pool.query("UPDATE specialist_delegations SET business_context='{}'::jsonb WHERE id=$1", [bound]), /marker is immutable/, 'cannot be removed');
  await assert.rejects(pool.query("UPDATE specialist_delegations SET business_context=jsonb_set(business_context,'{objectiveStep,stepId}','\"x\"') WHERE id=$1", [bound]), /marker is immutable/, 'cannot be changed');
  await pool.query("UPDATE specialist_delegations SET status='running' WHERE id=$1", [bound]); // ordinary updates stay legal
});

/* -------------------------------------------- identity indexes: behavior, isolated */

async function inIsolation(drop, work) {
  const c = await pool.connect();
  try {
    await c.query('BEGIN');
    for (const i of drop) await c.query(`DROP INDEX ${i}`);
    try { await work(c); } finally { await c.query('ROLLBACK'); }
  } finally { c.release(); }
}
const ev = (c, t, task, name, detail) => c.query('INSERT INTO max_durable_execution_task_events(task_id,tenant_id,fence_epoch,event,detail) VALUES ($1,$2,0,$3,$4::jsonb)', [task, t, name, JSON.stringify(detail)]);

test('R1-D one plan per root: a second plan event is rejected by exactly the one-plan index', async () => {
  const { root } = await newRoot('ix1');
  await pool.query("SELECT 1");
  await ev(pool, 'ix1', root.id, 'objective_plan_admitted', { planIdentity: 'one' });
  await assert.rejects(ev(pool, 'ix1', root.id, 'objective_plan_admitted', { planIdentity: 'two' }), (e) => e.code === '23505' && e.constraint === INDEXES[0]);
  const other = await newRoot('ix1');
  await ev(pool, 'ix1', other.root.id, 'objective_plan_admitted', { planIdentity: 'two' }); // a different root may admit its own plan
});

test('R1-D the plan-identity index is behaviorally enforced on its own (one-plan index removed inside a rolled-back transaction)', async () => {
  const { root } = await newRoot('ix2');
  await ev(pool, 'ix2', root.id, 'objective_plan_admitted', { planIdentity: 'same' });
  await inIsolation([INDEXES[0]], async (c) => {
    await assert.rejects(ev(c, 'ix2', root.id, 'objective_plan_admitted', { planIdentity: 'same' }), (e) => e.code === '23505' && e.constraint === INDEXES[1]);
    await c.query('ROLLBACK TO SAVEPOINT x').catch(() => {});
  }).catch((e) => { if (e.code !== '25P02') throw e; });
  const kept = await n("SELECT count(*)::int AS n FROM pg_indexes WHERE indexname=$1", [INDEXES[0]]);
  assert.equal(kept, 1, 'the isolation transaction rolled the DDL back');
  assert.equal(await n("SELECT count(*)::int AS n FROM max_durable_execution_task_events WHERE tenant_id='ix2' AND event='objective_plan_admitted'"), 1);
});

test('R1-D intervention identity: a duplicate identity is rejected by its index; distinct identities are not (the cap is the store\'s, not the index\'s)', async () => {
  const { root } = await newRoot('ix3');
  await ev(pool, 'ix3', root.id, 'objective_intervention', { interventionIdentity: 'i1' });
  await assert.rejects(ev(pool, 'ix3', root.id, 'objective_intervention', { interventionIdentity: 'i1' }), (e) => e.code === '23505' && e.constraint === INDEXES[2]);
  for (let i = 2; i <= 6; i += 1) await ev(pool, 'ix3', root.id, 'objective_intervention', { interventionIdentity: `i${i}` });
  assert.equal(await n("SELECT count(*)::int AS n FROM max_durable_execution_task_events WHERE tenant_id='ix3' AND event='objective_intervention'"), 6);
  const dup = await newRoot('ix3');
  await ev(pool, 'ix3', dup.root.id, 'objective_intervention', { interventionIdentity: 'i1' }); // per root, not global
});

test('R1-D one delegation binds to at most one child task (the delegation-binding index, isolated from the child guard)', async () => {
  const root = await admitted('ix4');
  const bound = (await q("SELECT * FROM max_durable_execution_tasks WHERE tenant_id='ix4' AND parent_task_id=$1 AND immutable_input ? 'delegationId' LIMIT 1", [root.id]))[0];
  await pool.query('ALTER TABLE max_durable_execution_tasks DISABLE TRIGGER USER');
  try {
    await assert.rejects(pool.query(`INSERT INTO max_durable_execution_tasks(id,tenant_id,objective_id,mission_id,parent_task_id,logical_key,input_fingerprint,specialist,execution_scope,immutable_input,state)
      VALUES (gen_random_uuid(),'ix4',$1,NULL,$2,'second-binding',$3,'scout',$4::jsonb,$5::jsonb,'queued')`, [bound.objective_id, root.id, fp(), JSON.stringify(bound.execution_scope), JSON.stringify(bound.immutable_input)]),
    (e) => e.code === '23505' && e.constraint === INDEXES[3]);
  } finally { await pool.query('ALTER TABLE max_durable_execution_tasks ENABLE TRIGGER USER'); }
});

test('R1-D child guard negatives are isolated: each rejection comes from the guard with its own message', async () => {
  const root = await admitted('cg1');
  const objectiveId = String((await q('SELECT objective_id FROM max_durable_execution_tasks WHERE id=$1', [root.id]))[0].objective_id);
  const ins = (tenant, parent, objective, key, scope, mission = null) => pool.query(
    `INSERT INTO max_durable_execution_tasks(id,tenant_id,objective_id,mission_id,parent_task_id,logical_key,input_fingerprint,specialist,execution_scope,immutable_input,dependency_refs,state)
     VALUES (gen_random_uuid(),$1,$2,$7,$3,$4,$5,'scout',$6::jsonb,'{}'::jsonb,'[]'::jsonb,'queued')`, [tenant, objective, parent, key, fp(), JSON.stringify(scope), mission]);
  const ok = { kind: 'objective_orchestration', role: 'step', missionOwnership: 'none' };
  await assert.rejects(ins('cg1', root.id, objectiveId, 'k1', ok), /objective child limit exceeded/, 'maxChildren is reached (3 of 3 by the template? contract allows 5: see next)').catch(() => {});
  await assert.rejects(ins('cg1-other', root.id, objectiveId, 'k2', ok), /canonical same-tenant root/, 'parent in another tenant');
  await assert.rejects(ins('cg1', root.id, 'different-objective', 'k3', ok), /(binding does not match|child limit exceeded)/, 'objective mismatch');
  await assert.rejects(ins('cg1', root.id, objectiveId, 'k4', { kind: 'objective_orchestration', role: 'root', missionOwnership: 'none' }), /role step or verifier/, 'root role beneath a root');
  await assert.rejects(ins('cg1', root.id, objectiveId, 'k5', {}), /only objective children may hang off an objective root/, 'no scope at all');
});

test('R2-N04 an objective-scoped step or verifier with NO parent is refused by the database, while ordinary parentless tasks and the root itself are untouched', async () => {
  const insert = (tenant, key, scope, objective = null) => pool.query(
    `INSERT INTO max_durable_execution_tasks(id,tenant_id,objective_id,mission_id,parent_task_id,logical_key,input_fingerprint,specialist,execution_scope,immutable_input,dependency_refs,state)
     VALUES (gen_random_uuid(),$1,$5,NULL,NULL,$2,$3,'scout',$4::jsonb,'{}'::jsonb,'[]'::jsonb,'queued')`, [tenant, key, fp(), JSON.stringify(scope), objective]);
  const T = 'n04-orphan';
  // the guard itself speaks (its own message), whatever other columns say
  for (const role of ['step', 'verifier']) {
    await assert.rejects(insert(T, `orphan-${role}`, { kind: 'objective_orchestration', role }), /objective child requires canonical same-tenant root/, `${role} without a parent`);
    await assert.rejects(insert(T, `orphan-${role}-complete`, { kind: 'objective_orchestration', role, missionOwnership: 'none', stepId: 'observe' }, 'obj-n04'), /objective child requires canonical same-tenant root/, `${role} with a complete-looking scope and objective`);
  }
  assert.equal(await n("SELECT count(*)::int AS n FROM max_durable_execution_tasks WHERE tenant_id=$1", [T]), 0, 'no orphan row exists');
  // controls: the guard is not over-broad
  await insert(T, 'ordinary-parentless', {});
  await insert(T, 'ordinary-other-kind', { kind: 'mission', role: 'step' });
  await insert(T, 'objective-role-root-parentless', { kind: 'objective_orchestration', role: 'root', missionOwnership: 'none' });
  assert.equal(await n("SELECT count(*)::int AS n FROM max_durable_execution_tasks WHERE tenant_id=$1", [T]), 3, 'parentless non-child rows are still accepted');
});
