'use strict';

/**
 * MAX-P0-005 PR-B2-R1 permanent concurrency and interruption regression suite
 * (F-08): twenty admissions across two pools AND two operating-system processes,
 * fifty lock-order trials including recoverExpired, concurrent distinct refusals
 * at cap 3 and cap 8, identical-replay counts, and backend termination. REAL PostgreSQL.
 */
const { test, before, after } = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const { spawn } = require('node:child_process');

const { startDisposablePostgres } = require('./helpers/disposablePostgres');
const { createTrackedPostgresPool, closePostgresPool, closePostgresFixture } = require('./helpers/closePostgresPool');
const { createDurableExecutionOwnership, deterministicUuid } = require('../services/maxReliability/durableExecutionOwnership');
const objectives = require('../services/operatorObjectives');
const policy = require('../services/maxReliability/objectiveAdmissionAuthorization');
const C = require('../packages/max/objectiveOrchestration/ObjectiveContract');
const A = require('../packages/max/objectiveOrchestration/ObjectiveTaskAdmission');

const MIG = (f) => fs.readFileSync(path.join(__dirname, '../migrations', f), 'utf8');
const MIGRATIONS = ['2026-08-13-operator-objectives.sql', '2026-08-16-specialist-delegation.sql', '2026-08-17-specialist-result-payload.sql', '2026-11-25-max-p0-003-reliability-core.sql',
  '2026-11-25-max-p0-004-durable-execution-ownership.sql', '2026-11-27-max-p0-005-package-a-contract-roots.sql', '2026-11-29-max-p0-005-package-b-durable-admission.sql', '2026-12-02-max-p0-005-package-c-graph-progression.sql', '2026-12-03-max-p0-005-package-c-corrections.sql'];
const HOUR = 3600 * 1000;
const WORKER = path.join(__dirname, 'helpers/maxObjectivePlanWorker.cjs');

let fixture; let pool; let tasks; let storeA; let storeB; let original; let saved; const extra = [];
const actor = (t) => ({ id: `operator-${t}`, authorizedTenantId: t });
const input = (tenantId, rootTaskId) => ({ tenantId, rootTaskId, actor: actor(tenantId) });
const opts = () => ({ env: process.env, pool });
const q = async (sql, params = []) => (await pool.query(sql, params)).rows;
const n = async (sql, params = []) => Number((await q(sql, params))[0].n);
const contract = (replans = 2) => C.validateObjectiveContract({
  successPredicates: ['lead_list_ready', 'evidence_verified'], allowedSpecialists: ['scout'], allowedProviders: ['deterministic_fixture'],
  evidenceFreshnessMs: 60_000, deadlineAt: new Date(Date.now() + HOUR).toISOString(),
  plan: { maxSteps: 5, maxChildren: 5, maxReplans: replans, maxRetries: 4 }, budget: { caps: { usd: 1, calls: 10 } }, wakeConditions: ['objective_accepted'],
  verification: { initialPollMs: 5000, maxPollMs: 60_000, maxAttempts: 3, backoffMultiplier: 2, deadlineAt: new Date(Date.now() + HOUR / 2).toISOString() }, escalationPolicy: 'operator',
});
async function newRoot(tenantId, c = contract()) {
  const objective = await objectives.createOperatorObjective({ tenantId, scope: 'operator', title: `c-${tenantId}`, objectiveText: 'Find durable leads.', context: { geography: ['Manchester NH'], segments: ['law_firm'] } }, { pool });
  const root = (await tasks.accept(C.rootTaskInput({ tenantId, objective, contract: c }))).task;
  return { objective, root, contract: c };
}
async function counts(tenantId, rootId) {
  return {
    children: await n('SELECT count(*)::int AS n FROM max_durable_execution_tasks WHERE tenant_id=$1 AND parent_task_id=$2', [tenantId, rootId]),
    edges: await n('SELECT count(*)::int AS n FROM max_durable_execution_task_dependencies d JOIN max_durable_execution_tasks t ON t.id=d.task_id WHERE t.tenant_id=$1 AND t.parent_task_id=$2', [tenantId, rootId]),
    planEvents: await n("SELECT count(*)::int AS n FROM max_durable_execution_task_events WHERE tenant_id=$1 AND task_id=$2 AND event='objective_plan_admitted'", [tenantId, rootId]),
    interventions: await n("SELECT count(*)::int AS n FROM max_durable_execution_task_events WHERE tenant_id=$1 AND task_id=$2 AND event='objective_intervention'", [tenantId, rootId]),
    delegations: await n("SELECT count(*)::int AS n FROM specialist_delegations WHERE tenant_id=$1 AND business_context->'objectiveStep'->>'rootTaskId'=$2", [tenantId, String(rootId)]),
  };
}
const ZERO = { children: 0, edges: 0, planEvents: 0, interventions: 0, delegations: 0 };
const FULL = { children: 3, edges: 2, planEvents: 1, interventions: 0, delegations: 2 };

before(async () => {
  const instance = await startDisposablePostgres('max-p0-005-r1-conc-');
  pool = createTrackedPostgresPool({ connectionString: instance.connectionString, max: 12 });
  fixture = { instance, pool };
  for (const f of MIGRATIONS) await pool.query(MIG(f));
  const a = createTrackedPostgresPool({ connectionString: instance.connectionString, max: 8 });
  const b = createTrackedPostgresPool({ connectionString: instance.connectionString, max: 8 });
  extra.push(a, b);
  tasks = createDurableExecutionOwnership(pool); storeA = createDurableExecutionOwnership(a); storeB = createDurableExecutionOwnership(b);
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

function runWorker(env) {
  return new Promise((resolve) => {
    const child = spawn(process.execPath, [WORKER], { env: { ...process.env, DATABASE_URL: fixture.instance.connectionString, DATABASE_SSL: 'false', ...env }, stdio: ['ignore', 'pipe', 'pipe'] });
    let out = ''; let err = '';
    child.stdout.on('data', (d) => { out += d; }); child.stderr.on('data', (d) => { err += d; });
    child.on('exit', (code, signal) => resolve({ code, signal, out, err, child }));
  });
}
const lastJson = (out) => JSON.parse(out.trim().split('\n').filter(Boolean).pop());

test('R1-D twenty concurrent identical admissions across two pools and two OS processes: one plan, nineteen clean replays, one complete graph', { timeout: 180000 }, async () => {
  const { root } = await newRoot('cc1');
  const plan = (await A.previewObjectivePlan(input('cc1', root.id), opts())).plan;
  const planFile = path.join(fixture.instance.rootDirectory, 'cc1-plan.json');
  fs.writeFileSync(planFile, JSON.stringify(plan));
  const proc = (count) => runWorker({ B2_TENANT: 'cc1', B2_ROOT: String(root.id), B2_PLAN_FILE: planFile, B2_COUNT: String(count) });
  const inProcess = (store, count) => Promise.all(Array.from({ length: count }, () => store.admitObjectivePlan({ tenantId: 'cc1', rootTaskId: root.id, plan, actor: actor('cc1') })));
  const [p1, p2, ra, rb] = await Promise.all([proc(5), proc(5), inProcess(storeA, 5), inProcess(storeB, 5)]);
  assert.equal(p1.code, 0, p1.err); assert.equal(p2.code, 0, p2.err);
  const w1 = lastJson(p1.out); const w2 = lastJson(p2.out);
  assert.notEqual(w1.pid, w2.pid, 'two distinct operating-system processes');
  assert.ok(w1.pid !== process.pid && w2.pid !== process.pid);
  const all = [...w1.results, ...w2.results, ...ra, ...rb];
  assert.equal(all.length, 20);
  assert.ok(all.every((r) => r.error === undefined), JSON.stringify(all.filter((r) => r.error)));
  assert.equal(all.filter((r) => r.replay === false).length, 1, 'exactly one writer');
  assert.equal(all.filter((r) => r.replay === true).length, 19, 'nineteen clean replays');
  assert.deepEqual(await counts('cc1', root.id), FULL);
  assert.equal(new Set(ra.concat(rb).map((r) => r.planIdentity)).size, 1);
});

let TALLY = { planned: 0, cancelledOnly: 0, refusedAndPlanned: 0 };
test('R1-D fifty lock-order trials: admission, wake registration, cancellation and recoverExpired never deadlock or leave an ambiguous state', { timeout: 280000 }, async () => {
  for (let trial = 0; trial < 50; trial += 1) {
    const t = `lo-${trial}`;
    const { root, objective, contract: c } = await newRoot(t);
    const wake = C.wakeIdentity({ objectiveId: String(objective.id), rootTaskId: String(root.id), reason: 'objective_accepted', version: c.version });
    const stores = trial % 2 ? [storeA, storeB] : [storeB, storeA];
    // Deterministic jitter makes the admission win some races and lose others; half the trials call the store directly
    // (the plan is precomputed) so the lock contention is inside the store's own transaction, not the adapter's pre-checks.
    const after = (ms, fn) => new Promise((resolve) => setTimeout(resolve, ms)).then(fn);
    const jitter = (k) => ((trial * 7 + k * 13) % 23);
    const direct = trial % 2 === 0;
    const plan = direct ? (await A.previewObjectivePlan(input(t, root.id), opts())).plan : null;
    const settled = await Promise.allSettled([
      direct ? stores[1].admitObjectivePlan({ tenantId: t, rootTaskId: root.id, plan, actor: actor(t) }) : A.admitObjectiveTasks(input(t, root.id), opts()),
      after(jitter(1), () => stores[0].registerObjectiveWake({ tenantId: t, taskId: root.id, wakeIdentity: wake, reason: 'objective_accepted' })),
      after(jitter(2), () => stores[1].cancel({ tenantId: t, taskId: root.id, reason: 'race' })),
      after(jitter(3), () => stores[0].recoverExpired({ tenantId: t })),
      after(jitter(4), () => stores[1].recoverExpired({ tenantId: t })),
      after(jitter(5), () => stores[0].recordObjectiveIntervention({ tenantId: t, rootTaskId: root.id, reason: 'insufficient_context', interventionIdentity: `race-${trial}`, actor: actor(t) })),
    ]);
    for (const s of settled) if (s.status === 'rejected') assert.ok(!/deadlock|lock timeout|40P01|55P03/i.test(`${s.reason && s.reason.code} ${s.reason && s.reason.message}`), `trial ${trial}: ${s.reason && s.reason.message}`);
    const state = (await q('SELECT state FROM max_durable_execution_tasks WHERE id=$1', [root.id]))[0].state;
    const k = await counts(t, root.id);
    if (k.planEvents === 1) assert.deepEqual({ ...k, interventions: 0 }, FULL, `trial ${trial}: a plan is complete`);
    else assert.deepEqual({ ...k, interventions: 0 }, ZERO, `trial ${trial}: no plan means no residue`);
    assert.ok(k.interventions <= 1, `trial ${trial}: at most the one offered refusal`);
    if (k.planEvents === 1) TALLY.planned += 1; else TALLY.cancelledOnly += 1;
    if (k.planEvents === 1 && k.interventions === 1) TALLY.refusedAndPlanned += 1;
    assert.ok(['queued', 'cancelled'].includes(state), `trial ${trial}: ${state}`);
  }
  process.stderr.write(`lock-order outcomes: ${JSON.stringify(TALLY)}\n`);
  assert.equal(TALLY.planned + TALLY.cancelledOnly, 50);
  assert.ok(TALLY.planned >= 1 && TALLY.cancelledOnly >= 1, `the trials must exercise both race outcomes: ${JSON.stringify(TALLY)}`);
});

test('R1-D concurrent DISTINCT refusals record exactly the cap (3 and 8) and every excess is a clean planning_attempts_exhausted', { timeout: 120000 }, async () => {
  for (const [replans, cap] of [[2, 3], [7, 8]]) {
    const t = `cap-${cap}`;
    const { root } = await newRoot(t, contract(replans));
    const stores = [storeA, storeB];
    const settled = await Promise.allSettled(Array.from({ length: 20 }, (_, i) => stores[i % 2].recordObjectiveIntervention({
      tenantId: t, rootTaskId: root.id, reason: 'insufficient_context', interventionIdentity: `distinct-${i}`, actor: actor(t) })));
    const ok = settled.filter((s) => s.status === 'fulfilled');
    const bad = settled.filter((s) => s.status === 'rejected');
    assert.equal(ok.length, cap, `exactly ${cap} recorded`);
    assert.ok(bad.every((s) => s.reason.code === 'planning_attempts_exhausted'), JSON.stringify(bad.map((s) => s.reason.code)));
    assert.equal((await counts(t, root.id)).interventions, cap);
    assert.deepEqual({ ...(await counts(t, root.id)), interventions: 0 }, ZERO);
  }
});

test('R1-D concurrent IDENTICAL refusals are one durable attempt: one recorded, the rest replays that consume nothing', { timeout: 120000 }, async () => {
  const { root } = await newRoot('rep1');
  const stores = [storeA, storeB];
  const results = await Promise.all(Array.from({ length: 20 }, (_, i) => stores[i % 2].recordObjectiveIntervention({
    tenantId: 'rep1', rootTaskId: root.id, reason: 'insufficient_context', interventionIdentity: 'same', actor: actor('rep1') })));
  assert.equal(results.filter((r) => r.recorded).length, 1);
  assert.equal(results.filter((r) => !r.recorded).length, 19);
  assert.equal((await counts('rep1', root.id)).interventions, 1);
  // The 19 replays consumed nothing: cap 3 still leaves exactly two more distinct attempts.
  for (let i = 0; i < 2; i += 1) assert.equal((await storeA.recordObjectiveIntervention({ tenantId: 'rep1', rootTaskId: root.id, reason: 'insufficient_context', interventionIdentity: `later-${i}`, actor: actor('rep1') })).recorded, true);
  await assert.rejects(storeB.recordObjectiveIntervention({ tenantId: 'rep1', rootTaskId: root.id, reason: 'insufficient_context', interventionIdentity: 'later-x', actor: actor('rep1') }), (e) => e.code === 'planning_attempts_exhausted');
});

async function blockedWorker(tenant, label) {
  const { root } = await newRoot(tenant);
  const plan = (await A.previewObjectivePlan(input(tenant, root.id), opts())).plan;
  const planFile = path.join(fixture.instance.rootDirectory, `${label}-plan.json`);
  fs.writeFileSync(planFile, JSON.stringify(plan));
  const blocker = await pool.connect();
  await blocker.query('BEGIN');
  await blocker.query(`INSERT INTO specialist_delegations(id,tenant_id,specialist,capability,objective,reason,authority,status)
    VALUES ($1,$2,'scout','acquisition_intelligence','hold','hold','observe','created')`, [deterministicUuid('objective-step-delegation:v1', tenant, root.id, '1', 'recommend'), tenant]);
  const child = spawn(process.execPath, [WORKER], { env: { ...process.env, DATABASE_URL: fixture.instance.connectionString, DATABASE_SSL: 'false', B2_TENANT: tenant, B2_ROOT: String(root.id), B2_PLAN_FILE: planFile }, stdio: ['ignore', 'pipe', 'pipe'] });
  let err = ''; child.stderr.on('data', (d) => { err += d; });
  const exited = new Promise((resolve) => child.on('exit', (code, signal) => resolve({ code, signal })));
  let pid = null;
  for (let i = 0; i < 200 && !pid; i += 1) {
    await new Promise((r) => setTimeout(r, 50));
    const r = await q("SELECT pid FROM pg_stat_activity WHERE wait_event_type='Lock' AND state='active' AND query ILIKE '%specialist_delegations%' AND pid<>pg_backend_pid()");
    if (r.length) pid = r[0].pid;
  }
  assert.ok(pid, 'the worker is blocked mid-transaction');
  return { root, blocker, child, pid, exited, err: () => err };
}

test('R1-D pg_terminate_backend mid-admission: a classified retryable infrastructure failure, no residue, and a later retry succeeds', { timeout: 120000 }, async () => {
  const w = await blockedWorker('term1', 'term1');
  assert.equal(await n('SELECT count(*)::int AS n FROM max_durable_execution_tasks WHERE tenant_id=$1 AND parent_task_id=$2', ['term1', w.root.id]), 0, 'uncommitted work is invisible');
  assert.equal((await q('SELECT pg_terminate_backend($1) AS t', [w.pid]))[0].t, true);
  const result = await w.exited;
  await w.blocker.query('ROLLBACK'); w.blocker.release();
  assert.equal(result.code, 2, `the worker reports a failure (${w.err()})`);
  assert.ok(/objective_admission_infrastructure_failure/.test(w.err()), `classified as infrastructure, not a business refusal: ${w.err()}`);
  assert.deepEqual(await counts('term1', w.root.id), ZERO, 'nothing was left behind');
  assert.equal(await n("SELECT count(*)::int AS n FROM max_durable_execution_task_events WHERE tenant_id='term1' AND event='objective_intervention'"), 0, 'an infrastructure failure is never recorded as a refusal');
  const retry = await A.admitObjectiveTasks(input('term1', w.root.id), opts());
  assert.equal(retry.admitted, true);
  assert.deepEqual(await counts('term1', w.root.id), FULL);
});

test('R1-D SIGKILL of the admitting process leaves no residue, consumes no budget and replays to the same result after restart', { timeout: 120000 }, async () => {
  const w = await blockedWorker('kill1', 'kill1');
  w.child.kill('SIGKILL');
  const result = await w.exited;
  assert.equal(result.signal, 'SIGKILL');
  await w.blocker.query('ROLLBACK'); w.blocker.release();
  for (let i = 0; i < 100 && (await q("SELECT 1 FROM pg_stat_activity WHERE datname=current_database() AND state='active' AND query ILIKE '%specialist_delegations%' AND pid<>pg_backend_pid()")).length; i += 1) await new Promise((r) => setTimeout(r, 50));
  assert.deepEqual(await counts('kill1', w.root.id), ZERO);
  const first = await A.admitObjectiveTasks(input('kill1', w.root.id), opts());
  assert.equal(first.admitted, true);
  assert.equal((await A.admitObjectiveTasks(input('kill1', w.root.id), opts())).replay, true);
  assert.deepEqual(await counts('kill1', w.root.id), FULL);
});

test('R1-D admission holds the root and objective locks for its whole transaction: neither can change underneath it', { timeout: 120000 }, async () => {
  const w = await blockedWorker('lock1', 'lock1');
  const objectiveId = String((await q('SELECT objective_id FROM max_durable_execution_tasks WHERE id=$1', [w.root.id]))[0].objective_id);
  const probe = await pool.connect();
  try {
    // The admitting transaction is blocked mid-flight; a competing writer must be unable to take the same rows.
    await probe.query('BEGIN');
    await assert.rejects(probe.query('SELECT id FROM max_durable_execution_tasks WHERE id=$1 FOR UPDATE NOWAIT', [w.root.id]), (e) => e.code === '55P03', 'the root row is locked FOR UPDATE');
    await probe.query('ROLLBACK'); await probe.query('BEGIN');
    await assert.rejects(probe.query('SELECT id FROM operator_objectives WHERE id::text=$1 FOR UPDATE NOWAIT', [objectiveId]), (e) => e.code === '55P03', 'the objective row is locked (a cancellation cannot interleave)');
    await probe.query('ROLLBACK');
    // A cancellation issued now simply waits; it cannot slip in between the objective read and the commit.
    await probe.query("SET lock_timeout = '700ms'");
    await assert.rejects(probe.query("UPDATE operator_objectives SET status='cancelled' WHERE id::text=$1", [objectiveId]), (e) => e.code === '55P03');
  } finally { await probe.query('ROLLBACK').catch(() => {}); probe.release(); }
  await w.blocker.query('ROLLBACK'); w.blocker.release(); // the held delegation row is released: the admission completes
  const result = await w.exited;
  assert.equal(result.code, 0, w.err());
  assert.deepEqual(await counts('lock1', w.root.id), FULL);
});

test('R1-D an infrastructure failure is distinguishable from a business refusal by code and by durable effect', async () => {
  const { root } = await newRoot('cls1');
  const businessError = await storeA.admitObjectivePlan({ tenantId: 'cls1', rootTaskId: root.id, plan: { bogus: true }, actor: actor('cls1') }).catch((e) => e);
  assert.ok(businessError instanceof Error);
  assert.notEqual(businessError.code, 'objective_admission_infrastructure_failure', 'a malformed plan is a business refusal');
  const dead = createTrackedPostgresPool({ connectionString: fixture.instance.connectionString, max: 2 });
  dead.on('error', () => {}); // idle clients killed by the server surface here, as in production pools
  extra.push(dead);
  const deadStore = createDurableExecutionOwnership(dead);
  const plan = (await A.previewObjectivePlan(input('cls1', root.id), opts())).plan;
  const clients = await Promise.all([dead.connect(), dead.connect()]);
  const pids = await Promise.all(clients.map(async (c) => (await c.query('SELECT pg_backend_pid() AS p')).rows[0].p));
  clients.forEach((c) => c.on('error', () => {}));
  clients.forEach((c) => c.release());
  await q('SELECT pg_terminate_backend(pid) FROM unnest($1::int[]) AS pid', [pids]);
  await new Promise((r) => setTimeout(r, 300));
  const infra = await deadStore.admitObjectivePlan({ tenantId: 'cls1', rootTaskId: root.id, plan, actor: actor('cls1') }).catch((e) => e);
  // Either the pool transparently replaced the dead connections (then the admission is a normal success), or the failure is classified.
  if (infra instanceof Error) assert.equal(infra.code, 'objective_admission_infrastructure_failure');
  else assert.equal(infra.admitted, true);
  assert.equal(await n("SELECT count(*)::int AS n FROM max_durable_execution_task_events WHERE tenant_id='cls1' AND event='objective_intervention'"), 0);
});
