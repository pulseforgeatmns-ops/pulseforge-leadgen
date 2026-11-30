'use strict';
/**
 * MAX-P0-005 Package C-R2 -- dedicated assertions for the mutants the independent C-R1 review left surviving.
 * Each test names the guard it pins (X-id from the review's survivor map) so a regression is traceable to the mutant it kills.
 * Real PostgreSQL; shapes the reviewed plan cannot express are built under session_replication_role='replica' (tests only).
 */
const { test, before, after } = require('node:test');
const assert = require('node:assert/strict');
const crypto = require('node:crypto');
const F = require('./helpers/maxObjectiveGraphFixtures');
const A = require('../packages/max/objectiveOrchestration/ObjectiveTaskAdmission');

const TRUSTED = Object.freeze({ trusted: true, sourceId: 'cls', failureClass: 'transient_provider_error', correctable: true });
const NONCORRECTABLE = Object.freeze({ trusted: true, sourceId: 'cls', failureClass: 'permanent_failure', correctable: false });
let fx;
before(async () => { fx = await F.setup('c-r2s-'); fx.source('src', 'verified'); fx.source('err', 'error'); fx.setClassification(NONCORRECTABLE); fx.setBudget({ allowed: false }); });
after(async () => { await fx.close(); });

const tryCode = async (fn) => { try { const r = await fn(); return { ok: true, r }; } catch (e) { return { ok: false, code: e.code, reason: e.reason, message: e.message }; } };
const failTask = async (o, id) => { const c = await fx.claimRun(o.tenantId, id); return fx.tasks.fail({ tenantId: o.tenantId, taskId: id, ownershipToken: c.ownershipToken, fenceEpoch: c.fenceEpoch, reason: 'x', retryable: false }); };
const decisions = (o) => fx.q(`SELECT e.detail->>'decision' AS decision, e.detail->>'reason' AS reason FROM max_durable_execution_task_events e
  WHERE e.tenant_id=$1 AND e.event='objective_correction_decision' AND e.task_id IN (SELECT id FROM max_durable_execution_tasks WHERE parent_task_id=$2)`, [o.tenantId, o.rootId]);
const addAction = (tenantId, taskId, state) => fx.withReplica((c) => c.query(
  `INSERT INTO max_external_action_claims (tenant_id, idempotency_key, action_kind, request_fingerprint, attempt, state, task_id, owner_token, claimed_at, updated_at, dispatch_attempted_at)
   VALUES ($1,$2,'test',$3,1,$4,$5,'raw-owner',now(),now(),CASE WHEN $4 = 'claimed' THEN NULL ELSE now() END)`, [tenantId, `act-${crypto.randomUUID()}`, crypto.randomBytes(32).toString('hex'), state, taskId]));

/* ---------------------------------------------------------------- X05 */
test('S-X05 a required step failing while a sibling may already have dispatched: the sibling ends ESCALATED (never cancelled)', async () => {
  const o = await fx.admitted('s-x05', F.contract());
  await fx.withReplica((c) => c.query("UPDATE max_durable_execution_tasks SET state='running', fence_epoch=1, ownership_token='t', lease_expires_at=now()+interval '1 hour' WHERE id=$1", [o.recommend]));
  await addAction(o.tenantId, o.recommend, 'dispatch_attempted');
  await failTask(o, o.observe);
  assert.equal(await fx.state(o.observe), 'failed');
  assert.equal(await fx.state(o.rootId), 'failed');
  assert.equal(await fx.state(o.recommend), 'escalated', 'a possibly dispatched task is escalated, never cancelled');
  const r = await fx.q('SELECT escalation_reason FROM max_durable_execution_tasks WHERE id=$1', [o.recommend]);
  assert.equal(r[0].escalation_reason, 'cancelled_after_dispatch');
  // control: a sibling with no dispatch is simply cancelled
  assert.equal(await fx.state(o.verify), 'cancelled');
});

/* ---------------------------------------------------------------- X07 */
test('S-X07 a verdict under a TERMINAL objective root is refused and changes nothing', async () => {
  const o = await fx.admitted('s-x07', F.contract());
  await fx.report(o.tenantId, o.observe);
  await fx.withReplica((c) => c.query("UPDATE max_durable_execution_tasks SET state='escalated', escalation_reason='forged' WHERE id=$1", [o.rootId]));
  const before = await fx.q('SELECT id, state FROM max_durable_execution_tasks WHERE tenant_id=$1 ORDER BY id', [o.tenantId]);
  const res = await tryCode(() => fx.verdict(o, o.observe, 'src'));
  assert.equal(res.ok, false); assert.equal(res.code, 'durable_task_state_conflict');
  assert.deepEqual(await fx.q('SELECT id, state FROM max_durable_execution_tasks WHERE tenant_id=$1 ORDER BY id', [o.tenantId]), before);
  assert.equal(await fx.n("SELECT count(*)::int AS n FROM max_durable_execution_task_events WHERE tenant_id=$1 AND event='objective_verdict_applied'", [o.tenantId]), 0);
});

/* ---------------------------------------------------------------- X08 */
test('S-X08 an ERROR verdict on a task with an unresolved external action consumes no attempt and changes nothing', async () => {
  const o = await fx.admitted('s-x08', F.contract());
  await fx.report(o.tenantId, o.observe);
  await addAction(o.tenantId, o.observe, 'outcome_unknown');
  const res = await tryCode(() => fx.verdict(o, o.observe, 'err'));
  assert.equal(res.ok, false); assert.equal(res.code, 'durable_task_external_action_unresolved');
  assert.equal(await fx.n("SELECT count(*)::int AS n FROM max_durable_execution_task_events WHERE task_id=$1 AND event IN ('objective_verification_error','objective_verification_exhausted')", [o.observe]), 0);
  assert.equal(await fx.state(o.observe), 'awaiting_verification');
});

/* ---------------------------------------------------------------- X10 / X12 / X13 */
async function correctOnce(o, id) {
  const r = await fx.tasks.requestCorrection({ tenantId: o.tenantId, rootTaskId: o.rootId, taskId: id });
  return r;
}
const lowRetries = (maxRetries) => F.contract({ plan: { maxSteps: 5, maxChildren: 6, maxReplans: 3, maxRetries } });

for (const maxRetries of [1, 2]) {
  test(`S-X10 maxRetries=${maxRetries} (below the global per-step cap 3) bounds corrections of one step: the ${maxRetries + 1}th is refused`, async () => {
    fx.setClassification(TRUSTED); fx.setBudget({ allowed: true });
    const o = await fx.admitted(`s-x10-${maxRetries}`, lowRetries(maxRetries));
    let head = o.observe;
    for (let i = 0; i < maxRetries; i += 1) {
      await failTask(o, head);
      const r = await correctOnce(o, head);
      assert.equal(r.created, true, `correction ${i + 1} is within the bound`);
      head = r.replacementTaskId;
    }
    await failTask(o, head);
    const refused = await tryCode(() => correctOnce(o, head));
    assert.equal(refused.ok, false);
    // Either the explicit request is refused with the reason, or settlement already persisted the irreversible decision and ended the objective.
    assert.ok(refused.reason === 'correction_limit_reached' || (await decisions(o)).some((d) => d.reason === 'correction_limit_reached'), JSON.stringify({ refused, d: await decisions(o) }));
    assert.equal(await fx.n('SELECT count(*)::int AS n FROM max_p005_objective_supersessions WHERE tenant_id=$1', [o.tenantId]), maxRetries);
  });
}

/** Copy a task as a fresh queued replacement (replica: the reviewed plan cannot express a second/forged correction). */
async function forgeReplacement(client, srcId, { ordinal, accepted = '1 second', key }) {
  const id = crypto.randomUUID();
  await client.query(`INSERT INTO max_durable_execution_tasks(id,tenant_id,objective_id,parent_task_id,logical_key,input_fingerprint,specialist,execution_scope,immutable_input,state,dependency_refs,deadline_at,retry_budget,accepted_at)
    SELECT $2,tenant_id,objective_id,parent_task_id,$3,md5(random()::text)||md5(random()::text),specialist,execution_scope,
      immutable_input||jsonb_build_object('delegationId',gen_random_uuid()::text,'correction',jsonb_build_object('ordinal',$4::int)),'queued',dependency_refs,deadline_at,retry_budget,
      accepted_at + $5::interval FROM max_durable_execution_tasks WHERE id=$1`, [srcId, id, key, ordinal, accepted]);
  return id;
}

test('S-X12 replay rejects a correction chain longer than min(3, maxRetries)', async () => {
  fx.setClassification(TRUSTED); fx.setBudget({ allowed: true });
  const o = await fx.admitted('s-x12', lowRetries(1));
  await failTask(o, o.observe);
  const r1 = (await correctOnce(o, o.observe)).replacementTaskId;
  await failTask(o, r1);
  await fx.withReplica(async (c) => {
    const r2 = await forgeReplacement(c, r1, { ordinal: 2, key: 'forged-2' });
    await c.query(`INSERT INTO max_p005_objective_supersessions(tenant_id,root_task_id,step_id,ordinal,superseded_task_id,replacement_task_id,reason) VALUES ($1,$2,'observe',2,$3,$4,'forged')`, [o.tenantId, o.rootId, r1, r2]);
  });
  const replay = await tryCode(() => A.admitObjectiveTasks({ tenantId: o.tenantId, rootTaskId: o.rootId, actor: F.actor(o.tenantId) }, { env: process.env, pool: fx.pool }));
  assert.equal(replay.ok, false); assert.equal(replay.code, 'objective_plan_inconsistent');
  assert.match(replay.message, /correction_limit/);
});

test('S-X11 replay rejects a forged correction history beyond the lifetime bound maxSteps + maxReplans (and beyond maxReplans)', async () => {
  fx.setClassification(NONCORRECTABLE); fx.setBudget({ allowed: false });
  const o = await fx.admitted('s-x11', F.contract({ plan: { maxSteps: 3, maxChildren: 6, maxReplans: 1, maxRetries: 4 } }));
  await failTask(o, o.observe);
  await fx.withReplica(async (c) => {
    // two forged corrections on one step: 3 plan children + 2 = 5 > maxSteps(3) + maxReplans(1); corrections 2 > maxReplans 1
    const a = await forgeReplacement(c, o.observe, { ordinal: 1, key: 'f1' });
    await c.query("UPDATE max_durable_execution_tasks SET state='failed' WHERE id=$1", [a]);
    const b = await forgeReplacement(c, a, { ordinal: 2, key: 'f2' });
    await c.query(`INSERT INTO max_p005_objective_supersessions(tenant_id,root_task_id,step_id,ordinal,superseded_task_id,replacement_task_id,reason) VALUES ($1,$2,'observe',1,$3,$4,'f'),($1,$2,'observe',2,$4,$5,'f')`, [o.tenantId, o.rootId, o.observe, a, b]);
  });
  const replay = await tryCode(() => A.admitObjectiveTasks({ tenantId: o.tenantId, rootTaskId: o.rootId, actor: F.actor(o.tenantId) }, { env: process.env, pool: fx.pool }));
  assert.equal(replay.ok, false); assert.equal(replay.code, 'objective_plan_inconsistent');
  assert.match(replay.message, /child_lifetime_limit/);
});

test('S-X13 an irreversible ineligible decision outlives a later change of classifier/budget: requestCorrection refuses with the persisted reason', async () => {
  fx.setClassification(NONCORRECTABLE); fx.setBudget({ allowed: false });
  const o = await fx.admitted('s-x13', F.contract());
  await failTask(o, o.observe);
  assert.deepEqual(await decisions(o), [{ decision: 'ineligible', reason: 'failure_class_not_correctable' }]);
  fx.setClassification(TRUSTED); fx.setBudget({ allowed: true });
  // Reach the decided-step check: a forged live root (the guard's terminal-root refusal is covered elsewhere).
  await fx.withReplica((c) => c.query("UPDATE max_durable_execution_tasks SET state='queued' WHERE id=$1", [o.rootId]));
  const later = await tryCode(() => correctOnce(o, o.observe));
  assert.equal(later.ok, false); assert.equal(later.code, 'objective_correction_ineligible');
  assert.equal(later.reason, 'ineligible', 'the persisted decision, not a fresh evaluation (the classifier now says correctable)');
  assert.equal(await fx.n('SELECT count(*)::int AS n FROM max_p005_objective_supersessions WHERE tenant_id=$1', [o.tenantId]), 0);
});

/* ---------------------------------------------------------------- X14 / X20 / X22 */
test('S-X14 progressObjective past the OBJECTIVE deadline escalates the root with deadline_exceeded and ends its children', async () => {
  const o = await fx.admitted('s-x14', F.contract());
  await fx.withReplica((c) => c.query("UPDATE max_durable_execution_tasks SET deadline_at=clock_timestamp()-interval '1 second' WHERE id=$1", [o.rootId]));
  const r = await fx.progress(o);
  assert.equal(r.terminal, true); assert.equal(r.rootState, 'escalated');
  assert.deepEqual(r.actions, [{ kind: 'root_terminal', reason: 'deadline_exceeded' }]);
  for (const k of ['observe', 'recommend', 'verify']) assert.ok(['cancelled', 'escalated'].includes(await fx.state(o.ids[k])));
});

test('S-X20 past a VERIFICATION deadline the recovery PLAN and the recovery itself both decide escalated / verification_deadline_exceeded', async () => {
  const o = await fx.admitted('s-x20', F.contract());
  await fx.report(o.tenantId, o.observe);
  await fx.withReplica((c) => c.query("UPDATE max_durable_execution_tasks SET deadline_at=clock_timestamp()-interval '1 second' WHERE id=$1", [o.observe]));
  const plan = await fx.tasks.planRecovery({ tenantId: o.tenantId });
  const planned = plan.find((p) => String(p.task.id) === String(o.observe));
  assert.ok(planned, 'the awaiting task is in the plan');
  assert.equal(planned.decision, 'escalated'); assert.equal(planned.reason, 'verification_deadline_exceeded');
  assert.equal(await fx.state(o.observe), 'awaiting_verification', 'planning changes nothing');
  const done = await fx.tasks.recoverExpired({ tenantId: o.tenantId });
  const acted = done.find((r) => String(r.id) === String(o.observe));
  assert.ok(acted, 'recovery acted on the awaiting task');
  const row = (await fx.q('SELECT state, escalation_reason, recovery_reason FROM max_durable_execution_tasks WHERE id=$1', [o.observe]))[0];
  assert.equal(row.state, 'escalated'); assert.equal(row.escalation_reason, 'verification_deadline_exceeded');
  const ev = await fx.q("SELECT detail FROM max_durable_execution_task_events WHERE task_id=$1 AND to_state='escalated' ORDER BY id DESC LIMIT 1", [o.observe]);
  assert.match(JSON.stringify(ev[0].detail), /verification_deadline_exceeded/);
});

test('S-X22 recovery SKIPS a family whose root lock is held: it returns promptly and leaves the task untouched, then recovers it once free', async () => {
  const o = await fx.admitted('s-x22', F.contract());
  await fx.report(o.tenantId, o.observe);
  await fx.withReplica((c) => c.query("UPDATE max_durable_execution_tasks SET deadline_at=clock_timestamp()-interval '1 second' WHERE id=$1", [o.observe]));
  const holder = await fx.pool.connect();
  try {
    await holder.query('BEGIN');
    await holder.query('SELECT id FROM max_durable_execution_tasks WHERE id=$1 FOR UPDATE', [o.rootId]);
    const timed = await Promise.race([
      fx.tasks.recoverExpired({ tenantId: o.tenantId }).then(() => 'returned'),
      new Promise((resolve) => setTimeout(() => resolve('blocked'), 3000)),
    ]);
    assert.equal(timed, 'returned', 'recovery must not wait on a busy family');
    assert.equal(await fx.state(o.observe), 'awaiting_verification');
  } finally { await holder.query('ROLLBACK').catch(() => {}); holder.release(); }
  await fx.tasks.recoverExpired({ tenantId: o.tenantId });
  assert.equal(await fx.state(o.observe), 'escalated');
});

/* ---------------------------------------------------------------- X17 / X15 (database supersession guard) */
async function dbSupersede(o, { replacementAge, ordinal = 1, superseded, rep }) {
  const c = await fx.pool.connect();
  try {
    await c.query('BEGIN');
    await c.query("SELECT set_config('max_p005.objective_correction', $1, true)", [String(o.rootId)]);
    await c.query(`INSERT INTO max_p005_objective_supersessions(tenant_id,root_task_id,step_id,ordinal,superseded_task_id,replacement_task_id,reason) VALUES ($1,$2,'observe',$3,$4,$5,'t')`, [o.tenantId, o.rootId, ordinal, superseded, rep]);
    await c.query('COMMIT'); return { ok: true };
  } catch (e) { await c.query('ROLLBACK').catch(() => {}); return { ok: false, message: e.message }; } finally { c.release(); }
}

test('S-X17 DB supersession guard: a replacement cannot predate the task it supersedes (and a later one is accepted)', async () => {
  const o = await fx.admitted('s-x17', F.contract());
  await fx.withReplica((c) => c.query("UPDATE max_durable_execution_tasks SET state='failed' WHERE id=$1", [o.observe]));
  let early; let later;
  await fx.withReplica(async (c) => { early = await forgeReplacement(c, o.observe, { ordinal: 1, accepted: '-1 hour', key: 'early' }); later = await forgeReplacement(c, o.observe, { ordinal: 1, accepted: '1 second', key: 'later' }); });
  const refused = await dbSupersede(o, { superseded: o.observe, rep: early });
  assert.equal(refused.ok, false); assert.match(refused.message, /cannot predate/);
  assert.deepEqual(await dbSupersede(o, { superseded: o.observe, rep: later }), { ok: true });
});

test('S-X15 DB supersession guard: the per-step limit is LEAST(3, maxRetries) at the database too', async () => {
  const o = await fx.admitted('s-x15', lowRetries(1));
  await fx.withReplica((c) => c.query("UPDATE max_durable_execution_tasks SET state='failed' WHERE id=$1", [o.observe]));
  let r1; let r2;
  await fx.withReplica(async (c) => { r1 = await forgeReplacement(c, o.observe, { ordinal: 1, key: 'r1' }); });
  assert.deepEqual(await dbSupersede(o, { superseded: o.observe, rep: r1 }), { ok: true });
  await fx.withReplica(async (c) => { await c.query("UPDATE max_durable_execution_tasks SET state='failed' WHERE id=$1", [r1]); r2 = await forgeReplacement(c, r1, { ordinal: 2, key: 'r2' }); });
  const refused = await dbSupersede(o, { superseded: r1, rep: r2, ordinal: 2 });
  assert.equal(refused.ok, false); assert.match(refused.message, /correction limit reached/);
});

/* ---------------------------------------------------------------- V01-V03 (legacy path values the statement log cannot see) */
test('S-V01 legacy path: a recovery_required task with dependency edges is never claimable', async () => {
  const a = (await fx.tasks.accept({ tenantId: 's-v01', logicalKey: 'a', specialist: 'scout', executionScope: { kind: 'standalone' }, immutableInput: { k: 'a' } })).task;
  const b = (await fx.tasks.accept({ tenantId: 's-v01', logicalKey: 'b', specialist: 'scout', executionScope: { kind: 'standalone' }, immutableInput: { k: 'b' }, dependencyTaskIds: [a.id] })).task;
  await fx.withReplica((c) => c.query("UPDATE max_durable_execution_tasks SET state='completed', completed_at=now() WHERE id=$1", [a.id]));
  await fx.withReplica((c) => c.query("UPDATE max_durable_execution_tasks SET state='recovery_required' WHERE id=$1", [b.id]));
  assert.equal(await fx.tasks.claimTask({ tenantId: 's-v01', taskId: b.id, ownerToken: 'x' }), null);
  assert.equal(await fx.tasks.claim({ tenantId: 's-v01', ownerToken: 'y' }), null);
});

test('S-V02 legacy path: a failed upstream blocks its dependents with the reason dependency_failed', async () => {
  const a = (await fx.tasks.accept({ tenantId: 's-v02', logicalKey: 'a', specialist: 'scout', executionScope: { kind: 'standalone' }, immutableInput: { k: 'a' } })).task;
  const b = (await fx.tasks.accept({ tenantId: 's-v02', logicalKey: 'b', specialist: 'scout', executionScope: { kind: 'standalone' }, immutableInput: { k: 'b' }, dependencyTaskIds: [a.id] })).task;
  const c = await fx.claimRun('s-v02', a.id);
  await fx.tasks.fail({ tenantId: 's-v02', taskId: a.id, ownershipToken: c.ownershipToken, fenceEpoch: c.fenceEpoch, reason: 'x', retryable: false });
  const row = (await fx.q('SELECT state, recovery_reason FROM max_durable_execution_tasks WHERE id=$1', [b.id]))[0];
  assert.equal(row.state, 'blocked_dependency'); assert.equal(row.recovery_reason, 'dependency_failed');
});

test('S-V03 legacy path: the retry budget ceiling is exactly 100', async () => {
  const mk = (n, retryBudget) => fx.tasks.accept({ tenantId: 's-v03', logicalKey: `r${n}`, specialist: 'scout', executionScope: { kind: 'standalone' }, immutableInput: { k: n }, retryBudget });
  assert.equal((await mk(1, 100)).task.retry_budget, 100);
  const over = await tryCode(() => mk(2, 101));
  assert.equal(over.ok, false); assert.equal(over.code, 'durable_task_invalid');
});
