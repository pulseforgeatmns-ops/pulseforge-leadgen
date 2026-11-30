'use strict';
/**
 * MAX-P0-005 Package C-R1 (R1-D): acceptance coverage that earlier suites only touched indirectly:
 * C-2 stepwise lifecycle matrix, C-3 concurrent idempotent progression, C-5 chain + diamond propagation,
 * C-6 optional edges (behaviour and database refusals), C-7 cancellation paths and stale-owner fencing,
 * C-12 composite-FK / tenant isolation negatives. Graph shapes the reviewed plan cannot express are built only
 * under session_replication_role = replica (shape construction); every behaviour under test runs with all guards on.
 */
const { test, before, after } = require('node:test');
const assert = require('node:assert/strict');
const F = require('./helpers/maxObjectiveGraphFixtures');
const H = require('./helpers/maxObjectiveGraphHarness');
let fx;
before(async () => { fx = await F.setup('max-p005-c-r1-acc-'); fx.source('src', 'verified'); });
after(async () => { await fx.close(); });

const TRUSTED = { trusted: true, sourceId: 'cls', failureClass: 'transient_provider_error', correctable: true };
const NONCORR = { trusted: true, sourceId: 'cls', failureClass: 'permanent_failure', correctable: false };
const states = async (o, keys = ['observe', 'recommend', 'verify']) => Promise.all(keys.map((k) => fx.state(o.ids[k])));
const failTask = async (o, id) => { const c = await fx.claimRun(o.tenantId, id); await fx.tasks.fail({ tenantId: o.tenantId, taskId: id, ownershipToken: c.ownershipToken, fenceEpoch: c.fenceEpoch, reason: 'x', retryable: false }); };

test('D-C2 stepwise lifecycle matrix: promotion happens exactly when the required dependency is VERIFIED', async () => {
  const o = await fx.admitted('r1d-c2'); fx.setClassification(null); fx.setBudget(null);
  assert.deepEqual(await states(o), ['queued', 'blocked_dependency', 'blocked_dependency']);
  assert.equal(await fx.tasks.claimTask({ tenantId: o.tenantId, taskId: o.recommend, ownerToken: 'x' }), null, 'a blocked step cannot be claimed');
  const c = await fx.claimRun(o.tenantId, o.observe);
  assert.deepEqual(await states(o), ['running', 'blocked_dependency', 'blocked_dependency']);
  await fx.tasks.reportCompletion({ ...c, resultRef: { ok: true }, evidenceRefs: ['specialist:ref'] });
  await fx.progress(o); await fx.progress(o);
  assert.deepEqual(await states(o), ['awaiting_verification', 'blocked_dependency', 'blocked_dependency'], 'a report never promotes a step dependent');
  assert.equal(await fx.tasks.claimTask({ tenantId: o.tenantId, taskId: o.recommend, ownerToken: 'x' }), null);
  await fx.verdict(o, o.observe); await fx.progress(o);
  assert.deepEqual(await states(o), ['completed', 'queued', 'blocked_dependency']);
  await fx.report(o.tenantId, o.recommend); await fx.progress(o);
  const [, r, v] = await states(o);
  assert.equal(r, 'awaiting_verification');
  assert.equal(v, 'queued', 'only the VERIFIER may read a reported (not yet verified) predecessor');
  await fx.verdict(o, o.recommend); await fx.report(o.tenantId, o.verify); await fx.verdict(o, o.verify); await fx.progress(o);
  assert.deepEqual(await states(o), ['completed', 'completed', 'completed']);
  assert.equal(await fx.state(o.rootId), 'completed');
});

test('D-C3 twelve concurrent identical progression passes converge to exactly the state one pass produces', async () => {
  const mk = async (id) => { const o = await fx.admitted(id); await fx.report(o.tenantId, o.observe); await fx.verdict(o, o.observe);
    await fx.withReplica((cl) => cl.query("UPDATE max_durable_execution_tasks SET state='blocked_dependency' WHERE id=$1", [o.recommend])); return o; };
  const a = await mk('r1d-c3a'); const b = await mk('r1d-c3b');
  await fx.progress(b);
  const rs = await Promise.allSettled(Array.from({ length: 12 }, () => fx.progress(a)));
  for (const r of rs) if (r.status === 'rejected') assert.equal(r.reason.code, 'objective_progression_busy');
  await fx.progress(a);
  assert.deepEqual(await H.snapshot(fx.q, a.tenantId, a.rootId), await H.snapshot(fx.q, b.tenantId, b.rootId));
  assert.equal((await states(a))[1], 'queued');
});

/**
 * Join shape  observe --\
 *                        +--> recommend (join)       built only as shape under replica role. The store's own replay check
 *             extra   --/                              (verifyAdmittedPlan) correctly refuses to progress such a graph, so
 * the join is exercised at the claim-readiness boundary (SQL) here and in the pure progression suite (U-7/U-8).
 */
async function joinShape(id) {
  const o = await fx.admitted(id);
  await fx.withReplica(async (cl) => {
    await cl.query(`INSERT INTO max_durable_execution_tasks(id,tenant_id,objective_id,parent_task_id,logical_key,input_fingerprint,specialist,execution_scope,immutable_input,state,dependency_refs,deadline_at,retry_budget,accepted_at)
      SELECT gen_random_uuid(),tenant_id,objective_id,parent_task_id,logical_key||'#extra',input_fingerprint,specialist,jsonb_set(execution_scope,'{stepId}','"extra"'),immutable_input||jsonb_build_object('delegationId',gen_random_uuid()::text),'queued',dependency_refs,deadline_at,retry_budget,now()+interval '1 second'
      FROM max_durable_execution_tasks WHERE id=$1`, [o.observe]);
    const extra = (await cl.query("SELECT id FROM max_durable_execution_tasks WHERE tenant_id=$1 AND logical_key LIKE '%#extra'", [o.tenantId])).rows[0].id;
    o.ids.extra = extra;
    await cl.query('INSERT INTO max_durable_execution_task_dependencies(tenant_id,task_id,depends_on_task_id) VALUES ($1,$2,$3)', [o.tenantId, o.recommend, extra]);
  });
  return o;
}
const force = (id, state) => fx.withReplica((cl) => cl.query(
  `UPDATE max_durable_execution_tasks SET state=$2::text, ownership_token = CASE WHEN $2::text IN ('claimed','running') THEN 'forced' END,
     lease_expires_at = CASE WHEN $2::text IN ('claimed','running') THEN now() + interval '1 hour' END WHERE id=$1`, [id, state]));
const claimable = async (o, id) => { const c = await fx.tasks.claimTask({ tenantId: o.tenantId, taskId: id, ownerToken: 'probe' }); return !!c; };

test('D-C5a join readiness: the join is claimable only when BOTH required branches are completed (a failed or running branch blocks it)', async () => {
  const o = await joinShape('r1d-c5a'); await force(o.recommend, 'queued');
  const attempt = async (obs, ext) => { await force(o.observe, obs); await force(o.ids.extra, ext); await force(o.recommend, 'queued'); return claimable(o, o.recommend); };
  assert.equal(await attempt('completed', 'running'), false);
  assert.equal(await attempt('running', 'completed'), false);
  assert.equal(await attempt('completed', 'awaiting_verification'), false, 'a reported branch is not a verified branch');
  assert.equal(await attempt('completed', 'failed'), false);
  assert.equal(await attempt('cancelled', 'completed'), false);
  assert.equal(await attempt('completed', 'completed'), true);
});

test('D-C5c chain: a dead head propagates to every descendant and nothing downstream is claimable', async () => {
  const o = await fx.admitted('r1d-c5c'); fx.setClassification(NONCORR); fx.setBudget({ allowed: false });
  await failTask(o, o.observe);
  assert.deepEqual(await states(o), ['failed', 'cancelled', 'cancelled']);
  for (const k of ['recommend', 'verify']) assert.equal(await fx.tasks.claimTask({ tenantId: o.tenantId, taskId: o.ids[k], ownerToken: 'x' }), null);
});

const makeOptional = (o, task, dep) => fx.withReplica((cl) => cl.query("INSERT INTO max_p005_objective_edge_requirements(tenant_id,task_id,depends_on_task_id,requirement) VALUES ($1,$2,$3,'optional')", [o.tenantId, task, dep]));
test('D-C6a claim readiness: a dead OPTIONAL dependency is skipped; the same shape with a REQUIRED edge stays blocked', async () => {
  const opt = await fx.admitted('r1d-c6a-opt'); const req = await fx.admitted('r1d-c6a-req');
  await makeOptional(opt, opt.recommend, opt.observe);
  for (const o of [opt, req]) { await force(o.observe, 'cancelled'); await force(o.recommend, 'queued'); }
  assert.equal(await claimable(opt, opt.recommend), true, 'dead optional dependency does not block');
  assert.equal(await claimable(req, req.recommend), false, 'dead required dependency blocks');
});

test('D-C6b claim readiness: an optional dependency that is still live (or merely reported) blocks until it is terminal', async () => {
  const o = await fx.admitted('r1d-c6b'); await makeOptional(o, o.recommend, o.observe);
  for (const live of ['queued', 'running', 'awaiting_verification']) { await force(o.observe, live); await force(o.recommend, 'queued'); assert.equal(await claimable(o, o.recommend), false, live); }
  for (const done of ['completed', 'failed', 'escalated']) { await force(o.observe, done); await force(o.recommend, 'queued'); assert.equal(await claimable(o, o.recommend), true, done); }
});

test('D-C6c the database refuses an optional requirement outside the objective graph (non-objective tasks, cross-root, cross-tenant, no capability)', async () => {
  const a = await fx.admitted('r1d-c6c-a'); const b = await fx.admitted('r1d-c6c-b');
  const attempt = async (tenant, task, dep, root, { capability = true } = {}) => {
    const cl = await fx.pool.connect();
    try {
      await cl.query('BEGIN'); if (capability) await cl.query("SELECT set_config('max_p005.objective_edge_policy', $1, true)", [root]);
      await cl.query("INSERT INTO max_p005_objective_edge_requirements(tenant_id,task_id,depends_on_task_id,requirement) VALUES ($1,$2,$3,'optional')", [tenant, task, dep]);
      await cl.query('COMMIT'); return 'accepted';
    } catch (e) { await cl.query('ROLLBACK').catch(() => {}); return e.code || e.message; } finally { cl.release(); }
  };
  // plain (non-objective) tasks with a real dependency edge
  const plain = async (k) => (await fx.tasks.accept({ tenantId: 'r1d-c6c-plain', logicalKey: k, specialist: 'scout', executionScope: { kind: 'standalone' }, immutableInput: { k } })).task.id;
  const p1 = await plain('p1'); const p2 = await plain('p2');
  await fx.withReplica((cl) => cl.query('INSERT INTO max_durable_execution_task_dependencies(tenant_id,task_id,depends_on_task_id) VALUES ($1,$2,$3)', ['r1d-c6c-plain', p2, p1]));
  assert.notEqual(await attempt('r1d-c6c-plain', p2, p1, a.rootId), 'accepted', 'non-objective tasks');
  assert.notEqual(await attempt(a.tenantId, a.recommend, a.observe, a.rootId, { capability: false }), 'accepted', 'no capability');
  assert.notEqual(await attempt(a.tenantId, a.recommend, a.observe, b.rootId), 'accepted', 'capability of another root');
  await fx.withReplica((cl) => cl.query('INSERT INTO max_durable_execution_task_dependencies(tenant_id,task_id,depends_on_task_id) VALUES ($1,$2,$3)', [a.tenantId, a.recommend, b.observe]));
  assert.notEqual(await attempt(a.tenantId, a.recommend, b.observe, a.rootId), 'accepted', 'cross-root edge');
  assert.equal(await fx.n('SELECT count(*) n FROM max_p005_objective_edge_requirements WHERE tenant_id = ANY($1)', [[a.tenantId, b.tenantId, 'r1d-c6c-plain']]), 0);
  assert.equal(await attempt(a.tenantId, a.verify, a.recommend, a.rootId), 'accepted', 'positive control: a legitimate in-root edge IS accepted with the capability');
});

test('D-C7a cancelIfQueued: a queued root cascades to every child; a queued child settles the family; a started root is untouched', async () => {
  const o = await fx.admitted('r1d-c7a');
  const r = await fx.tasks.cancelIfQueued({ tenantId: o.tenantId, taskId: o.rootId, reason: 'before_start' });
  assert.equal(r.state, 'cancelled');
  assert.deepEqual(await states(o), ['cancelled', 'cancelled', 'cancelled']);
  const p = await fx.admitted('r1d-c7a2'); fx.setClassification(NONCORR); fx.setBudget({ allowed: false });
  await fx.tasks.cancelIfQueued({ tenantId: p.tenantId, taskId: p.observe, reason: 'child' });
  assert.equal(await fx.state(p.observe), 'cancelled');
  assert.equal(await fx.state(p.recommend), 'cancelled', 'dependents of a cancelled required step are terminalized');
  const started = await fx.admitted('r1d-c7a3'); await fx.claimRun(started.tenantId, started.observe); await fx.tasks.cancel({ tenantId: started.tenantId, taskId: started.rootId, reason: 'x' });
  assert.equal(await fx.tasks.cancelIfQueued({ tenantId: started.tenantId, taskId: started.rootId }), null, 'a root that is no longer queued is untouched');
});

test('D-C7b a worker that held a child when the root was cancelled is fenced out (durable_task_fenced) and cannot report or fail', async () => {
  const o = await fx.admitted('r1d-c7b'); const c = await fx.claimRun(o.tenantId, o.observe);
  await fx.tasks.cancel({ tenantId: o.tenantId, taskId: o.rootId, reason: 'operator' });
  await assert.rejects(fx.tasks.reportCompletion({ ...c, resultRef: { ok: 1 }, evidenceRefs: ['x'] }), F.code('durable_task_fenced'));
  await assert.rejects(fx.tasks.fail({ ...c, reason: 'x', retryable: false }), F.code('durable_task_fenced'));
  await assert.rejects(fx.tasks.heartbeat({ ...c }), F.code('durable_task_fenced'));
  assert.equal(await fx.state(o.observe), 'cancelled');
});

test('D-C7c direct SQL cannot end a root over live children nor revive a cancelled child', async () => {
  const o = await fx.admitted('r1d-c7c');
  await assert.rejects(fx.pool.query("UPDATE max_durable_execution_tasks SET state='cancelled' WHERE id=$1", [o.rootId]));
  await assert.rejects(fx.pool.query("UPDATE max_durable_execution_tasks SET state='failed' WHERE id=$1", [o.rootId]));
  assert.equal(await fx.state(o.rootId), 'queued');
  await fx.tasks.cancel({ tenantId: o.tenantId, taskId: o.rootId, reason: 'x' });
  await assert.rejects(fx.pool.query("UPDATE max_durable_execution_tasks SET state='queued' WHERE id=$1", [o.recommend]));
});

test('D-C12a Package C tables carry composite tenant-scoped foreign keys', async () => {
  const fks = await fx.q(`SELECT conrelid::regclass::text AS tbl, array_length(conkey,1) AS cols, pg_get_constraintdef(oid) AS def FROM pg_constraint
    WHERE contype='f' AND conrelid IN ('max_p005_objective_supersessions'::regclass,'max_p005_objective_edge_requirements'::regclass)`);
  assert.ok(fks.length >= 4);
  for (const f of fks) { assert.ok(f.cols >= 2 && /tenant_id/.test(f.def), `${f.tbl}: ${f.def} is not tenant-scoped`); }
});

test('D-C12b cross-tenant supersessions and requirements are refused; every public Package C call is tenant-scoped', async () => {
  const a = await fx.admitted('r1d-c12-a'); const b = await fx.admitted('r1d-c12-b');
  fx.setClassification(TRUSTED); fx.setBudget({ allowed: true }); await failTask(a, a.observe);
  const cl = await fx.pool.connect();
  try {
    await cl.query('BEGIN'); await cl.query("SELECT set_config('max_p005.objective_correction', $1, true)", [a.rootId]);
    await assert.rejects(cl.query("INSERT INTO max_p005_objective_supersessions(tenant_id,root_task_id,step_id,ordinal,superseded_task_id,replacement_task_id,reason) VALUES ($1,$2,'observe',1,$3,$4,'x')", [a.tenantId, a.rootId, a.observe, b.recommend]));
  } finally { await cl.query('ROLLBACK').catch(() => {}); cl.release(); }
  await assert.rejects(fx.tasks.requestCorrection({ tenantId: b.tenantId, rootTaskId: a.rootId, taskId: a.observe }));
  await assert.rejects(fx.tasks.progressObjective({ tenantId: b.tenantId, rootTaskId: a.rootId }));
  await assert.rejects(fx.tasks.applyVerdict({ tenantId: b.tenantId, rootTaskId: a.rootId, taskId: a.observe, sourceId: 'src', attemptKey: 'x' }));
  await assert.rejects(fx.tasks.requestCorrection({ tenantId: a.tenantId, rootTaskId: a.rootId, taskId: b.observe }));
  assert.equal(await fx.n('SELECT count(*) n FROM max_p005_objective_supersessions WHERE tenant_id = ANY($1)', [[a.tenantId, b.tenantId]]), 0);
});
