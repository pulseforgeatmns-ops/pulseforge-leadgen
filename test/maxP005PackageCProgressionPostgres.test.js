'use strict';
/** MAX-P0-005 Package C: progression, verdict authority, aggregation and cascade (real PostgreSQL). */
const { test, before, after } = require('node:test');
const assert = require('node:assert/strict');
const F = require('./helpers/maxObjectiveGraphFixtures');
let fx;
before(async () => { fx = await F.setup('max-p005-c-prog-'); });
after(async () => { await fx.close(); });

const RUN = async (o, key) => { await fx.report(o.tenantId, o.ids[key]); };
async function verifyAll(o, keys, src = 'src') { for (const k of keys) { const r = await fx.verdict(o, o.ids[k], src); assert.equal(r.applied, true, k); } }

test('P-1 a specialist report is never verification: reported work leaves the root running', async () => {
  const o = await fx.admitted('c-p1'); fx.source('src');
  await RUN(o, 'observe');
  assert.equal(await fx.state(o.observe), 'awaiting_verification');
  await fx.progress(o);
  assert.notEqual(await fx.state(o.rootId), 'completed');
  assert.equal(await fx.state(o.recommend), 'blocked_dependency', 'dependents wait for a verified predecessor');
});

test('P-2 the full chain completes only through trusted verdicts, and the root is administered (never claimed)', async () => {
  const o = await fx.admitted('c-p2'); fx.source('src');
  assert.equal(await fx.tasks.claimTask({ tenantId: o.tenantId, taskId: o.rootId, ownerToken: 'x' }), null);
  for (const k of ['observe', 'recommend', 'verify']) { await RUN(o, k); await verifyAll(o, [k]); }
  assert.equal(await fx.state(o.rootId), 'completed');
  assert.equal((await fx.progress(o)).terminal, true);
});

test('P-3 an unregistered or untrusted verdict source has no authority', async () => {
  const o = await fx.admitted('c-p3'); await RUN(o, 'observe');
  await assert.rejects(fx.verdict(o, o.observe, 'nobody'), F.code('objective_verdict_source_untrusted'));
  fx.authority.resolveVerdictSource = (id) => ({ id, trusted: false, verify: async () => ({}) });
  await assert.rejects(fx.verdict(o, o.observe, 'x'), F.code('objective_verdict_source_untrusted'));
  fx.authority.resolveVerdictSource = (id) => fx.sources.get(id) || null;
  assert.equal(await fx.state(o.observe), 'awaiting_verification');
});

test('P-4 a verdict not bound to the exact tenant, task, result and source is never applied (Package D: it is a durable error attempt, not an application)', async () => {
  let i = 0;
  for (const tamper of [{ tenantId: 'other' }, { taskId: 'x' }, { rootTaskId: 'x' }, { sourceId: 'other' }, { resultFingerprint: 'f'.repeat(64) }, { objectiveId: '999999' }]) {
    const o = await fx.admitted(`c-p4-${i += 1}`); await RUN(o, 'observe');
    fx.source('t', 'verified', tamper);
    const r = await fx.verdict(o, o.observe, 't');
    assert.equal(r.applied, false, JSON.stringify(tamper)); assert.equal(r.outcome, 'error'); assert.equal(r.reasonCode, 'binding_invalid', JSON.stringify(tamper));
    assert.equal(await fx.state(o.observe), 'awaiting_verification');
    assert.equal(await fx.n("SELECT count(*) n FROM max_durable_execution_task_events WHERE task_id=$1 AND event='objective_verdict_applied'", [o.observe]), 0);
    assert.equal(await fx.n("SELECT count(*) n FROM max_durable_execution_task_events WHERE task_id=$1 AND event='objective_verification_error'", [o.observe]), 1);
  }
});

test('P-5 a fabricated verdict event or direct completion cannot complete a task', async () => {
  const o = await fx.admitted('c-p5'); await RUN(o, 'observe');
  await assert.rejects(fx.pool.query("UPDATE max_durable_execution_tasks SET state='completed', completed_at=now() WHERE id=$1", [o.observe]));
  assert.equal(await fx.state(o.observe), 'awaiting_verification');
  await assert.rejects(fx.tasks.verify({ tenantId: o.tenantId, taskId: o.observe, ownershipToken: 'x', fenceEpoch: 1, evidenceRefs: ['e'] }), (e) => true);
  assert.equal(await fx.state(o.observe), 'awaiting_verification');
});

test('P-6 a contradicted step with a trusted NON-correctable classification fails the root and kills the dead branch', async () => {
  const o = await fx.admitted('c-p6'); fx.source('bad', 'contradicted'); await RUN(o, 'observe');
  fx.setClassification({ trusted: true, sourceId: 'cls', failureClass: 'permanent', correctable: false });
  const r = await fx.verdict(o, o.observe, 'bad');
  assert.equal(r.outcome, 'contradicted');
  assert.equal(await fx.state(o.observe), 'failed');
  assert.equal(await fx.state(o.recommend), 'cancelled'); assert.equal(await fx.state(o.verify), 'cancelled');
  assert.equal(await fx.state(o.rootId), 'failed');
  fx.setClassification(null);
});

test('P-6b an UNTRUSTED or unknown failure classification escalates the root instead of failing or retrying it', async () => {
  const o = await fx.admitted('c-p6b'); fx.source('bad', 'contradicted'); await RUN(o, 'observe');
  await fx.verdict(o, o.observe, 'bad');
  assert.equal(await fx.state(o.observe), 'failed'); assert.equal(await fx.state(o.rootId), 'escalated');
  assert.equal(await fx.state(o.recommend), 'cancelled');
});

test('P-7 an unverifiable verdict escalates the step and the root', async () => {
  const o = await fx.admitted('c-p7'); fx.source('u', 'unverifiable'); await RUN(o, 'observe');
  await fx.verdict(o, o.observe, 'u');
  assert.equal(await fx.state(o.observe), 'escalated'); assert.equal(await fx.state(o.rootId), 'escalated');
});

test('P-8 verdict application is idempotent and a different source cannot rewrite it', async () => {
  const o = await fx.admitted('c-p8'); fx.source('a'); fx.source('b', 'contradicted'); await RUN(o, 'observe');
  assert.equal((await fx.verdict(o, o.observe, 'a')).replay, false);
  assert.equal((await fx.verdict(o, o.observe, 'a')).replay, true);
  await assert.rejects(fx.verdict(o, o.observe, 'b'), F.code('objective_verdict_conflict'));
  assert.equal(await fx.n("SELECT count(*) n FROM max_durable_execution_task_events WHERE task_id=$1 AND event='objective_verdict_applied'", [o.observe]), 1);
});

test('P-9 a verdict from another tenant context is refused', async () => {
  const a = await fx.admitted('c-p9a'); const b = await fx.admitted('c-p9b'); fx.source('src'); await RUN(a, 'observe');
  await assert.rejects(fx.tasks.applyVerdict({ tenantId: b.tenantId, rootTaskId: b.rootId, taskId: a.observe, sourceId: 'src', attemptKey: 'x' }), (e) => /invalid|not a child/.test(e.message));
  assert.equal(await fx.state(a.observe), 'awaiting_verification');
});

test('P-10 cancelling the root cascades to every child, with the flags off', async () => {
  const o = await fx.admitted('c-p10');
  const saved = process.env.MAX_AUTONOMOUS_OBJECTIVES; process.env.MAX_AUTONOMOUS_OBJECTIVES = 'false';
  try {
    await assert.rejects(fx.progress(o), F.code('objective_progression_disabled'));
    await fx.tasks.cancel({ tenantId: o.tenantId, taskId: o.rootId, reason: 'operator_cancel' });
  } finally { process.env.MAX_AUTONOMOUS_OBJECTIVES = saved; }
  assert.equal(await fx.state(o.rootId), 'cancelled');
  for (const k of ['observe', 'recommend', 'verify']) assert.equal(await fx.state(o.ids[k]), 'cancelled');
  await assert.rejects(fx.pool.query("UPDATE max_durable_execution_tasks SET state='queued' WHERE id=$1", [o.observe]));
});

test('P-11 no task can be claimed or inserted beneath a terminal root', async () => {
  const o = await fx.admitted('c-p11');
  await fx.tasks.cancel({ tenantId: o.tenantId, taskId: o.rootId, reason: 'operator_cancel' });
  assert.equal(await fx.tasks.claimTask({ tenantId: o.tenantId, taskId: o.observe, ownerToken: 'z' }), null);
  await assert.rejects(fx.pool.query(`INSERT INTO max_durable_execution_tasks(id,tenant_id,objective_id,parent_task_id,logical_key,input_fingerprint,specialist,execution_scope,immutable_input,state)
    VALUES (gen_random_uuid(),$1,$2,$3,'late','${'a'.repeat(64)}','scout','{"kind":"objective_orchestration","role":"step"}'::jsonb,'{}'::jsonb,'queued')`, [o.tenantId, String(o.objective.id), o.rootId]));
});

test('P-12 the database itself refuses an owned root, an unaggregated completion and a terminal root over live children', async () => {
  const o = await fx.admitted('c-p12');
  await assert.rejects(fx.pool.query("UPDATE max_durable_execution_tasks SET state='claimed', ownership_token='t', fence_epoch=1, lease_expires_at=now()+interval '1 minute' WHERE id=$1", [o.rootId]), /administered/);
  await assert.rejects(fx.pool.query("UPDATE max_durable_execution_tasks SET state='cancelled' WHERE id=$1", [o.rootId]), /terminal children/);
  await fx.withReplica(async (c) => { for (const k of ['observe', 'recommend', 'verify']) await c.query("UPDATE max_durable_execution_tasks SET state='cancelled' WHERE id=$1", [o.ids[k]]); });
  await assert.rejects(fx.pool.query("UPDATE max_durable_execution_tasks SET state='completed', completed_at=now() WHERE id=$1", [o.rootId]), /verified aggregation|every effective step/);
  assert.equal(await fx.state(o.rootId), 'queued');
});

test('P-12b the root aggregation capability is required even when every child is already completed', async () => {
  const o = await fx.admitted('c-p12b');
  await fx.withReplica(async (c) => { for (const k of ['observe', 'recommend', 'verify']) await c.query("UPDATE max_durable_execution_tasks SET state='completed', completed_at=now() WHERE id=$1", [o.ids[k]]); });
  await assert.rejects(fx.pool.query("UPDATE max_durable_execution_tasks SET state='completed', completed_at=now() WHERE id=$1", [o.rootId]), /verified aggregation/);
  assert.equal(await fx.state(o.rootId), 'queued');
});

test('P-13 only a failed step can be superseded (database level), even for an otherwise well-formed replacement', async () => {
  const TRUSTED = { trusted: true, sourceId: 'cls', failureClass: 'transient_provider_error', correctable: true };
  const o = await fx.admitted('c-p13'); fx.setClassification(TRUSTED); fx.setBudget({ allowed: true });
  const c = await fx.claimRun(o.tenantId, o.observe);
  await fx.tasks.fail({ tenantId: o.tenantId, taskId: o.observe, ownershipToken: c.ownershipToken, fenceEpoch: c.fenceEpoch, reason: 'x', retryable: false });
  const r1 = (await fx.tasks.requestCorrection({ tenantId: o.tenantId, rootTaskId: o.rootId, taskId: o.observe })).replacementTaskId;
  fx.setClassification(null); fx.setBudget(null);
  // a well-formed second replacement, inserted under replica role only to build the shape; the supersession itself runs with all guards on
  await fx.withReplica((cl) => cl.query(`INSERT INTO max_durable_execution_tasks(id,tenant_id,objective_id,parent_task_id,logical_key,input_fingerprint,specialist,execution_scope,immutable_input,state,dependency_refs,deadline_at,retry_budget,accepted_at)
    SELECT gen_random_uuid(),tenant_id,objective_id,parent_task_id,logical_key||'#x2',input_fingerprint,specialist,execution_scope,immutable_input||jsonb_build_object('delegationId',gen_random_uuid()::text),state,dependency_refs,deadline_at,retry_budget,now()+interval '1 second' FROM max_durable_execution_tasks WHERE id=$1`, [r1]));
  const r2 = (await fx.q("SELECT id FROM max_durable_execution_tasks WHERE tenant_id=$1 AND logical_key LIKE '%#x2'", [o.tenantId]))[0].id;
  const cl = await fx.pool.connect();
  try {
    await cl.query('BEGIN'); await cl.query("SELECT set_config('max_p005.objective_correction', $1, true)", [o.rootId]);
    await assert.rejects(cl.query(`INSERT INTO max_p005_objective_supersessions(tenant_id,root_task_id,step_id,ordinal,superseded_task_id,replacement_task_id,reason) VALUES($1,$2,'observe',2,$3,$4,'x')`,
      [o.tenantId, o.rootId, r1, r2]), /only a failed step/);
  } finally { await cl.query('ROLLBACK').catch(() => {}); cl.release(); }
  assert.equal(await fx.n('SELECT count(*) n FROM max_p005_objective_supersessions WHERE tenant_id=$1', [o.tenantId]), 1);
});
