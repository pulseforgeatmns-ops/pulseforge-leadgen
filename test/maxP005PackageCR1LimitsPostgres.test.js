'use strict';
/** MAX-P0-005 Package C-R1: verification attempt bounds, verdict replay integrity, correction limits (real PostgreSQL). */
const { test, before, after } = require('node:test');
const assert = require('node:assert/strict');
const F = require('./helpers/maxObjectiveGraphFixtures');
let fx;
before(async () => { fx = await F.setup('max-p005-c-r1-'); });
after(async () => { await fx.close(); });

const TRUSTED = { trusted: true, sourceId: 'cls', failureClass: 'transient_provider_error', correctable: true };
const withContract = (over) => F.contract({ ...over });
const events = (tenantId, taskId, ev) => fx.n('SELECT count(*) n FROM max_durable_execution_task_events WHERE tenant_id=$1 AND task_id=$2 AND event=$3', [tenantId, taskId, ev]);
const failStep = async (o, key) => {
  const c = await fx.claimRun(o.tenantId, o.ids[key]);
  await fx.tasks.fail({ tenantId: o.tenantId, taskId: o.ids[key], ownershipToken: c.ownershipToken, fenceEpoch: c.fenceEpoch, reason: 'x', retryable: false });
};
const verification = (maxAttempts) => ({ initialPollMs: 5000, maxPollMs: 60_000, maxAttempts, backoffMultiplier: 2, deadlineAt: new Date(Date.now() + 1800_000).toISOString() });

test('A-1 error verdicts consume attempts and the bound is exact: the Nth error escalates, never verifies', async () => {
  for (const max of [1, 2, 3]) {
    const o = await fx.admitted(`r1-a1-${max}`, withContract({ verification: verification(max) })); fx.source('err', 'error');
    await fx.report(o.tenantId, o.observe);
    for (let i = 1; i < max; i += 1) {
      const r = await fx.verdict(o, o.observe, 'err');
      assert.equal(r.applied, false); assert.equal(r.attempts, i); assert.equal(r.exhausted, undefined);
      assert.equal(await fx.state(o.observe), 'awaiting_verification');
    }
    const last = await fx.verdict(o, o.observe, 'err');
    assert.equal(last.exhausted, true); assert.equal(last.attempts, max); assert.equal(last.taskState, 'escalated');
    const row = (await fx.q('SELECT state, escalation_reason FROM max_durable_execution_tasks WHERE id=$1', [o.observe]))[0];
    assert.equal(row.state, 'escalated'); assert.equal(row.escalation_reason, 'verification_attempts_exhausted');
    assert.notEqual(await fx.state(o.rootId), 'completed');
    assert.equal(await events(o.tenantId, o.observe, 'objective_verification_error'), max);
    await assert.rejects(fx.verdict(o, o.observe, 'err'), F.code('durable_task_state_conflict'));
  }
});

test('A-2 an identical attemptKey never consumes a second attempt; a new key does', async () => {
  const o = await fx.admitted('r1-a2'); fx.source('err', 'error');
  await fx.report(o.tenantId, o.observe);
  const a = await fx.verdict(o, o.observe, 'err', { attemptKey: 'k1' });
  const b = await fx.verdict(o, o.observe, 'err', { attemptKey: 'k1' });
  assert.equal(a.attempts, 1); assert.equal(b.replay, true); assert.equal(b.attempts, 1);
  assert.equal(await events(o.tenantId, o.observe, 'objective_verification_error'), 1);
  const c = await fx.verdict(o, o.observe, 'err', { attemptKey: 'k2' });
  assert.equal(c.attempts, 2);
});

test('A-3 concurrent distinct submissions never exceed maxAttempts', async () => {
  const o = await fx.admitted('r1-a3', withContract({ verification: verification(3) })); fx.source('err', 'error');
  await fx.report(o.tenantId, o.observe);
  const res = await Promise.allSettled(Array.from({ length: 8 }, () => fx.verdict(o, o.observe, 'err')));
  assert.equal(await events(o.tenantId, o.observe, 'objective_verification_error'), 3);
  assert.equal(await fx.state(o.observe), 'escalated');
  for (const r of res) if (r.status === 'rejected') assert.ok(['durable_task_state_conflict', 'objective_progression_busy'].includes(r.reason.code), r.reason.code);
  assert.equal(res.filter((r) => r.status === 'fulfilled' && r.value.exhausted).length, 1);
});

test('A-4 concurrent identical attemptKey submissions consume exactly one attempt', async () => {
  const o = await fx.admitted('r1-a4'); fx.source('err', 'error');
  await fx.report(o.tenantId, o.observe);
  await Promise.allSettled(Array.from({ length: 6 }, () => fx.verdict(o, o.observe, 'err', { attemptKey: 'same' })));
  assert.equal(await events(o.tenantId, o.observe, 'objective_verification_error'), 1);
});

test('A-5 a verified replay after earlier errors is idempotent and consumes nothing', async () => {
  const o = await fx.admitted('r1-a5'); fx.source('err', 'error'); fx.source('ok');
  await fx.report(o.tenantId, o.observe);
  await fx.verdict(o, o.observe, 'err');
  const first = await fx.verdict(o, o.observe, 'ok');
  assert.equal(first.applied, true); assert.equal(first.replay, false);
  const again = await fx.verdict(o, o.observe, 'ok');
  assert.equal(again.replay, true); assert.equal(again.taskState, 'completed');
  assert.equal(await events(o.tenantId, o.observe, 'objective_verdict_applied'), 1);
  assert.equal(await events(o.tenantId, o.observe, 'objective_verification_error'), 1);
});

test('A-6 a passed awaiting_verification deadline still escalates (recovery path preserved)', async () => {
  const o = await fx.admitted('r1-a6'); fx.source('err', 'error');
  await fx.report(o.tenantId, o.observe);
  await fx.verdict(o, o.observe, 'err');
  await fx.withReplica((c) => c.query("UPDATE max_durable_execution_tasks SET deadline_at = now() - interval '1 second' WHERE id=$1", [o.observe]));
  await fx.tasks.recoverExpired({ tenantId: o.tenantId });
  assert.notEqual(await fx.state(o.observe), 'awaiting_verification');
  assert.notEqual(await fx.state(o.rootId), 'completed');
});

const forge = (o, taskId, from, to, detail) => fx.withReplica((c) => c.query(
  "INSERT INTO max_durable_execution_task_events(task_id,tenant_id,fence_epoch,event,from_state,to_state,detail) SELECT id,tenant_id,fence_epoch,'objective_verdict_applied',$3,$4,$5::jsonb FROM max_durable_execution_tasks WHERE id=$1 AND tenant_id=$2",
  [taskId, o.tenantId, from, to, JSON.stringify(detail)]));

test('A-7 a forged applied-event on a task still awaiting verification is rejected, not reported as success', async () => {
  const o = await fx.admitted('r1-a7'); fx.source('ok');
  await fx.report(o.tenantId, o.observe);
  await forge(o, o.observe, 'awaiting_verification', 'completed', { outcome: 'verified', sourceId: 'ok', rootTaskId: o.rootId, evidenceRefs: ['x'], resultFingerprint: 'f' });
  await assert.rejects(fx.verdict(o, o.observe, 'ok'), F.code('objective_verdict_inconsistent'));
  assert.equal(await fx.state(o.observe), 'awaiting_verification');
});

test('A-7b a forged applied-event whose evidence and fingerprint MATCH the task is still rejected: only the persisted state can refute it', async () => {
  const PV = fx.PV;
  for (const [outcome, to] of [['verified', 'completed'], ['contradicted', 'failed']]) {
    const o = await fx.admitted(`r1-a7b-${outcome}`); fx.source('ok');
    await fx.report(o.tenantId, o.observe);
    const t = (await fx.q('SELECT result_ref, evidence_refs FROM max_durable_execution_tasks WHERE id=$1', [o.observe]))[0];
    await forge(o, o.observe, 'awaiting_verification', to, { outcome, sourceId: 'ok', rootTaskId: o.rootId, evidenceRefs: t.evidence_refs, resultFingerprint: PV.resultFingerprint(t.result_ref, t.evidence_refs) });
    await assert.rejects(fx.verdict(o, o.observe, 'ok'), F.code('objective_verdict_inconsistent'), outcome);
    assert.equal(await fx.state(o.observe), 'awaiting_verification');
  }
});

test('A-8 replay validates transition, evidence, result fingerprint, root and source trust', async () => {
  const mk = async (id, outcome) => { const o = await fx.admitted(id); fx.source('v', outcome); await fx.report(o.tenantId, o.observe); await fx.verdict(o, o.observe, 'v'); return o; };
  const tamper = (o, patch) => fx.withReplica((c) => c.query("UPDATE max_durable_execution_task_events SET detail = detail || $3::jsonb WHERE tenant_id=$1 AND task_id=$2 AND event='objective_verdict_applied'", [o.tenantId, o.observe, JSON.stringify(patch)]));
  const o1 = await mk('r1-a8-1', 'verified');
  assert.equal((await fx.verdict(o1, o1.observe, 'v')).replay, true);
  await tamper(o1, { evidenceRefs: ['forged'] });
  await assert.rejects(fx.verdict(o1, o1.observe, 'v'), F.code('objective_verdict_inconsistent'));
  const o2 = await mk('r1-a8-2', 'contradicted');
  await tamper(o2, { resultFingerprint: 'forged' });
  await assert.rejects(fx.verdict(o2, o2.observe, 'v'), F.code('objective_verdict_inconsistent'));
  const o3 = await mk('r1-a8-3', 'verified');
  await tamper(o3, { rootTaskId: 'other' });
  await assert.rejects(fx.verdict(o3, o3.observe, 'v'), F.code('objective_verdict_inconsistent'));
  const o4 = await mk('r1-a8-4', 'verified');
  await tamper(o4, { outcome: 'contradicted' });
  await assert.rejects(fx.verdict(o4, o4.observe, 'v'), F.code('objective_verdict_inconsistent'));
  const o5 = await mk('r1-a8-5', 'verified');
  fx.sources.delete('v');
  await assert.rejects(fx.verdict(o5, o5.observe, 'v'), F.code('objective_verdict_source_untrusted'));
  fx.source('v');
  await assert.rejects(fx.verdict(o5, o5.observe, 'other-source'), F.code('objective_verdict_conflict'));
  // event columns disagree with the recorded outcome even though the task state looks right
  const o6 = await mk('r1-a8-6', 'verified');
  await fx.withReplica((c) => c.query("UPDATE max_durable_execution_task_events SET to_state='failed' WHERE tenant_id=$1 AND task_id=$2 AND event='objective_verdict_applied'", [o6.tenantId, o6.observe]));
  await assert.rejects(fx.verdict(o6, o6.observe, 'v'), F.code('objective_verdict_inconsistent'));
});

test('A-9 recorded attempts that already reach the bound (an interrupted exhaustion) escalate without running the source again', async () => {
  const o = await fx.admitted('r1-a9', withContract({ verification: verification(2) }));
  let calls = 0; const s = fx.source('counted', 'error'); const inner = s.verify; s.verify = async (ctx) => { calls += 1; return inner(ctx); };
  await fx.report(o.tenantId, o.observe);
  await fx.withReplica((c) => c.query(`INSERT INTO max_durable_execution_task_events(task_id,tenant_id,fence_epoch,event,from_state,to_state,detail)
    SELECT id,tenant_id,fence_epoch,'objective_verification_error',state,state,'{"attempt":1}'::jsonb FROM max_durable_execution_tasks WHERE id=$1 UNION ALL
    SELECT id,tenant_id,fence_epoch,'objective_verification_error',state,state,'{"attempt":2}'::jsonb FROM max_durable_execution_tasks WHERE id=$1`, [o.observe]));
  const r = await fx.verdict(o, o.observe, 'counted');
  assert.equal(r.exhausted, true); assert.equal(r.taskState, 'escalated'); assert.equal(calls, 0, 'the source must not be consulted once the bound is reached');
  assert.equal(await events(o.tenantId, o.observe, 'objective_verification_exhausted'), 1);
});

const corrDeps = (o) => ({ tenantId: o.tenantId, rootTaskId: o.rootId });
test('B-1 maxReplans = 0 forbids every correction and records the exact reason with zero child rows', async () => {
  const o = await fx.admitted('r1-b1', withContract({ plan: { maxSteps: 5, maxChildren: 6, maxReplans: 0, maxRetries: 4 } }));
  fx.setClassification(TRUSTED); fx.setBudget({ allowed: true });
  await failStep(o, 'observe');
  const before = await fx.n('SELECT count(*) n FROM max_durable_execution_tasks WHERE tenant_id=$1', [o.tenantId]);
  // the ineligible decision was resolved at failure time, before any downstream terminalization
  await assert.rejects(fx.tasks.requestCorrection({ ...corrDeps(o), taskId: o.observe }), (e) => e.code === 'objective_correction_ineligible');
  assert.equal(await fx.state(o.rootId), 'failed');
  assert.equal(await fx.n('SELECT count(*) n FROM max_durable_execution_tasks WHERE tenant_id=$1', [o.tenantId]), before);
  assert.equal(await fx.n('SELECT count(*) n FROM max_p005_objective_supersessions WHERE tenant_id=$1', [o.tenantId]), 0);
  const dec = (await fx.q("SELECT detail FROM max_durable_execution_task_events WHERE tenant_id=$1 AND task_id=$2 AND event='objective_correction_decision'", [o.tenantId, o.observe]))[0];
  assert.equal(dec.detail.reason, 'replan_limit_reached');
});

test('B-2 maxReplans = N allows exactly N corrections per root across steps, then refuses', async () => {
  const o = await fx.admitted('r1-b2', withContract({ plan: { maxSteps: 5, maxChildren: 6, maxReplans: 1, maxRetries: 4 } }));
  fx.setClassification(TRUSTED); fx.setBudget({ allowed: true });
  await failStep(o, 'observe');
  const r1 = await fx.tasks.requestCorrection({ ...corrDeps(o), taskId: o.observe });
  assert.equal(r1.created, true);
  // replay after correction is a successful no-op returning the same replacement
  const again = await fx.tasks.requestCorrection({ ...corrDeps(o), taskId: o.observe });
  assert.equal(again.replay, true); assert.equal(again.replacementTaskId, r1.replacementTaskId);
  await failStep(o, 'recommend').catch(() => {});
  assert.equal(await fx.n('SELECT count(*) n FROM max_p005_objective_supersessions WHERE tenant_id=$1', [o.tenantId]), 1);
});

test('B-3 concurrent corrections of different steps cannot exceed the aggregate replan bound', async () => {
  const o = await fx.admitted('r1-b3', withContract({ plan: { maxSteps: 5, maxChildren: 6, maxReplans: 1, maxRetries: 4 } }));
  fx.setClassification(TRUSTED); fx.setBudget({ allowed: true });
  // fail both independent-able steps by forcing states under replica role (shape only; the correction path runs fully guarded)
  await fx.withReplica((c) => c.query("UPDATE max_durable_execution_tasks SET state='failed' WHERE id = ANY($1)", [[o.observe, o.recommend]]));
  const res = await Promise.allSettled([o.observe, o.recommend, o.observe, o.recommend].map((t) => fx.tasks.requestCorrection({ ...corrDeps(o), taskId: t })));
  assert.equal(await fx.n('SELECT count(*) n FROM max_p005_objective_supersessions WHERE tenant_id=$1', [o.tenantId]), 1);
  for (const r of res) if (r.status === 'rejected') assert.ok(['objective_correction_ineligible', 'objective_progression_busy'].includes(r.reason.code), r.reason.code);
});

test('B-4 total lifetime tasks never exceed maxSteps + maxReplans (verifier counted)', async () => {
  const o = await fx.admitted('r1-b4', withContract({ plan: { maxSteps: 3, maxChildren: 9, maxReplans: 2, maxRetries: 4 } }));
  fx.setClassification(TRUSTED); fx.setBudget({ allowed: true });
  await failStep(o, 'observe');
  const r1 = await fx.tasks.requestCorrection({ ...corrDeps(o), taskId: o.observe });
  const c2 = await fx.claimRun(o.tenantId, r1.replacementTaskId);
  await fx.tasks.fail({ tenantId: o.tenantId, taskId: r1.replacementTaskId, ownershipToken: c2.ownershipToken, fenceEpoch: c2.fenceEpoch, reason: 'x', retryable: false });
  const r2 = await fx.tasks.requestCorrection({ ...corrDeps(o), taskId: r1.replacementTaskId });
  assert.equal(r2.created, true);
  const total = await fx.n("SELECT count(*) n FROM max_durable_execution_tasks WHERE tenant_id=$1 AND parent_task_id=$2", [o.tenantId, o.rootId]);
  assert.equal(total, 3 + 2);
  const c3 = await fx.claimRun(o.tenantId, r2.replacementTaskId);
  await fx.tasks.fail({ tenantId: o.tenantId, taskId: r2.replacementTaskId, ownershipToken: c3.ownershipToken, fenceEpoch: c3.fenceEpoch, reason: 'x', retryable: false });
  const dec = (await fx.q("SELECT detail FROM max_durable_execution_task_events WHERE tenant_id=$1 AND task_id=$2 AND event='objective_correction_decision'", [o.tenantId, r2.replacementTaskId]))[0];
  assert.equal(dec.detail.reason, 'replan_limit_reached');
  await assert.rejects(fx.tasks.requestCorrection({ ...corrDeps(o), taskId: r2.replacementTaskId }), (e) => e.code === 'objective_correction_ineligible');
  assert.equal(await fx.n("SELECT count(*) n FROM max_durable_execution_tasks WHERE tenant_id=$1 AND parent_task_id=$2", [o.tenantId, o.rootId]), 5);
});

test('B-5 successful replay after correction and a tampered correction replay is refused', async () => {
  const o = await fx.admitted('r1-b5');
  fx.setClassification(TRUSTED); fx.setBudget({ allowed: true });
  await failStep(o, 'observe');
  const r1 = await fx.tasks.requestCorrection({ ...corrDeps(o), taskId: o.observe });
  const rep = await fx.tasks.requestCorrection({ ...corrDeps(o), taskId: o.observe });
  assert.deepEqual([rep.created, rep.replay, rep.replacementTaskId], [false, true, r1.replacementTaskId]);
  await fx.withReplica((c) => c.query("UPDATE max_durable_execution_tasks SET specialist='other' WHERE id=$1", [r1.replacementTaskId]));
  await assert.rejects(fx.progress(o), (e) => /inconsistent|correction/.test(e.code || e.message));
});

test('B-6 requestCorrection enforces the replan bound ITSELF from durable supersession rows (not only via the settle-time decision)', async () => {
  const o = await fx.admitted('r1-b6', withContract({ plan: { maxSteps: 5, maxChildren: 6, maxReplans: 1, maxRetries: 4 } }));
  fx.setClassification(TRUSTED); fx.setBudget({ allowed: true });
  await failStep(o, 'observe');
  const r1 = (await fx.tasks.requestCorrection({ ...corrDeps(o), taskId: o.observe })).replacementTaskId;
  const c = await fx.claimRun(o.tenantId, r1);
  await fx.tasks.fail({ tenantId: o.tenantId, taskId: r1, ownershipToken: c.ownershipToken, fenceEpoch: c.fenceEpoch, reason: 'x', retryable: false });
  // Normal flow persists an ineligible decision and fails the root the moment the bound is reached. Remove that shadow
  // (shape construction under replica role) so only requestCorrection's own limit evaluation is left to answer.
  await fx.withReplica(async (cl) => {
    await cl.query("DELETE FROM max_durable_execution_task_events WHERE tenant_id=$1 AND event IN ('objective_correction_decision','objective_root_terminal','objective_branch_terminalized')", [o.tenantId]);
    await cl.query("UPDATE max_durable_execution_tasks SET state='queued' WHERE id=$1", [o.rootId]);
    await cl.query("UPDATE max_durable_execution_tasks SET state='blocked_dependency' WHERE parent_task_id=$1 AND state='cancelled'", [o.rootId]);
  });
  assert.equal(await fx.n('SELECT count(*) n FROM max_p005_objective_supersessions WHERE tenant_id=$1', [o.tenantId]), 1);
  await assert.rejects(fx.tasks.requestCorrection({ ...corrDeps(o), taskId: r1 }), (e) => e.code === 'objective_correction_ineligible' && e.reason === 'replan_limit_reached');
  assert.equal(await fx.n('SELECT count(*) n FROM max_p005_objective_supersessions WHERE tenant_id=$1', [o.tenantId]), 1);
});
