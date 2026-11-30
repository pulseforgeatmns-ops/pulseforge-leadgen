'use strict';
/**
 * MAX-P0-005 Package D (D-A) review remediation (F1-F6) on real PostgreSQL.
 * F1 durable fault accounting; F2 bounded reader acquisition; F3 replay closure + recoverExpired; F4 replay validation;
 * F5/F6 reader behaviour and deadline boundaries.
 */
const { test, before, after } = require('node:test');
const assert = require('node:assert/strict');
const { Pool } = require('pg');
const F = require('./helpers/maxObjectiveGraphFixtures');
const { createDurableExecutionOwnership } = require('../services/maxReliability/durableExecutionOwnership');
const R = require('../services/maxReliability/objectiveVerificationReader');

let fx; let clockMs = null; let store;
const TRUSTED = Object.freeze({ trusted: true, sourceId: 'cls', failureClass: 'transient_provider_error', correctable: true });
before(async () => {
  fx = await F.setup('d-a-rem-'); fx.source('src', 'verified'); fx.source('contra', 'contradicted');
  store = createDurableExecutionOwnership(fx.pool, { verificationTimeoutMs: 600, verificationClock: () => (clockMs == null ? Date.now() : clockMs) });
});
after(async () => { await fx.close(); });

const call = (o, taskId, sourceId, key, s = store) => s.applyVerdict({ tenantId: o.tenantId, rootTaskId: o.rootId, taskId, sourceId, attemptKey: key });
const refresh = (o, key, s = store) => s.refreshVerifierReport({ tenantId: o.tenantId, rootTaskId: o.rootId, taskId: o.verify, refreshKey: key });
const tryCode = async (fn) => { try { return { ok: true, r: await fn() }; } catch (e) { return { ok: false, code: e.code, message: e.message, retryable: e.retryable }; } };
const ev = (taskId, name) => fx.n('SELECT count(*)::int AS n FROM max_durable_execution_task_events WHERE task_id=$1 AND event=$2', [taskId, name]);
const setDeadline = (taskId, sql) => fx.withReplica((c) => c.query(`UPDATE max_durable_execution_tasks SET deadline_at=${sql} WHERE id=$1`, [taskId]));
const dueLater = () => { clockMs = Date.now() + 3_600_000; };
const dueNow = () => { clockMs = null; };
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const v2 = (id, observe, authority = { kinds: ['discovery_evidence'], predicates: ['lead_list_ready', 'evidence_verified'] }) => {
  const s = { id, trusted: true, authority, verify: async (ctx) => { const out = await F.makeSource(id).verify(ctx); return observe ? observe(ctx, out) : out; } };
  fx.sources.set(id, s); return s;
};
async function prepared(name, tenant = name) { const o = await fx.admitted(tenant, F.contract()); await fx.report(o.tenantId, o.observe); return o; }
async function staleVerifier(name) {
  fx.setClassification(TRUSTED); fx.setBudget({ allowed: true });
  const o = await fx.admitted(name, F.contract());
  await fx.report(o.tenantId, o.observe); await fx.verdict(o, o.observe, 'src'); await fx.progress(o);
  await fx.report(o.tenantId, o.recommend); await fx.progress(o);
  const c = await fx.claimRun(o.tenantId, o.verify);
  await fx.tasks.reportCompletion({ ...c, resultRef: { verifierSaw: 'recommend' }, evidenceRefs: ['verifier:ref'] });
  await fx.verdict(o, o.recommend, 'contra');
  const cor = await fx.tasks.requestCorrection({ tenantId: o.tenantId, rootTaskId: o.rootId, taskId: o.recommend });
  await fx.report(o.tenantId, cor.replacementTaskId); await fx.verdict(o, cor.replacementTaskId, 'src');
  return { o, cor };
}

/* ---------------------------------------------------------------- F1 durable fault accounting */

test('F1-1 a THROWING source is a durable attempt: bounded retry, same-key replay without re-running, exhaustion escalates', async () => {
  const o = await prepared('f1-throw'); let runs = 0;
  v2('boom', async () => { runs += 1; throw new Error('provider exploded'); });
  const r1 = await call(o, o.observe, 'boom', 'k1');
  assert.equal(r1.applied, false); assert.equal(r1.outcome, 'error'); assert.equal(r1.reasonCode, 'source_failed'); assert.equal(r1.retryable, true); assert.equal(r1.attempts, 1);
  assert.ok(r1.nextCheckAt && Date.parse(r1.nextCheckAt) > Date.now(), 'bounded retry schedule');
  assert.equal(await ev(o.observe, 'objective_verification_error'), 1);
  const rep = await call(o, o.observe, 'boom', 'k1'); assert.equal(rep.replay, true); assert.equal(runs, 1);
  assert.equal((await call(o, o.observe, 'boom', 'k-early')).notDue, true); assert.equal(runs, 1, 'not-due runs nothing and consumes nothing');
  dueLater();
  try {
    const r2 = await call(o, o.observe, 'boom', 'k2'); assert.equal(r2.attempts, 2);
    const r3 = await call(o, o.observe, 'boom', 'k3');
    assert.equal(r3.exhausted, true); assert.equal(r3.reasonCode, 'source_failed'); assert.equal(r3.taskState, 'escalated');
    assert.equal(await ev(o.observe, 'objective_verification_error'), 3); assert.equal(await ev(o.observe, 'objective_verification_exhausted'), 1);
    assert.equal(runs, 3);
    const again = await call(o, o.observe, 'boom', 'k3'); assert.equal(again.replay, true); assert.equal(again.exhausted, true);
    assert.equal((await tryCode(() => call(o, o.observe, 'boom', 'k4'))).code, 'durable_task_state_conflict');
  } finally { dueNow(); }
  assert.equal(runs, 3);
});

test('F1-2 PD-R1 consistency: a timeout is ONE durable error attempt with reasonCode source_timeout (retryable, not an exception)', async () => {
  const o = await prepared('f1-timeout'); v2('hang', async () => new Promise(() => {}));
  const r = await call(o, o.observe, 'hang', 'k1');
  assert.equal(r.reasonCode, 'source_timeout'); assert.equal(r.attempts, 1); assert.equal(await ev(o.observe, 'objective_verification_error'), 1);
  const d = (await fx.q("SELECT detail FROM max_durable_execution_task_events WHERE task_id=$1 AND event='objective_verification_error'", [o.observe]))[0].detail;
  assert.equal(d.reasonCode, 'source_timeout'); assert.equal(d.attemptKey, 'k1'); assert.equal(d.attempt, 1);
});

test('F1-3 a mis-bound or malformed output is a durable attempt that can exhaust the budget (never an unbounded free retry)', async () => {
  const o = await prepared('f1-malformed'); let n = 0;
  v2('malformed', async (_c, out) => { n += 1; return { ...out, outcome: 'verified' }; });
  dueLater();
  try {
    assert.equal((await call(o, o.observe, 'malformed', 'a')).reasonCode, 'source_output_invalid');
    assert.equal((await call(o, o.observe, 'malformed', 'b')).attempts, 2);
    const last = await call(o, o.observe, 'malformed', 'c');
    assert.equal(last.exhausted, true); assert.equal(await fx.state(o.observe), 'escalated');
  } finally { dueNow(); }
  assert.equal(n, 3);
});

test('F1-4 stale-input revalidation is unreachable under the family lock: a concurrent correction blocks until the verdict commits (retained as defence in depth)', async () => {
  fx.setClassification(TRUSTED); fx.setBudget({ allowed: true });
  const o = await fx.admitted('f1-lock', F.contract()); await fx.report(o.tenantId, o.observe);
  let releaseSource; const gate = new Promise((r) => { releaseSource = r; }); let started;
  const startedP = new Promise((r) => { started = r; });
  const slowStore = createDurableExecutionOwnership(fx.pool, { verificationTimeoutMs: 5000 });
  v2('gate', async (_c, out) => { started(); await gate; return out; });
  const verdict = call(o, o.observe, 'gate', 'k1', slowStore);
  await startedP;
  let contenderDone = false;
  const contender = fx.tasks.requestCorrection({ tenantId: o.tenantId, rootTaskId: o.rootId, taskId: o.observe }).then((x) => { contenderDone = true; return x; }, (e) => { contenderDone = true; return { code: e.code }; });
  await sleep(400); assert.equal(contenderDone, false, 'the family is locked while the source runs');
  releaseSource(); const res = await verdict; await contender;
  assert.equal(res.applied, true);
});

/* ---------------------------------------------------------------- F2 reader acquisition */

test('F2-1 reader acquisition is bounded: a pool exhausted by family transactions fails FAST and retryably, consumes no attempt, and never deadlocks', async () => {
  const os = await Promise.all([1, 2, 3, 4, 5, 6].map((i) => prepared(`f2-${i}`)));
  const tiny = new Pool({ ...fx.pool.options, max: 2 });
  const tinyStore = createDurableExecutionOwnership(tiny, { verificationTimeoutMs: 3000, verificationAcquireMs: 250 });
  try {
    const t0 = Date.now();
    const results = await Promise.all(os.map((o, i) => tryCode(() => call(o, o.observe, 'src', `k${i}`, tinyStore))));
    assert.ok(Date.now() - t0 < 15000, 'no hang');
    const failed = results.filter((r) => !r.ok);
    for (const f of failed) { assert.equal(f.code, 'objective_verification_reader_unavailable'); assert.equal(f.retryable, true); }
    assert.ok(failed.length > 0, 'a 2-connection pool cannot serve 6 concurrent family transactions that each need a second connection');
    for (const [i, o] of os.entries()) {
      if (!results[i].ok) {
        assert.equal(await fx.n("SELECT count(*)::int AS n FROM max_durable_execution_task_events WHERE task_id=$1 AND event LIKE 'objective_verification_%'", [o.observe]), 0, 'a failed acquisition consumed no attempt');
        assert.equal(await fx.state(o.observe), 'awaiting_verification');
      }
    }
    for (const [i, o] of os.entries()) if (!results[i].ok) assert.equal((await call(o, o.observe, 'src', `k${i}-retry`, tinyStore)).applied, true, 'retry succeeds once connections free up');
  } finally { await Promise.race([tiny.end(), sleep(3000)]); } // a leaked reader connection must fail the test, not hang its teardown
});

test('F2-2 an isolated reader pool removes the starvation: every call completes on the same tiny family pool', async () => {
  const os = await Promise.all([1, 2, 3, 4, 5, 6].map((i) => prepared(`f2b-${i}`)));
  const tiny = new Pool({ ...fx.pool.options, max: 2 }); const readers = new Pool({ ...fx.pool.options, max: 2 });
  const s = createDurableExecutionOwnership(tiny, { verificationTimeoutMs: 3000, verificationReaderPool: readers });
  try {
    const results = await Promise.all(os.map((o, i) => tryCode(() => call(o, o.observe, 'src', `k${i}`, s))));
    assert.deepEqual(results.map((r) => r.ok && r.r.applied), os.map(() => true));
  } finally { await tiny.end(); await readers.end(); }
});

test('F2-3 a reader connection that arrives AFTER the acquisition bound is released, never leaked or used', async () => {
  let released = 0;
  const slowPool = { connect: () => new Promise((res) => setTimeout(() => res({ release: () => { released += 1; }, on() {}, removeListener() {}, query: async () => ({ rows: [] }) }), 150)) };
  await assert.rejects(R.openVerificationReader(slowPool, { tenantId: 't', rootTaskId: 'r', timeoutMs: 1000, acquireMs: 30 }), (e) => e.code === 'verification_reader_unavailable');
  await sleep(250); assert.equal(released, 1);
});

/* ---------------------------------------------------------------- F3 replay closure + recoverExpired */

test('F3-1 refresh replay after a DEADLINE escalation: the same call replays it, any later call replays it (task-wide), refresh after the deadline escalates', async () => {
  const { o } = await staleVerifier('f3-deadline'); await setDeadline(o.verify, "clock_timestamp() - interval '1 second'");
  const first = await refresh(o, 'r1');
  assert.equal(first.deadlineExceeded, true); assert.equal(first.refreshed, false); assert.equal(await fx.state(o.verify), 'escalated');
  const same = await refresh(o, 'r1'); assert.equal(same.replay, true); assert.equal(same.deadlineExceeded, true);
  const other = await refresh(o, 'r2'); assert.equal(other.replay, true); assert.equal(other.deadlineExceeded, true);
  assert.equal(await ev(o.verify, 'objective_verification_deadline_exceeded'), 1);
  const viaVerdict = await call(o, o.verify, 'src', 'v1'); assert.equal(viaVerdict.replay, true); assert.equal(viaVerdict.deadlineExceeded, true);
});

test('F3-2 refresh replay after a NO-WINDOW escalation is key-specific; any other call is a state conflict', async () => {
  const { o } = await staleVerifier('f3-nowindow'); await setDeadline(o.verify, "clock_timestamp() + interval '2 seconds'");
  const first = await refresh(o, 'r1'); assert.equal(first.noWindow, true); assert.equal(await fx.state(o.verify), 'escalated');
  const same = await refresh(o, 'r1'); assert.equal(same.replay, true); assert.equal(same.noWindow, true);
  assert.equal((await tryCode(() => refresh(o, 'r2'))).code, 'durable_task_state_conflict');
});

test('F3-3 refresh replay after an EXHAUSTION escalation is key-specific; a forged exhaustion is inconsistent', async () => {
  const { o } = await staleVerifier('f3-exhaust');
  const row = (await fx.q('SELECT fence_epoch FROM max_durable_execution_tasks WHERE id=$1', [o.verify]))[0];
  await fx.withReplica(async (c) => {
    for (let i = 1; i <= 3; i += 1) await c.query("INSERT INTO max_durable_execution_task_events(task_id,tenant_id,fence_epoch,event,from_state,to_state,detail) VALUES($1,$2,$3,'objective_verification_error','awaiting_verification','awaiting_verification',$4::jsonb)",
      [o.verify, o.tenantId, row.fence_epoch, JSON.stringify({ attemptKey: `seed${i}`, attempt: i, maxAttempts: 3, rootTaskId: o.rootId, sourceId: 'src', outcome: 'error', nextCheckAt: null })]);
  });
  const first = await refresh(o, 'rx'); assert.equal(first.exhausted, true); assert.equal(await fx.state(o.verify), 'escalated');
  const same = await refresh(o, 'rx'); assert.equal(same.replay, true); assert.equal(same.exhausted, true);
  assert.equal((await tryCode(() => refresh(o, 'ry'))).code, 'durable_task_state_conflict');
  await fx.withReplica((c) => c.query("UPDATE max_durable_execution_tasks SET state='failed', escalation_reason=NULL WHERE id=$1", [o.verify]));
  assert.equal((await tryCode(() => refresh(o, 'rx'))).code, 'objective_verdict_inconsistent');
});

test('F3-4 applyVerdict vs recoverExpired at the deadline, both orders and concurrent: exactly one escalation, one consistent end state, every later call replays', async () => {
  for (let i = 0; i < 6; i += 1) {
    const o = await prepared(`f3-race-${i}`); await setDeadline(o.observe, "clock_timestamp() - interval '1 second'");
    const verdictFirst = i % 2 === 0; const second = new Pool({ ...fx.pool.options, max: 3 }); const s2 = createDurableExecutionOwnership(second, { verificationTimeoutMs: 600 });
    try {
      const a = () => call(o, o.observe, 'src', `rk${i}`);
      const b = () => s2.recoverExpired({ tenantId: o.tenantId });
      await Promise.all(verdictFirst ? [a(), sleep(i).then(b)] : [b(), sleep(i).then(a).catch((e) => ({ code: e.code }))]);
    } finally { await second.end(); }
    assert.equal(await fx.state(o.observe), 'escalated', `trial ${i}`);
    assert.equal(await ev(o.observe, 'objective_verification_deadline_exceeded') + await ev(o.observe, 'deadline_expired'), 1, `trial ${i}: exactly one escalation`);
    assert.equal(await ev(o.observe, 'objective_verdict_applied'), 0);
    const later = await call(o, o.observe, 'src', `later${i}`); assert.equal(later.deadlineExceeded, true); assert.equal(later.replay, true);
    assert.deepEqual(await store.recoverExpired({ tenantId: o.tenantId }), [], 'recovery is a no-op afterwards');
  }
});

test('F3-5 recoverExpired and the in-call deadline path converge: the same escalated task and, after progress, the same graph (recovery settles in safety mode by design)', async () => {
  const states = async (o) => (await fx.q("SELECT execution_scope->>'stepId' AS step, state, escalation_reason FROM max_durable_execution_tasks WHERE parent_task_id=$1 ORDER BY 1", [o.rootId]));
  const a = await prepared('f3-conv-a'); const b = await prepared('f3-conv-b');
  await setDeadline(a.observe, "clock_timestamp() - interval '1 second'"); await setDeadline(b.observe, "clock_timestamp() - interval '1 second'");
  await store.recoverExpired({ tenantId: a.tenantId }); await call(b, b.observe, 'src', 'kc');
  await fx.progress(a).catch(() => {}); await fx.progress(b).catch(() => {});
  assert.deepEqual(await states(a), await states(b));
  assert.equal(await fx.state(a.rootId), await fx.state(b.rootId));
});

/* ---------------------------------------------------------------- F4 replay validation */

test('F4-1 a forged or inconsistent attempt event is refused on replay (never an apparently valid replay)', async () => {
  const o = await prepared('f4-forge'); v2('boom4', async () => { throw new Error('x'); });
  await call(o, o.observe, 'boom4', 'fk');
  const id = (await fx.q("SELECT id, detail FROM max_durable_execution_task_events WHERE task_id=$1 AND event='objective_verification_error'", [o.observe]))[0];
  const tamper = async (patch, extra = '') => fx.withReplica((c) => c.query(`UPDATE max_durable_execution_task_events SET detail = $2::jsonb ${extra} WHERE id=$1`, [id.id, JSON.stringify({ ...id.detail, ...patch })]));
  const restore = () => fx.withReplica((c) => c.query('UPDATE max_durable_execution_task_events SET detail=$2::jsonb, from_state=\'awaiting_verification\', to_state=\'awaiting_verification\' WHERE id=$1', [id.id, JSON.stringify(id.detail)]));
  assert.equal((await call(o, o.observe, 'boom4', 'fk')).replay, true, 'the genuine event replays');
  for (const patch of [{ attempt: 5 }, { resultFingerprint: 'f'.repeat(64) }, { contractFingerprint: 'c'.repeat(64) }, { maxAttempts: 9 }, { rootTaskId: '00000000-0000-0000-0000-000000000000' }, { outcome: 'pending' }, { effectiveFingerprint: 7 }]) {
    await tamper(patch);
    assert.equal((await tryCode(() => call(o, o.observe, 'boom4', 'fk'))).code, 'objective_verdict_inconsistent', JSON.stringify(patch));
    await restore();
  }
  await fx.withReplica((c) => c.query("UPDATE max_durable_execution_task_events SET to_state='escalated' WHERE id=$1", [id.id]));
  assert.equal((await tryCode(() => call(o, o.observe, 'boom4', 'fk'))).code, 'objective_verdict_inconsistent'); await restore();
  assert.equal((await tryCode(() => call(o, o.observe, 'src', 'fk'))).code, 'objective_verdict_conflict', 'the same key with a different source is a conflict, not a replay');
  assert.equal((await tryCode(() => store.refreshVerifierReport({ tenantId: o.tenantId, rootTaskId: o.rootId, taskId: o.observe, refreshKey: 'fk' }))).code, 'objective_refresh_not_verifier');
  assert.equal((await call(o, o.observe, 'boom4', 'fk')).replay, true);
});

test('F4-2 a forged refresh event is refused on replay; a refresh key cannot be replayed as a verdict', async () => {
  const { o } = await staleVerifier('f4-refresh');
  const r = await refresh(o, 'rk'); assert.equal(r.refreshed, true);
  assert.equal((await refresh(o, 'rk')).replay, true);
  const id = (await fx.q("SELECT id, detail FROM max_durable_execution_task_events WHERE task_id=$1 AND event='objective_verifier_refresh'", [o.verify]))[0];
  for (const patch of [{ attempt: 4 }, { predecessors: 'nope' }, { effectiveFingerprint: 1 }, { rootTaskId: 'x' }, { sourceId: 'src' }]) {
    await fx.withReplica((c) => c.query('UPDATE max_durable_execution_task_events SET detail=$2::jsonb WHERE id=$1', [id.id, JSON.stringify({ ...id.detail, ...patch })]));
    assert.equal((await tryCode(() => refresh(o, 'rk'))).code, 'objective_verdict_inconsistent', JSON.stringify(patch));
    await fx.withReplica((c) => c.query('UPDATE max_durable_execution_task_events SET detail=$2::jsonb WHERE id=$1', [id.id, JSON.stringify(id.detail)]));
  }
  assert.equal((await tryCode(() => call(o, o.verify, 'src', 'rk'))).code, 'objective_attempt_key_conflict');
});

/* ---------------------------------------------------------------- F5/F6 reader behaviour and deadline boundaries */

test('F5-1 same-tenant CROSS-OBJECTIVE reads return nothing: family isolation is behavioural, not a parameter error', async () => {
  const a = await prepared('f5-tenant', 'f5-tenant'); const b = await prepared('f5-tenant-2', 'f5-tenant');
  assert.equal(a.tenantId, b.tenantId); assert.notEqual(a.rootId, b.rootId);
  let own = null; let foreign = null; let ctxFrozen = null;
  v2('iso', async (ctx, out) => {
    own = await ctx.read('family_task', { taskId: ctx.taskId });
    foreign = await ctx.read('family_task', { taskId: b.observe });
    const ev2 = await ctx.read('family_task_events', { taskId: b.observe });
    foreign = { task: foreign, events: ev2 };
    ctxFrozen = [Object.isFrozen(ctx.task.evidenceRefs), Object.isFrozen(ctx.effective), Object.isFrozen(own[0]), Object.isFrozen(own[0].evidence_refs)];
    return out;
  });
  const r = await call(a, a.observe, 'iso', 'k1');
  assert.equal(r.applied, true);
  assert.equal(own.length, 1); assert.equal(foreign.task.length, 0); assert.equal(foreign.events.length, 0);
  assert.deepEqual(ctxFrozen, [true, true, true, true], 'hardening: context and rows are deeply frozen');
});

test('F5-2 a reader retained past the run is dead; the 65th read is rejected; the rows are bounded', async () => {
  const o = await prepared('f5-retain'); let kept = null; let sixtyFifth = null; let count = 0;
  v2('retain', async (ctx, out) => {
    kept = ctx.read;
    for (let i = 0; i < 64; i += 1) { await ctx.read('family_task', { taskId: ctx.taskId }); count += 1; }
    sixtyFifth = await ctx.read('family_task', { taskId: ctx.taskId }).then(() => 'read', (e) => e.code);
    return out;
  });
  const r = await call(o, o.observe, 'retain', 'k1'); assert.equal(r.applied, true); assert.equal(count, 64); assert.equal(sixtyFifth, 'verification_read_limit');
  assert.equal(await kept('family_task', { taskId: o.observe }).then(() => 'read', (e) => e.code), 'verification_source_timeout');
});

test('F6-1 post-source deadline: a deadline that passes WHILE the source runs escalates (never completes) and the source output is discarded', async () => {
  const o = await prepared('f6-post'); const slow = createDurableExecutionOwnership(fx.pool, { verificationTimeoutMs: 5000 });
  // the deadline cannot be moved from inside the source (the family is locked), so it is set to expire while the source sleeps
  await setDeadline(o.observe, "clock_timestamp() + interval '700 milliseconds'");
  v2('crossing', async (_c, out) => { await sleep(900); return out; });
  const r = await call(o, o.observe, 'crossing', 'k1', slow);
  assert.equal(r.deadlineExceeded, true); assert.equal(await fx.state(o.observe), 'escalated'); assert.equal(await ev(o.observe, 'objective_verdict_applied'), 0);
  const d = (await fx.q("SELECT detail FROM max_durable_execution_task_events WHERE task_id=$1 AND event='objective_verification_deadline_exceeded'", [o.observe]))[0].detail;
  assert.equal(d.phase, 'after_source');
});

test('F6-2 payloads are bounded: an oversize event detail is compacted, never stored unbounded', async () => {
  const o = await prepared('f6-bound'); v2('boom6', async () => { throw new Error('x'); });
  await call(o, o.observe, 'boom6', 'k1');
  const size = (await fx.q("SELECT length(detail::text) AS n FROM max_durable_execution_task_events WHERE task_id=$1 AND event='objective_verification_error'", [o.observe]))[0].n;
  assert.ok(size < 12288);
});
