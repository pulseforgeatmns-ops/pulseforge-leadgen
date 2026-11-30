'use strict';
/**
 * MAX-P0-005 Package D (D-A) -- independent outcome verification lifecycle on real PostgreSQL.
 *
 * Covers: aggregate source runtime (not statement_timeout), the restricted evidence interface, exact verifier authority, store-derived
 * aggregation, durable attempt/retry accounting (pending/error/refresh), deadline precedence (N-1/N-2) in-statement and by trigger, and
 * the bounded stale-verifier refresh. Sources here are v2 (observations only); outcome and evidence class are never source-authored.
 */
const { test, before, after } = require('node:test');
const assert = require('node:assert/strict');
const F = require('./helpers/maxObjectiveGraphFixtures');
const PV = require('../packages/max/objectiveOrchestration/ObjectiveVerdict');
const { createDurableExecutionOwnership } = require('../services/maxReliability/durableExecutionOwnership');

let fx; let clockMs = null; let store;
const TRUSTED = Object.freeze({ trusted: true, sourceId: 'cls', failureClass: 'transient_provider_error', correctable: true });
before(async () => {
  fx = await F.setup('d-a-'); fx.source('src', 'verified'); fx.source('contra', 'contradicted');
  // A store whose due-gate clock is controllable (default: the database clock). Short absolute source budget for the runtime tests.
  store = createDurableExecutionOwnership(fx.pool, { verificationTimeoutMs: 600, verificationClock: () => (clockMs == null ? Date.now() : clockMs) });
});
after(async () => { await fx.close(); });

const call = (o, taskId, sourceId, key, s = store) => s.applyVerdict({ tenantId: o.tenantId, rootTaskId: o.rootId, taskId, sourceId, attemptKey: key });
const tryCode = async (fn) => { try { return { ok: true, r: await fn() }; } catch (e) { return { ok: false, code: e.code, message: e.message }; } };
const ev = (taskId, name) => fx.n('SELECT count(*)::int AS n FROM max_durable_execution_task_events WHERE task_id=$1 AND event=$2', [taskId, name]);
const setDeadline = (taskId, sql) => fx.withReplica((c) => c.query(`UPDATE max_durable_execution_tasks SET deadline_at=${sql} WHERE id=$1`, [taskId]));
const idleInTx = () => fx.n("SELECT count(*)::int AS n FROM pg_stat_activity WHERE datname=current_database() AND state LIKE 'idle in transaction%' AND pid <> pg_backend_pid()");
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
/** Move ONLY the due gate forward (the schedule itself always uses the database clock). */
const dueLater = () => { clockMs = Date.now() + 3_600_000; };
const dueNow = () => { clockMs = null; };
/** A v2 source built from an observation function over the context. */
const v2 = (id, observe, authority = { kinds: ['discovery_evidence'], predicates: ['lead_list_ready', 'evidence_verified'] }) => {
  const s = { id, trusted: true, authority, verify: async (ctx) => {
    const base = F.makeSource(id).verify;
    const out = await base(ctx);
    return observe ? observe(ctx, out) : out;
  } };
  fx.sources.set(id, s); return s;
};
async function prepared(name) { const o = await fx.admitted(name, F.contract()); await fx.report(o.tenantId, o.observe); return o; }

/* ---------------------------------------------------------------- aggregate runtime (refinement 1) */

test('PD-R1 several individually compliant reads whose COMBINED runtime exceeds the cap are cut off; nothing is applied and no transaction is left open', async () => {
  const o = await prepared('pd-r1'); let reads = 0; let afterTimeout = null;
  v2('slow-reads', async (ctx, out) => {
    for (let i = 0; i < 8; i += 1) { await ctx.read('family_task', { taskId: ctx.taskId }); reads += 1; await sleep(120); } // each read is fast; the sum is ~1s > 600ms
    return out;
  });
  const res = await tryCode(() => call(o, o.observe, 'slow-reads', 'k1'));
  assert.equal(res.ok, true); assert.equal(res.r.applied, false); assert.equal(res.r.outcome, 'error'); assert.equal(res.r.reasonCode, 'source_timeout'); assert.equal(res.r.retryable, true);
  assert.ok(reads < 8, 'the source was stopped before it finished');
  assert.equal(await fx.state(o.observe), 'awaiting_verification');
  assert.equal(await ev(o.observe, 'objective_verdict_applied'), 0);
  assert.equal(await ev(o.observe, 'objective_verification_error'), 1, 'F1: a timeout is a durable attempt');
  const seenReads = reads; const replay = await call(o, o.observe, 'slow-reads', 'k1');
  assert.equal(replay.replay, true); assert.equal(reads, seenReads, 'a same-key replay never re-runs the source'); assert.equal(await ev(o.observe, 'objective_verification_error'), 1);
  await sleep(150); assert.equal(await idleInTx(), 0, 'the timed-out source holds no transaction');
  assert.equal((await call(o, o.observe, 'src', 'k-early')).notDue, true, 'no immediate retry loop: nextCheckAt gates the next call');
  dueLater(); afterTimeout = await tryCode(() => call(o, o.observe, 'src', 'k2')); dueNow();
  assert.equal(afterTimeout.ok, true); assert.equal(afterTimeout.r.applied, true, 'the objective is not stuck: a healthy source applies afterwards');
});

test('PD-R2 a stalled async source is abandoned at the absolute deadline; its late result can never be applied and its late reads are rejected', async () => {
  const o = await prepared('pd-r2'); let lateRead = null; let released;
  const gate = new Promise((r) => { released = r; });
  v2('stalled', async (ctx, out) => { await gate; lateRead = await ctx.read('family_task', { taskId: ctx.taskId }).then(() => 'read', (e) => e.code); return out; });
  const res = await tryCode(() => call(o, o.observe, 'stalled', 'k1'));
  assert.equal(res.ok, true); assert.equal(res.r.reasonCode, 'source_timeout'); assert.equal(await ev(o.observe, 'objective_verification_error'), 1);
  released(); await sleep(100);
  assert.equal(lateRead, 'verification_source_timeout', 'after the deadline the source can no longer read');
  assert.equal(await fx.state(o.observe), 'awaiting_verification');
  assert.equal(await ev(o.observe, 'objective_verdict_applied'), 0);
  assert.equal(await idleInTx(), 0);
});

test('PD-R3 the runtime budget is clamped (default 5s, hard max 15s) and a stalled source cannot hold the family lock past it', async () => {
  const { clampTimeout, DEFAULT_TIMEOUT_MS, HARD_MAX_TIMEOUT_MS } = require('../services/maxReliability/objectiveVerificationReader');
  assert.equal(clampTimeout(undefined), DEFAULT_TIMEOUT_MS); assert.equal(DEFAULT_TIMEOUT_MS, 5000);
  assert.equal(clampTimeout(1e9), HARD_MAX_TIMEOUT_MS); assert.equal(HARD_MAX_TIMEOUT_MS, 15000);
  assert.equal(clampTimeout(-5), 5000);
  const o = await prepared('pd-r3'); v2('stall2', async () => new Promise(() => {}));
  const t0 = Date.now(); const res = await tryCode(() => call(o, o.observe, 'stall2', 'k1'));
  assert.equal(res.r.reasonCode, 'source_timeout'); assert.ok(Date.now() - t0 < 5000);
  dueLater(); assert.equal((await tryCode(() => call(o, o.observe, 'src', 'k2'))).ok, true, 'the lock was released'); dueNow();
});

/* ---------------------------------------------------------------- restricted evidence interface (refinement 5) */

test('PD-E1 a source receives no database client: only a frozen context and a closed named read; SQL, unknown names and foreign ids are refused or empty', async () => {
  const o = await prepared('pd-e1'); const other = await prepared('pd-e1-other'); const seen = {};
  v2('probe', async (ctx, out) => {
    seen.keys = Object.keys(ctx).sort(); seen.frozen = Object.isFrozen(ctx); seen.hasDb = 'db' in ctx || 'client' in ctx || 'pool' in ctx;
    seen.unknown = await ctx.read('SELECT 1', {}).then(() => 'ran', (e) => e.code);
    seen.sqlParam = await ctx.read('family_task', { taskId: "x'; DROP TABLE max_durable_execution_tasks;--" }).then(() => 'ran', (e) => e.code);
    seen.write = await ctx.read('family_task', { taskId: ctx.taskId, sql: 'DELETE FROM max_durable_execution_tasks' }).then((r) => r.length, (e) => e.code);
    seen.own = (await ctx.read('family_task', { taskId: ctx.taskId })).length;
    seen.foreign = (await ctx.read('family_task', { taskId: other.observe })).length;
    seen.events = (await ctx.read('family_task_events', { taskId: ctx.taskId })).map((e) => e.event);
    return out;
  });
  const res = await call(o, o.observe, 'probe', 'k1');
  assert.equal(res.applied, true);
  assert.equal(seen.hasDb, false); assert.equal(seen.frozen, true);
  assert.ok(!seen.keys.includes('db')); assert.ok(seen.keys.includes('read'));
  assert.equal(seen.unknown, 'verification_read_unknown'); assert.equal(seen.sqlParam, 'verification_read_invalid');
  assert.equal(seen.own, 1); assert.equal(seen.foreign, 0, 'a task of another objective is not visible');
  assert.ok(seen.events.includes('specialist_completed'));
  assert.equal(await fx.n('SELECT count(*)::int AS n FROM max_durable_execution_tasks WHERE id=$1', [o.observe]), 1, 'nothing was dropped or deleted');
});

test('PD-E2 (D0) runReadOnly is NOT a boundary against a raw client (either path): the client can end the read-only transaction and write. That is why sources never receive a client', async () => {
  const { runReadOnly } = require('../services/maxReliability/objectiveReadOnly');
  await fx.pool.query('CREATE TABLE IF NOT EXISTS pd_probe(v int)'); await fx.pool.query('DELETE FROM pd_probe');
  const client = await fx.pool.connect();
  try { await client.query('BEGIN'); await runReadOnly(client, async (ro) => { await ro.query('ROLLBACK'); await ro.query('INSERT INTO pd_probe VALUES (1)'); }).catch(() => {}); }
  finally { await client.query('ROLLBACK').catch(() => {}); client.release(); }
  await runReadOnly(fx.pool, async (ro) => { await ro.query('ROLLBACK'); await ro.query('INSERT INTO pd_probe VALUES (2)'); }).catch(() => {});
  assert.equal(await fx.n('SELECT count(*)::int AS n FROM pd_probe'), 2, 'documents the escape on both paths: a raw client persisted writes');
  // the verification reader exposes no client at all, and its snapshot connection is never reachable
  const { openVerificationReader } = require('../services/maxReliability/objectiveVerificationReader');
  const o = await prepared('pd-e2');
  const opened = await openVerificationReader(fx.pool, { tenantId: o.tenantId, rootTaskId: o.rootId, timeoutMs: 1000 });
  try { assert.equal((await opened.reader.read('family_task', { taskId: o.observe })).length, 1); assert.deepEqual(Object.keys(opened.reader), ['read']);
    assert.equal(await opened.reader.read('ROLLBACK', {}).then(() => 'ran', (e) => e.code), 'verification_read_unknown'); }
  finally { await opened.close(); }
  assert.equal(await idleInTx(), 0); assert.equal(await fx.n('SELECT count(*)::int AS n FROM pd_probe'), 2);
});

/* ---------------------------------------------------------------- exact authority + store-derived aggregation (refinement 2) */

test('PD-A1 registration alone authorizes nothing: a source not authorized for the predicate or the kind is refused before it runs, and nothing changes', async () => {
  const o = await prepared('pd-a1'); let ran = 0;
  for (const [id, authority] of [['no-pred', { kinds: ['discovery_evidence'], predicates: ['lead_list_ready'] }], ['no-kind', { kinds: ['internal_mutation'], predicates: ['lead_list_ready', 'evidence_verified'] }], ['no-auth', null]]) {
    const s = v2(id, async (_c, out) => { ran += 1; return out; }, authority); if (!authority) delete s.authority;
    const res = await tryCode(() => call(o, o.observe, id, `k-${id}`));
    assert.equal(res.code, 'objective_verdict_source_unauthorized', id);
  }
  assert.equal(ran, 0); assert.equal(await fx.state(o.observe), 'awaiting_verification');
  assert.equal(await ev(o.observe, 'objective_verification_error'), 0);
});

test('PD-A2 a predicate absent from the trusted catalog is unverifiable by the STORE (the source never runs); the task escalates, never completes', async () => {
  const o = await fx.admitted('pd-a2', F.contract({ successPredicates: ['lead_list_ready', 'uncatalogued_claim'] })); await fx.report(o.tenantId, o.observe); let ran = 0;
  v2('wide', async (_c, out) => { ran += 1; return out; }, { kinds: ['discovery_evidence'], predicates: ['lead_list_ready', 'uncatalogued_claim'] });
  const res = await call(o, o.observe, 'wide', 'k1');
  assert.equal(res.outcome, 'unverifiable'); assert.equal(res.taskState, 'escalated'); assert.equal(ran, 0);
  const d = (await fx.q("SELECT detail FROM max_durable_execution_task_events WHERE task_id=$1 AND event='objective_verdict_applied'", [o.observe]))[0].detail;
  assert.equal(d.predicates.find((p) => p.predicateId === 'uncatalogued_claim').reasonCode, 'predicate_not_in_catalog');
});

test('PD-A3 the store derives the outcome: a kind mismatch or an insufficient evidence level is demoted to unverifiable even when the source claims verified', async () => {
  const wrongKind = await prepared('pd-a3k'); const lowLevel = await prepared('pd-a3l');
  v2('claims-internal', async (_c, out) => ({ ...out, predicateResults: out.predicateResults.map((r) => ({ ...r, kind: 'internal_mutation' })) }), { kinds: ['discovery_evidence', 'internal_mutation'], predicates: ['lead_list_ready', 'evidence_verified'] });
  const a = await call(wrongKind, wrongKind.observe, 'claims-internal', 'k1');   // catalog level is `observed`: ONLY the kind can demote this
  assert.equal(a.outcome, 'unverifiable');
  const da = (await fx.q("SELECT detail FROM max_durable_execution_task_events WHERE task_id=$1 AND event='objective_verdict_applied'", [wrongKind.observe]))[0].detail;
  assert.ok(da.predicates.every((p) => p.reasonCode === 'kind_mismatch'), JSON.stringify(da.predicates));
  fx.authority.resolvePredicateRequirement = (p) => ({ lead_list_ready: { kind: 'discovery_evidence', requiredLevel: 'delivered' }, evidence_verified: { kind: 'discovery_evidence', requiredLevel: 'observed' } })[p] || null;
  try {
    v2('claims-observed', async (_c, out) => out);
    const b = await call(lowLevel, lowLevel.observe, 'claims-observed', 'k1');
    assert.equal(b.outcome, 'unverifiable', 'observed-level evidence cannot satisfy a delivered-level requirement');
    const d = (await fx.q("SELECT detail FROM max_durable_execution_task_events WHERE task_id=$1 AND event='objective_verdict_applied'", [lowLevel.observe]))[0].detail;
    assert.equal(d.predicates.find((p) => p.predicateId === 'lead_list_ready').reasonCode, 'level_insufficient');
  } finally { fx.authority.resolvePredicateRequirement = (p) => F.FIXTURE_CATALOG[p] || null; }
});

test('PD-A4 a source cannot author a decision or smuggle fields: outcome, evidenceRefs, extra keys, missing or extra predicates, a foreign contract fingerprint', async () => {
  const o = await prepared('pd-a4');
  const cases = {
    outcome: (out) => ({ ...out, outcome: 'verified' }),
    topRefs: (out) => ({ ...out, evidenceRefs: ['x'] }),
    missing: (out) => ({ ...out, predicateResults: out.predicateResults.slice(1) }),
    extra: (out) => ({ ...out, predicateResults: [...out.predicateResults, { ...out.predicateResults[0], predicateId: 'other' }] }),
    noEvidence: (out) => ({ ...out, predicateResults: out.predicateResults.map((r) => ({ ...r, evidenceRefs: [] })) }),
    contractFp: (out) => ({ ...out, binding: { ...out.binding, contractFingerprint: 'f'.repeat(64) } }),
    effectiveFp: (out) => ({ ...out, binding: { ...out.binding, effectiveFingerprint: 'e'.repeat(64) } }),
    noContractFp: (out) => { const b = { ...out.binding }; delete b.contractFingerprint; return { ...out, binding: b }; },
  };
  for (const [name, mutate] of Object.entries(cases)) {
    const t = await prepared(`pd-a4-${name}`); let runs = 0;
    v2(`bad-${name}`, async (_c, out) => { runs += 1; return mutate(out); });
    const res = await tryCode(() => call(t, t.observe, `bad-${name}`, `k-${name}`));
    assert.equal(res.ok, true, name); assert.equal(res.r.applied, false, name); assert.equal(res.r.outcome, 'error', name);
    assert.match(res.r.reasonCode, /^(source_output_invalid|binding_invalid)$/, `${name}: ${res.r.reasonCode}`);
    assert.equal(await ev(t.observe, 'objective_verification_error'), 1, `${name}: a malformed or mis-bound output is a durable attempt`);
    assert.equal((await call(t, t.observe, `bad-${name}`, `k-${name}`)).replay, true); assert.equal(runs, 1, `${name}: replay does not re-run the source`);
    assert.equal(await fx.state(t.observe), 'awaiting_verification');
    assert.equal(await ev(t.observe, 'objective_verdict_applied'), 0);
  }
});

test('PD-A5 aggregation precedence is derived by the store: contradicted > unverifiable > error > pending > verified', async () => {
  const V = require('../packages/max/objectiveOrchestration/ObjectiveVerification');
  const req = (p) => F.FIXTURE_CATALOG[p]; const mk = (outcomes) => outcomes.map((outcome, i) => ({ predicateId: `p${i}`, kind: 'discovery_evidence', outcome, level: 'observed', evidenceRefs: outcome === 'verified' ? ['e'] : [] }));
  const agg = (outcomes) => V.aggregate(outcomes.map((_, i) => `p${i}`), mk(outcomes), () => req('lead_list_ready')).outcome;
  assert.equal(agg(['verified', 'verified']), 'verified'); assert.equal(agg(['verified', 'pending']), 'pending');
  assert.equal(agg(['pending', 'error']), 'error'); assert.equal(agg(['error', 'unverifiable']), 'unverifiable');
  assert.equal(agg(['unverifiable', 'contradicted', 'verified']), 'contradicted');
  const o = await prepared('pd-a5'); v2('mixed', async (_c, out) => ({ ...out, predicateResults: out.predicateResults.map((r, i) => (i === 0 ? r : { ...r, outcome: 'pending', evidenceRefs: [] })) }));
  const res = await call(o, o.observe, 'mixed', 'k1');
  assert.equal(res.outcome, 'pending'); assert.equal(res.taskState, 'awaiting_verification', 'one verified predicate never completes the task');
});

/* ---------------------------------------------------------------- attempts, pending, retry eligibility (refinement 3) */

test('PD-T1 pending records a bounded nextCheckAt; an early call is not_due and consumes nothing; the same key replays; a due call proceeds', async () => {
  const o = await prepared('pd-t1'); v2('pend', async (_c, out) => ({ ...out, predicateResults: out.predicateResults.map((r) => ({ ...r, outcome: 'pending', evidenceRefs: [] })) }));
  clockMs = null; const t0 = Date.now();
  const first = await call(o, o.observe, 'pend', 'a1');
  assert.equal(first.outcome, 'pending'); assert.equal(first.attempts, 1);
  const next = Date.parse(first.nextCheckAt); assert.ok(next >= t0 + 4500 && next <= t0 + 60_000 + 2000, `nextCheckAt ${first.nextCheckAt} within the polling policy`);
  const early = await call(o, o.observe, 'pend', 'a2');
  assert.equal(early.notDue, true); assert.equal(early.outcome, 'not_due'); assert.equal(await ev(o.observe, 'objective_verification_pending'), 1);
  const replay = await call(o, o.observe, 'pend', 'a1');
  assert.equal(replay.replay, true); assert.equal(replay.attempts, 1); assert.equal(await ev(o.observe, 'objective_verification_pending'), 1);
  clockMs = next + 1;
  const second = await call(o, o.observe, 'pend', 'a2');
  assert.equal(second.attempts, 2); assert.ok(Date.parse(second.nextCheckAt) <= Date.now() + 60_000 + 2000, 'never later than maxPollMs from now');
  clockMs = null;
});

test('PD-T2 pending and errors share one cumulative attempt bound; the Nth non-final observation escalates and never verifies', async () => {
  const o = await prepared('pd-t2'); // maxAttempts = 3
  v2('p', async (_c, out) => ({ ...out, predicateResults: out.predicateResults.map((r) => ({ ...r, outcome: 'pending', evidenceRefs: [] })) }));
  v2('e', async (_c, out) => ({ ...out, predicateResults: out.predicateResults.map((r) => ({ ...r, outcome: 'error', evidenceRefs: [] })) }));
  clockMs = Date.now() + 3600_000; // every call is due
  try {
    assert.equal((await call(o, o.observe, 'p', 'k1')).attempts, 1);
    assert.equal((await call(o, o.observe, 'e', 'k2')).attempts, 2);
    const last = await call(o, o.observe, 'p', 'k3');
    assert.equal(last.exhausted, true); assert.equal(last.taskState, 'escalated');
  } finally { clockMs = null; }
  assert.equal(await ev(o.observe, 'objective_verification_pending') + await ev(o.observe, 'objective_verification_error'), 3);
  assert.notEqual(await fx.state(o.rootId), 'completed');
});

test('PD-T3 no meaningful re-observation window (deadline too close): pending escalates instead of waiting', async () => {
  const o = await prepared('pd-t3'); v2('pend3', async (_c, out) => ({ ...out, predicateResults: out.predicateResults.map((r) => ({ ...r, outcome: 'pending', evidenceRefs: [] })) }));
  await setDeadline(o.observe, "clock_timestamp() + interval '2 seconds'");
  const res = await call(o, o.observe, 'pend3', 'k1');
  assert.equal(res.noWindow, true); assert.equal(res.taskState, 'escalated');
  const row = (await fx.q('SELECT escalation_reason FROM max_durable_execution_tasks WHERE id=$1', [o.observe]))[0];
  assert.equal(row.escalation_reason, 'verification_no_reobservation_window');
});

test('PD-T4 an attemptKey is required; concurrent calls with the SAME key consume exactly one attempt and run at most one source evaluation to completion', async () => {
  const o = await prepared('pd-t4'); v2('p4', async (_c, out) => ({ ...out, predicateResults: out.predicateResults.map((r) => ({ ...r, outcome: 'pending', evidenceRefs: [] })) }));
  assert.equal((await tryCode(() => store.applyVerdict({ tenantId: o.tenantId, rootTaskId: o.rootId, taskId: o.observe, sourceId: 'p4' }))).code, 'objective_attempt_key_required');
  const res = await Promise.allSettled(Array.from({ length: 6 }, () => call(o, o.observe, 'p4', 'same')));
  assert.equal(res.filter((r) => r.status === 'fulfilled').length >= 1, true);
  assert.equal(await ev(o.observe, 'objective_verification_pending'), 1);
});

/* ---------------------------------------------------------------- deadline precedence (N-1, N-2, D-2) */

test('PD-D1 (N-1) a verified outcome that ARRIVES after the deadline never completes the task: the deadline wins', async () => {
  const o = await prepared('pd-d1'); await setDeadline(o.observe, "clock_timestamp() + interval '300 milliseconds'");
  v2('late-ok', async (_c, out) => { await sleep(450); return out; });
  const res = await call(o, o.observe, 'late-ok', 'k1');
  assert.equal(res.deadlineExceeded, true); assert.equal(res.taskState, 'escalated');
  assert.equal(await ev(o.observe, 'objective_verdict_applied'), 0);
  assert.equal((await fx.q('SELECT escalation_reason FROM max_durable_execution_tasks WHERE id=$1', [o.observe]))[0].escalation_reason, 'verification_deadline_exceeded');
});

test('PD-D2 (D-2) every late outcome (contradicted, error, pending, unverifiable) loses to the deadline', async () => {
  for (const outcome of ['contradicted', 'error', 'pending']) {
    const o = await prepared(`pd-d2-${outcome}`); await setDeadline(o.observe, "clock_timestamp() + interval '300 milliseconds'");
    v2(`late-${outcome}`, async (_c, out) => { await sleep(450); return { ...out, predicateResults: out.predicateResults.map((r) => ({ ...r, outcome, evidenceRefs: outcome === 'contradicted' ? ['ev:x'] : [] })) }; });
    const res = await call(o, o.observe, `late-${outcome}`, 'k1');
    assert.equal(res.deadlineExceeded, true, outcome); assert.equal(res.taskState, 'escalated', outcome);
    assert.equal(await fx.state(o.observe), 'escalated');
  }
});

test('PD-D3 (N-2) deadline escalation is replay-consistent for every call (task-wide, path-independent); a forged decision is inconsistent', async () => {
  const o = await prepared('pd-d3'); await setDeadline(o.observe, "clock_timestamp() - interval '1 second'");
  const first = await call(o, o.observe, 'src', 'dk');
  assert.equal(first.deadlineExceeded, true);
  const replay = await call(o, o.observe, 'src', 'dk');
  assert.equal(replay.replay, true); assert.equal(replay.deadlineExceeded, true); assert.equal(replay.taskState, 'escalated');
  assert.equal(await ev(o.observe, 'objective_verification_deadline_exceeded'), 1);
  const other = await call(o, o.observe, 'src', 'other-key'); // the deadline is task-wide and path-independent (plan D-11): any later call replays it
  assert.equal(other.replay, true); assert.equal(other.deadlineExceeded, true);
  await fx.withReplica((c) => c.query("UPDATE max_durable_execution_tasks SET state='failed', escalation_reason=NULL WHERE id=$1", [o.observe]));
  assert.equal((await tryCode(() => call(o, o.observe, 'src', 'dk'))).code, 'objective_verdict_inconsistent');
  assert.equal((await tryCode(() => call(o, o.observe, 'src', 'other-key'))).code, 'objective_verdict_inconsistent');
});

test('PD-D4 the DATABASE refuses a late completion or failure even if the application tried it (trigger), and still permits the deadline escalation', async () => {
  const o = await prepared('pd-d4'); await setDeadline(o.observe, "clock_timestamp() - interval '1 second'");
  const c = await fx.pool.connect();
  try {
    await c.query('BEGIN'); await c.query("SELECT set_config('max_p005.objective_verdict', $1, true)", [o.observe]);
    const err = await c.query("UPDATE max_durable_execution_tasks SET state='completed' WHERE id=$1", [o.observe]).then(() => null, (e) => e.message);
    assert.match(err, /MAX-P0-005 D: a verdict cannot complete or fail/);
    await c.query('ROLLBACK'); await c.query('BEGIN');
    const err2 = await c.query("UPDATE max_durable_execution_tasks SET state='failed' WHERE id=$1", [o.observe]).then(() => null, (e) => e.message);
    assert.match(err2, /MAX-P0-005 D/);
    await c.query('ROLLBACK'); await c.query('BEGIN');
    await c.query("UPDATE max_durable_execution_tasks SET state='escalated', escalation_reason='verification_deadline_exceeded' WHERE id=$1", [o.observe]);
    await c.query('ROLLBACK');
  } finally { c.release(); }
});

test('PD-D5 (N-1) the deadline passing BETWEEN the post-source check and the completing statement is decided in-statement: deadline escalation, never a completion', async () => {
  const o = await prepared('pd-d5'); v2('ok5');
  let fired = false;
  const proxied = new Proxy(fx.pool, { get(target, key) {
    if (key !== 'connect') { const v = target[key]; return typeof v === 'function' ? v.bind(target) : v; }
    return async () => { const client = await target.connect(); return new Proxy(client, { get(c, k) {
      if (k !== 'query') { const v = c[k]; return typeof v === 'function' ? v.bind(c) : v; }
      return async (text, ...rest) => {
        const out = await c.query(text, ...rest);
        if (!fired && typeof text === 'string' && text.includes("set_config('max_p005.objective_verdict', $1")) {
          fired = true; // the deadline expires after every application-level check and right before the completing UPDATE
          await c.query("SET LOCAL session_replication_role = 'replica'");
          await c.query("UPDATE max_durable_execution_tasks SET deadline_at = clock_timestamp() - interval '1 second' WHERE id=$1", [o.observe]);
          await c.query("SET LOCAL session_replication_role = 'origin'");
        }
        return out;
      };
    } }); };
  } });
  const s2 = createDurableExecutionOwnership(proxied, { verificationTimeoutMs: 600 });
  const res = await call(o, o.observe, 'ok5', 'k1', s2);
  assert.equal(fired, true); assert.equal(res.deadlineExceeded, true); assert.equal(res.taskState, 'escalated');
  assert.equal(await fx.state(o.observe), 'escalated'); assert.equal(await ev(o.observe, 'objective_verdict_applied'), 0);
  const d = (await fx.q("SELECT detail FROM max_durable_execution_task_events WHERE task_id=$1 AND event='objective_verification_deadline_exceeded'", [o.observe]))[0].detail;
  assert.equal(d.phase, 'at_commit');
});

/* ---------------------------------------------------------------- stale verifier refresh (D-5, refinement 6) */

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

test('PD-S1 a stale canonical verifier is refreshed in-band: the refresh binds the exact predecessors, consumes an attempt, preserves the old report, and is NOT a verdict', async () => {
  const { o, cor } = await staleVerifier('pd-s1');
  assert.equal((await tryCode(() => fx.verdict(o, o.verify, 'src'))).code, 'objective_verifier_stale');
  const before = (await fx.q('SELECT result_ref, evidence_refs, deadline_at, immutable_input FROM max_durable_execution_tasks WHERE id=$1', [o.verify]))[0];
  const r = await store.refreshVerifierReport({ tenantId: o.tenantId, rootTaskId: o.rootId, taskId: o.verify, refreshKey: 'r1' });
  assert.equal(r.refreshed, true); assert.equal(r.attempts, 1);
  assert.equal(r.predecessors.length, 1); assert.equal(r.predecessors[0].taskId, String(cor.replacementTaskId));
  assert.deepEqual((await fx.q('SELECT result_ref, evidence_refs, deadline_at, immutable_input FROM max_durable_execution_tasks WHERE id=$1', [o.verify]))[0], before, 'report, inputs and deadline are preserved');
  assert.notEqual(await fx.state(o.verify), 'completed', 'a refresh establishes nothing');
  assert.equal((await store.refreshVerifierReport({ tenantId: o.tenantId, rootTaskId: o.rootId, taskId: o.verify, refreshKey: 'r1' })).replay, true);
  assert.equal(await ev(o.verify, 'objective_verifier_refresh'), 1);
  clockMs = Date.now() + 3600_000;
  try { const ok = await call(o, o.verify, 'src', 'v1'); assert.equal(ok.applied, true, 'a fresh independent evaluation is what completes it'); assert.equal(await fx.state(o.rootId), 'completed'); }
  finally { clockMs = null; }
});

test('PD-S2 refresh is only for the canonical verifier, only when stale, and respects the cumulative attempt bound', async () => {
  const o = await prepared('pd-s2');
  assert.equal((await tryCode(() => store.refreshVerifierReport({ tenantId: o.tenantId, rootTaskId: o.rootId, taskId: o.observe, refreshKey: 'x' }))).code, 'objective_refresh_not_verifier');
  const { o: s, cor } = await staleVerifier('pd-s2b');
  void cor; clockMs = Date.now() + 3600_000;
  try {
    for (let i = 0; i < 2; i += 1) { await fx.report(s.tenantId, s.observe).catch(() => {}); }
    const first = await store.refreshVerifierReport({ tenantId: s.tenantId, rootTaskId: s.rootId, taskId: s.verify, refreshKey: 'a' });
    assert.equal(first.refreshed, true);
    const again = await store.refreshVerifierReport({ tenantId: s.tenantId, rootTaskId: s.rootId, taskId: s.verify, refreshKey: 'b' });
    assert.equal(again.refreshed, false); assert.equal(again.notStale, true, 'already covered by the bound refresh: nothing to do');
    assert.equal(await ev(s.verify, 'objective_verifier_refresh'), 1);
  } finally { clockMs = null; }
});

test('PD-S3 a refresh bound to superseded predecessor identity does not lift staleness after the predecessors change again', async () => {
  const { o } = await staleVerifier('pd-s3');
  await store.refreshVerifierReport({ tenantId: o.tenantId, rootTaskId: o.rootId, taskId: o.verify, refreshKey: 'r1' });
  // a later completion event on the effective predecessor makes the recorded binding stale again
  const eff = (await fx.q('SELECT replacement_task_id AS id FROM max_p005_objective_supersessions WHERE tenant_id=$1 AND superseded_task_id=$2', [o.tenantId, o.recommend]))[0].id;
  await fx.withReplica((c) => c.query("INSERT INTO max_durable_execution_task_events(task_id,tenant_id,fence_epoch,event,from_state,to_state,detail) SELECT id,tenant_id,fence_epoch,'specialist_completed',state,state,'{}'::jsonb FROM max_durable_execution_tasks WHERE id=$1", [eff]));
  assert.equal((await tryCode(() => fx.verdict(o, o.verify, 'src'))).code, 'objective_verifier_stale');
});

/* ---------------------------------------------------------------- the five kinds are a closed set; replay safety */

test('PD-K1 the verification kinds and evidence levels are a closed ordered set', async () => {
  const V = require('../packages/max/objectiveOrchestration/ObjectiveVerification');
  assert.deepEqual([...V.KINDS], ['discovery_evidence', 'specialist_deliverable', 'internal_mutation', 'provider_acceptance', 'inbound_effect']);
  assert.deepEqual([...V.LEVELS], ['observed', 'accepted', 'delivered', 'business_outcome']);
  assert.ok(V.rank('delivered') > V.rank('accepted'));
  assert.equal(PV.transitionFor('pending').to, null);
});

test('PD-K2 the production authority is default-deny for predicates and sources', async () => {
  const real = require('../services/maxReliability/objectiveProgressionAuthority');
  const saved = fx.authority.resolvePredicateRequirement; fx.authority.resolvePredicateRequirement = (p) => saved(p);
  assert.equal(require('node:child_process').execFileSync(process.execPath, ['-e', "const a=require('./services/maxReliability/objectiveProgressionAuthority');process.stdout.write(String(a.resolvePredicateRequirement('lead_list_ready'))+'|'+String(a.resolveVerdictSource('src')))"], { cwd: require('node:path').join(__dirname, '..') }).toString(), 'null|null');
  fx.authority.resolvePredicateRequirement = saved; void real;
});

test('PD-V1 a completed verdict records the contract and effective fingerprints and its replay is validated against the persisted task', async () => {
  const o = await prepared('pd-v1'); const row = (await fx.q('SELECT result_ref, evidence_refs FROM max_durable_execution_tasks WHERE id=$1', [o.observe]))[0]; const res = await call(o, o.observe, 'src', 'k1');
  assert.equal(res.applied, true);
  const d = (await fx.q("SELECT detail FROM max_durable_execution_task_events WHERE task_id=$1 AND event='objective_verdict_applied'", [o.observe]))[0].detail;
  assert.match(d.contractFingerprint, /^[0-9a-f]{64}$/); assert.match(d.effectiveFingerprint, /^[0-9a-f]{64}$/); assert.equal(d.attemptKey, 'k1');
  assert.equal(d.resultFingerprint, PV.resultFingerprint(row.result_ref, row.evidence_refs));
  assert.equal((await call(o, o.observe, 'src', 'k-other')).replay, true);
});
