'use strict';
/**
 * MAX-P0-005 Package C-R1: an independent OS process with its OWN connection pool, driving the real durable
 * store against a disposable PostgreSQL. Commands arrive over IPC; each reply carries the public error code.
 *
 * Crash injection (test only, local to this process):
 *   crash: { mode: 'sigkill' | 'terminate', at: n }   kill before the n-th SQL statement of the operation
 *   crash: { mode: ..., at: 'after' }                 kill after the last statement returned (post-commit, pre-reply)
 * `queries` in every reply is the exact statement count of the operation (the boundary count for a later crash run).
 * 'terminate' runs pg_terminate_backend(pg_backend_pid()) on the very connection holding the transaction.
 */
const { Pool } = require('pg');
const { AsyncLocalStorage } = require('node:async_hooks');
const path = require('node:path');
const R = (p) => require(path.join(__dirname, '..', '..', p));
const { createDurableExecutionOwnership } = R('services/maxReliability/durableExecutionOwnership');
const authority = R('services/maxReliability/objectiveProgressionAuthority');
const { makeSource, FIXTURE_CATALOG } = require('./maxObjectiveGraphFixtures');

process.env.MAX_AUTONOMOUS_OBJECTIVES = 'true';
process.env.MAX_DURABLE_TASKS = 'true';

const sources = new Map([['src', makeSource('src', 'verified')], ['err', makeSource('err', 'error')], ['contra', makeSource('contra', 'contradicted')], ['pend', makeSource('pend', 'pending')]]);
// F1/F6: a source that throws, and one that outlives a short task deadline (crash matrix boundaries).
const withAuthority = (id, verify) => ({ id, trusted: true, authority: makeSource('src', 'verified').authority, verify });
sources.set('boom', withAuthority('boom', async () => { throw new Error('provider exploded'); }));
sources.set('crossing', withAuthority('crossing', async (ctx) => { await new Promise((r) => setTimeout(r, 2700)); return makeSource('src', 'verified').verify(ctx); }));
authority.resolveVerdictSource = (id) => sources.get(id) || null;
authority.resolvePredicateRequirement = (p) => FIXTURE_CATALOG[p] || null;
authority.classifyFailure = async () => ({ trusted: true, sourceId: 'cls', failureClass: 'transient_provider_error', correctable: true });
authority.authorizeCorrection = async () => ({ allowed: true });

const pool = new Pool({ connectionString: process.env.DATABASE_URL, max: 4 });
const als = new AsyncLocalStorage(); // per-operation context: one worker may run several operations concurrently

function instrument(client) {
  const original = client.query.bind(client);
  client.query = async (...args) => {
    const hook = als.getStore();
    if (!hook) return original(...args);
    hook.n += 1;
    if (hook.crash && hook.crash.at === hook.n) {
      if (hook.crash.mode === 'sigkill') process.kill(process.pid, 'SIGKILL');
      else { await original('SELECT pg_terminate_backend(pg_backend_pid())').catch(() => {}); }
    }
    return original(...args);
  };
  return client;
}
const facade = new Proxy(pool, {
  get(target, key) {
    if (key === 'connect') return async () => instrument(await target.connect());
    const v = target[key];
    return typeof v === 'function' ? v.bind(target) : v;
  },
});
// Package D: every worker call is due (the fixture's earlier attempt scheduled its next check a few minutes ahead); deadlines still use the database clock.
const store = createDurableExecutionOwnership(facade, { verificationClock: () => Date.now() + 3600_000 });

const OPS = {
  progress: (a) => store.progressObjective({ tenantId: a.tenantId, rootTaskId: a.rootId }),
  verdict: (a) => store.applyVerdict({ tenantId: a.tenantId, rootTaskId: a.rootId, taskId: a.taskId, sourceId: a.sourceId || 'src', attemptKey: a.attemptKey || require('node:crypto').randomUUID() }),
  refresh: (a) => store.refreshVerifierReport({ tenantId: a.tenantId, rootTaskId: a.rootId, taskId: a.taskId, refreshKey: a.attemptKey || 'rk' }),
  correct: (a) => store.requestCorrection({ tenantId: a.tenantId, rootTaskId: a.rootId, taskId: a.taskId }),
  cancel: (a) => store.cancel({ tenantId: a.tenantId, taskId: a.rootId, reason: 'r1-c-cancel' }),
  recover: (a) => store.recoverExpired({ tenantId: a.tenantId }),
  claim: async (a) => store.claimTask({ tenantId: a.tenantId, taskId: a.taskId, ownerToken: a.ownerToken || `w${process.pid}`, ...(a.leaseMs ? { leaseMs: a.leaseMs } : {}) }),
  start: (a) => store.start({ tenantId: a.tenantId, taskId: a.taskId, ownershipToken: a.ownershipToken, fenceEpoch: a.fenceEpoch }),
  report: (a) => store.reportCompletion({ tenantId: a.tenantId, taskId: a.taskId, ownershipToken: a.ownershipToken, fenceEpoch: a.fenceEpoch, resultRef: a.resultRef || { ok: true }, evidenceRefs: ['specialist:ref'] }),
  fail: (a) => store.fail({ tenantId: a.tenantId, taskId: a.taskId, ownershipToken: a.ownershipToken, fenceEpoch: a.fenceEpoch, reason: 'x', retryable: false }),
};

process.on('message', async (msg) => {
  const send = (x) => process.send({ id: msg.id, ...x });
  if (msg.cmd === 'exit') { await pool.end().catch(() => {}); process.exit(0); }
  const fn = OPS[msg.op];
  if (!fn) return send({ ok: false, error: { code: 'unknown_op', message: msg.op } });
  const hook = { n: 0, crash: msg.crash && msg.crash.at !== 'after' ? msg.crash : null };
  try {
    const value = await als.run(hook, () => fn(msg.args || {}));
    if (msg.crash && msg.crash.at === 'after') process.kill(process.pid, 'SIGKILL');
    send({ ok: true, value: JSON.parse(JSON.stringify(value === undefined ? null : value)), queries: hook.n });
  } catch (e) {
    send({ ok: false, error: { code: e && e.code ? String(e.code) : 'unknown', message: String(e && e.message).slice(0, 300), reason: e && e.reason }, queries: hook.n });
  }
});
process.send({ ready: true });
