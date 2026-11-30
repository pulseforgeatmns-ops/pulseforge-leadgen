'use strict';
/**
 * MAX-P0-005 Package C-R1 (C-11): crash and restart at EVERY statement boundary of each state-changing operation.
 * A separate OS process runs the operation and is killed (SIGKILL) or has its backend terminated
 * (pg_terminate_backend on the connection holding the transaction) before statement n, for n = 1..N, and after the
 * last statement returned. Afterwards the structural graph must equal EXACTLY the pre-state (rolled back) or EXACTLY
 * the state of an uninterrupted run (committed): never anything partial. A fresh process then re-runs the operation
 * and the graph converges to the uninterrupted result.
 */
const { test, before, after } = require('node:test');
const assert = require('node:assert/strict');
const F = require('./helpers/maxObjectiveGraphFixtures');
const H = require('./helpers/maxObjectiveGraphHarness');

const CONTRACT = (over = {}) => F.contract({ plan: { maxSteps: 5, maxChildren: 6, maxReplans: 1, maxRetries: 4, ...(over.plan || {}) },
  verification: { initialPollMs: 5000, maxPollMs: 60_000, maxAttempts: 2, backoffMultiplier: 2, deadlineAt: new Date(Date.now() + 1800_000).toISOString() } });
const TRUSTED = { trusted: true, sourceId: 'cls', failureClass: 'transient_provider_error', correctable: true };
let fx;
before(async () => {
  fx = await F.setup('max-p005-c-r1-crash-');
  fx.setClassification(TRUSTED); fx.setBudget({ allowed: true });
  fx.source('src', 'verified'); fx.source('err', 'error'); fx.source('contra', 'contradicted');
});
after(async () => { await fx.close(); });

const failObserve = async (o) => { const c = await fx.claimRun(o.tenantId, o.observe); await fx.tasks.fail({ tenantId: o.tenantId, taskId: o.observe, ownershipToken: c.ownershipToken, fenceEpoch: c.fenceEpoch, reason: 'x', retryable: false }); };
const SCENARIOS = {
  'verdict-verified': { contract: CONTRACT(), prepare: async (o) => { await fx.report(o.tenantId, o.observe); }, op: 'verdict', args: (o) => ({ taskId: o.observe, sourceId: 'src' }) },
  'verdict-attempts-exhausted': { contract: CONTRACT(), prepare: async (o) => { await fx.report(o.tenantId, o.observe); await fx.verdict(o, o.observe, 'err', { attemptKey: 'first' }); }, op: 'verdict', args: (o) => ({ taskId: o.observe, sourceId: 'err', attemptKey: 'second' }) },
  'verdict-contradicted-terminal': { contract: CONTRACT({ plan: { maxReplans: 0 } }), prepare: async (o) => { await fx.report(o.tenantId, o.observe); }, op: 'verdict', args: (o) => ({ taskId: o.observe, sourceId: 'contra' }) },
  'correction': { contract: CONTRACT(), prepare: async (o) => { await failObserve(o); }, op: 'correct', args: (o) => ({ taskId: o.observe }) },
  'cancel-root': { contract: CONTRACT(), prepare: async (o) => { await fx.report(o.tenantId, o.observe); }, op: 'cancel', args: () => ({}) },
};

let counter = 0;
async function fresh(name) {
  const sc = SCENARIOS[name]; counter += 1;
  const o = await fx.admitted(`r1k-${name}-${counter}`, sc.contract); await sc.prepare(o);
  return { o, sc, args: { tenantId: o.tenantId, rootId: o.rootId, ...sc.args(o) } };
}
const snap = (o) => H.snapshot(fx.q, o.tenantId, o.rootId);
const parentRun = async (op, args) => {
  try {
    if (op === 'verdict') return await fx.tasks.applyVerdict({ tenantId: args.tenantId, rootTaskId: args.rootId, taskId: args.taskId, sourceId: args.sourceId, ...(args.attemptKey ? { attemptKey: args.attemptKey } : {}) });
    if (op === 'correct') return await fx.tasks.requestCorrection({ tenantId: args.tenantId, rootTaskId: args.rootId, taskId: args.taskId });
    return await fx.tasks.cancel({ tenantId: args.tenantId, taskId: args.rootId, reason: 'r1-c-cancel' });
  } catch (e) { return { error: e.code }; }
};

for (const name of Object.keys(SCENARIOS)) {
  for (const mode of ['sigkill', 'terminate']) {
    test(`K-${name} ${mode}: every statement boundary is atomic and recoverable`, { timeout: 600_000 }, async () => {
      // uninterrupted reference run (in a separate OS process, which also measures the statement count)
      const ref = await fresh(name); const w0 = await H.spawnWorker(fx.instance.connectionString);
      const clean = await w0.call(ref.sc.op, ref.args); await w0.close();
      assert.ok(clean.ok, `reference run failed: ${JSON.stringify(clean.error)}`);
      const N = clean.queries; assert.ok(N >= 4, `statement count ${N}`);
      const post = await snap(ref.o);
      await H.checkInvariants(fx.q, ref.o, ref.sc.contract, 'reference');
      let rolledBack = 0; let committed = 0;
      const points = [...Array.from({ length: N }, (_, i) => i + 1), ...(mode === 'sigkill' ? ['after'] : [])];
      for (const at of points) {
        const t = await fresh(name); const pre = await snap(t.o);
        const w = await H.spawnWorker(fx.instance.connectionString);
        const res = await w.call(t.sc.op, t.args, { mode, at });
        if (mode === 'sigkill') assert.equal(res.crashed, true, `${name} at ${at}: worker was not killed`);
        await w.close().catch(() => {});
        const mid = await snap(t.o);
        const isPre = JSON.stringify(mid) === JSON.stringify(pre); const isPost = JSON.stringify(mid) === JSON.stringify(post);
        assert.ok(isPre || isPost, `${name} ${mode} at statement ${at}/${N}: PARTIAL STATE\n pre=${JSON.stringify(pre)}\n mid=${JSON.stringify(mid)}\n post=${JSON.stringify(post)}`);
        if (isPre && !isPost) rolledBack += 1; else committed += 1;
        await H.checkInvariants(fx.q, t.o, t.sc.contract, `${name} ${mode} at ${at}`);
        // restart: a fresh process re-runs the operation; no leaked lock (would surface as busy), converges to the clean result
        const w2 = await H.spawnWorker(fx.instance.connectionString);
        const again = await w2.call(t.sc.op, t.args); await w2.close();
        if (!again.ok) assert.notEqual(again.error.code, 'objective_progression_busy', `${name} ${mode} at ${at}: lock leaked by the killed process`);
        assert.deepEqual(await snap(t.o), post, `${name} ${mode} at ${at}: did not converge to the uninterrupted result after restart`);
        // idempotent replay: the same call again changes nothing
        await parentRun(t.sc.op, t.args);
        assert.deepEqual(await snap(t.o), post, `${name} ${mode} at ${at}: replay changed the graph`);
      }
      assert.ok(rolledBack >= 1, 'no boundary rolled back (harness is not interrupting the transaction)');
      console.log(`R1K_SUMMARY ${JSON.stringify({ scenario: name, mode, statements: N, boundaries: points.length, rolledBack, committed })}`);
    });
  }
}

test('K-fence a SIGKILLed owner is fenced out after its lease expires and the task is reclaimed', { timeout: 60_000 }, async () => {
  const o = await fx.admitted('r1k-fence', CONTRACT());
  const w = await H.spawnWorker(fx.instance.connectionString);
  const claimed = await w.call('claim', { tenantId: o.tenantId, taskId: o.observe, ownerToken: 'doomed', leaseMs: 1000 });
  assert.ok(claimed.ok && claimed.value, 'claim failed');
  const stale = { tenantId: o.tenantId, taskId: o.observe, ownershipToken: claimed.value.ownershipToken, fenceEpoch: claimed.value.fenceEpoch };
  assert.ok((await w.call('start', stale)).ok);
  w.kill(); await new Promise((r) => setTimeout(r, 1500));
  await fx.tasks.recoverExpired({ tenantId: o.tenantId });
  assert.equal(await fx.state(o.observe), 'recovery_required');
  // the dead owner is already fenced out before anyone reclaims
  await assert.rejects(fx.tasks.reportCompletion({ ...stale, resultRef: { ok: 'stale' }, evidenceRefs: ['x'] }), F.code('durable_task_fenced'));
  await fx.tasks.revalidateDependencies({ tenantId: o.tenantId, taskId: o.observe, dependencyRefs: [] });
  assert.equal(await fx.state(o.observe), 'queued');
  const next = await fx.tasks.claimTask({ tenantId: o.tenantId, taskId: o.observe, ownerToken: 'successor' });
  assert.ok(next, 'task was not reclaimable after owner death');
  assert.ok(Number(next.fenceEpoch) > Number(stale.fenceEpoch), 'fence epoch did not advance');
  await assert.rejects(fx.tasks.reportCompletion({ ...stale, resultRef: { ok: 'stale' }, evidenceRefs: ['x'] }), F.code('durable_task_fenced'));
  await assert.rejects(fx.tasks.fail({ ...stale, reason: 'x', retryable: false }), F.code('durable_task_fenced'));
  assert.equal(await fx.state(o.observe), 'claimed');
  await H.checkInvariants(fx.q, o, CONTRACT(), 'fence');
});
