'use strict';
/**
 * MAX-P0-005 Package C-R1 (C-10): seeded randomized interleavings across independent connection pools and separate
 * OS processes (progression, correction, verdict application, cancellation, recovery). Every seed is reproducible:
 * `R1C_SEED_BASE=<n> R1C_SEEDS=1` replays one interleaving. A failure prints the seed and the exact schedule.
 */
const { test, before, after } = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const F = require('./helpers/maxObjectiveGraphFixtures');
const H = require('./helpers/maxObjectiveGraphHarness');

const SEED_BASE = Number(process.env.R1C_SEED_BASE || 1);
const SEEDS = Number(process.env.R1C_SEEDS || 200);
const CONTRACT = () => F.contract({ plan: { maxSteps: 5, maxChildren: 6, maxReplans: 1, maxRetries: 4 },
  verification: { initialPollMs: 5000, maxPollMs: 60_000, maxAttempts: 2, backoffMultiplier: 2, deadlineAt: new Date(Date.now() + 1800_000).toISOString() } });
const TRUSTED = { trusted: true, sourceId: 'cls', failureClass: 'transient_provider_error', correctable: true };

let fx; let workers = [];
before(async () => {
  fx = await F.setup('max-p005-c-r1-seeded-');
  fx.setClassification(TRUSTED); fx.setBudget({ allowed: true });
  fx.source('src', 'verified'); fx.source('err', 'error'); fx.source('contra', 'contradicted');
  workers = [await H.spawnWorker(fx.instance.connectionString), await H.spawnWorker(fx.instance.connectionString)];
});
after(async () => { for (const w of workers) await w.close(); await fx.close(); });

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const PARENT_OPS = {
  progress: (a) => fx.tasks.progressObjective({ tenantId: a.tenantId, rootTaskId: a.rootId }),
  verdict: (a) => fx.tasks.applyVerdict({ tenantId: a.tenantId, rootTaskId: a.rootId, taskId: a.taskId, sourceId: a.sourceId || 'src', attemptKey: a.attemptKey || require('node:crypto').randomUUID() }),
  correct: (a) => fx.tasks.requestCorrection({ tenantId: a.tenantId, rootTaskId: a.rootId, taskId: a.taskId }),
  cancel: (a) => fx.tasks.cancel({ tenantId: a.tenantId, taskId: a.rootId, reason: 'r1-c-cancel' }),
  recover: (a) => fx.tasks.recoverExpired({ tenantId: a.tenantId }),
};
async function exec(who, op, args) {
  if (who === 'parent') {
    try { const v = await PARENT_OPS[op](args); return { ok: true, value: v }; }
    catch (e) { return { ok: false, error: { code: e && e.code ? String(e.code) : 'unknown', message: String(e && e.message).slice(0, 200) } }; }
  }
  return workers[who === 'w1' ? 0 : 1].call(op, args);
}

/** Build the seeded scenario: pre-state (deterministic, in the parent) + the op schedule. */
async function scenario(seed) {
  const r = H.rng(seed); const type = seed % 4; const tenantId = `r1c-${seed}`;
  const o = await fx.admitted(tenantId, CONTRACT());
  const base = { tenantId, rootId: o.rootId };
  const ops = []; const add = (op, extra = {}) => ops.push({ op, args: { ...base, ...extra } });
  if (type === 0) { // verify race (+ cancellation)
    await fx.report(tenantId, o.observe);
    for (let i = r.int(2, 4); i > 0; i -= 1) add('verdict', { taskId: o.observe });
    for (let i = r.int(1, 3); i > 0; i -= 1) add('progress');
    if (r.chance(0.5)) add('cancel'); if (r.chance(0.3)) add('recover');
  } else if (type === 1) { // correction race (+ cancellation), aggregate replan bound = 1
    const c = await fx.claimRun(tenantId, o.observe);
    await fx.tasks.fail({ tenantId, taskId: o.observe, ownershipToken: c.ownershipToken, fenceEpoch: c.fenceEpoch, reason: 'x', retryable: false });
    for (let i = r.int(2, 5); i > 0; i -= 1) add('correct', { taskId: o.observe });
    for (let i = r.int(1, 3); i > 0; i -= 1) add('progress');
    if (r.chance(0.5)) add('cancel');
  } else if (type === 2) { // verification attempt race (maxAttempts = 2)
    await fx.report(tenantId, o.observe);
    for (let i = r.int(2, 5); i > 0; i -= 1) add('verdict', { taskId: o.observe, sourceId: 'err', ...(r.chance(0.5) ? { attemptKey: `k${r.int(1, 3)}` } : {}) });
    if (r.chance(0.6)) add('verdict', { taskId: o.observe, sourceId: 'src' });
    add('progress');
  } else { // contradicted verdict races a correction of the same step (verdict -> failed -> held branch)
    await fx.report(tenantId, o.observe);
    for (let i = r.int(1, 3); i > 0; i -= 1) add('verdict', { taskId: o.observe, sourceId: 'contra' });
    for (let i = r.int(1, 3); i > 0; i -= 1) add('correct', { taskId: o.observe });
    add('progress'); if (r.chance(0.4)) add('cancel');
  }
  const schedule = ops.map((x) => ({ ...x, who: r.pick(['parent', 'w1', 'w2']), delay: r.int(0, 9) }));
  // shuffle (seeded)
  for (let i = schedule.length - 1; i > 0; i -= 1) { const j = r.int(0, i); [schedule[i], schedule[j]] = [schedule[j], schedule[i]]; }
  return { o, type, schedule };
}

const OUTCOMES = {};
test(`C-10 ${SEEDS} seeded interleavings across independent pools and OS processes preserve every graph invariant`, { timeout: 1_200_000 }, async () => {
  assert.ok(SEEDS >= 1);
  for (let seed = SEED_BASE; seed < SEED_BASE + SEEDS; seed += 1) {
    const s = await scenario(seed); const diag = () => `seed=${seed} type=${s.type} schedule=${JSON.stringify(s.schedule.map((x) => [x.who, x.op, x.delay, x.args.sourceId, x.args.attemptKey, x.args.taskId && 'task']))}`;
    try {
      const results = await Promise.all(s.schedule.map(async (x) => { await sleep(x.delay); return { ...x, res: await exec(x.who, x.op, x.args) }; }));
      for (const r of results) {
        if (!r.res.ok) assert.ok(!H.BAD_CODE(r.res.error.code), `unexpected error code ${r.res.error.code}: ${r.res.error.message} (${r.who} ${r.op})`);
      }
      await H.checkInvariants(fx.q, { tenantId: s.o.tenantId, rootId: s.o.rootId }, CONTRACT(), `seed ${seed}`);
      // idempotent convergence: more progression passes change nothing
      const before = JSON.stringify(await H.snapshot(fx.q, s.o.tenantId, s.o.rootId));
      await fx.tasks.progressObjective({ tenantId: s.o.tenantId, rootTaskId: s.o.rootId }); await fx.tasks.progressObjective({ tenantId: s.o.tenantId, rootTaskId: s.o.rootId });
      const snap = await H.snapshot(fx.q, s.o.tenantId, s.o.rootId);
      assert.equal(JSON.stringify(snap), before, 'progression is not idempotent after the interleaving');
      const key = `t${s.type}:${snap.root}:${snap.tasks.observe}:sup${snap.supersessions}`;
      OUTCOMES[key] = (OUTCOMES[key] || 0) + 1;
    } catch (e) { e.message = `${e.message}\n  REPRODUCE: R1C_SEED_BASE=${seed} R1C_SEEDS=1\n  ${diag()}`; throw e; }
  }
  // meaningful competing outcomes: both sides of each race were actually exercised
  const has = (re) => Object.keys(OUTCOMES).some((k) => re.test(k));
  if (SEEDS >= 100) {
    assert.ok(has(/^t0:cancelled:/) && has(/^t0:(running|queued|completed|blocked_dependency)[^:]*:completed:/), `type 0 did not exercise both cancel-wins and verdict-wins: ${JSON.stringify(OUTCOMES)}`);
    assert.ok(has(/^t1:cancelled:/) && has(/^t1:[a-z_]+:failed:sup1/), `type 1 did not exercise both cancel-wins and correction-wins: ${JSON.stringify(OUTCOMES)}`);
    assert.ok(has(/^t2:[a-z_]+:escalated:/) && has(/^t2:[a-z_]+:completed:/), `type 2 did not exercise both exhaustion and verification: ${JSON.stringify(OUTCOMES)}`);
  }
  const summary = { seedBase: SEED_BASE, seeds: SEEDS, processes: 3, outcomes: OUTCOMES };
  console.log(`R1C_SUMMARY ${JSON.stringify(summary)}`);
  if (process.env.R1C_REPORT) fs.writeFileSync(process.env.R1C_REPORT, JSON.stringify(summary, null, 2));
});
