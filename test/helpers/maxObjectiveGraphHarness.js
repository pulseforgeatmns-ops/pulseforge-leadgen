'use strict';
/**
 * MAX-P0-005 Package C-R1: multi-process harness. Spawns independent OS processes (own pools) that drive the real
 * store, a seeded PRNG, structural graph snapshots (ids stripped) and the durable-graph invariants.
 */
const path = require('node:path');
const { fork } = require('node:child_process');
const assert = require('node:assert/strict');

const WORKER = path.join(__dirname, 'maxObjectiveGraphWorker.cjs');

function rng(seed) { // mulberry32
  let a = (seed >>> 0) || 1;
  const next = () => { a = (a + 0x6D2B79F5) >>> 0; let t = a; t = Math.imul(t ^ (t >>> 15), t | 1); t ^= t + Math.imul(t ^ (t >>> 7), t | 61); return ((t ^ (t >>> 14)) >>> 0) / 4294967296; };
  return { next, int: (lo, hi) => lo + Math.floor(next() * (hi - lo + 1)), pick: (xs) => xs[Math.floor(next() * xs.length)], chance: (p) => next() < p };
}

async function spawnWorker(databaseUrl) {
  const child = fork(WORKER, [], { env: { ...process.env, DATABASE_URL: databaseUrl }, stdio: ['ignore', 'inherit', 'inherit', 'ipc'] });
  const pending = new Map(); let seq = 0; let dead = null;
  const settleAll = (v) => { for (const [, r] of pending) r(v); pending.clear(); };
  child.on('message', (m) => { if (m.ready) return; const r = pending.get(m.id); if (r) { pending.delete(m.id); r(m); } });
  child.on('exit', (code, signal) => { dead = { code, signal }; settleAll({ ok: false, crashed: true, signal, error: { code: 'worker_exited', message: `exit ${code} ${signal}` } }); });
  await new Promise((resolve, reject) => { child.once('message', (m) => (m.ready ? resolve() : reject(new Error('worker failed to start')))); child.once('exit', () => reject(new Error('worker exited during start'))); });
  return {
    pid: child.pid,
    call(op, args, crash) {
      if (dead) return Promise.resolve({ ok: false, crashed: true, signal: dead.signal, error: { code: 'worker_exited' } });
      const id = ++seq; return new Promise((resolve) => { pending.set(id, resolve); child.send({ id, op, args, crash }); });
    },
    get dead() { return dead; },
    async close() { if (!dead) { child.send({ cmd: 'exit' }); await new Promise((r) => { child.once('exit', r); setTimeout(() => { child.kill('SIGKILL'); }, 3000); }); } },
    kill() { child.kill('SIGKILL'); },
  };
}

/** Structural (id-free) snapshot of an objective graph: stable across tenants and runs. */
async function snapshot(q, tenantId, rootId) {
  const root = (await q('SELECT state FROM max_durable_execution_tasks WHERE id=$1 AND tenant_id=$2', [rootId, tenantId]))[0];
  const kids = await q(`SELECT t.id, t.state, t.execution_scope->>'stepId' AS step, split_part(t.logical_key, '#', 2) AS suffix
    FROM max_durable_execution_tasks t WHERE t.tenant_id=$1 AND t.parent_task_id=$2`, [tenantId, rootId]);
  const ev = await q(`SELECT t.id, e.event, count(*)::int AS n FROM max_durable_execution_task_events e JOIN max_durable_execution_tasks t ON t.id=e.task_id AND t.tenant_id=e.tenant_id
    WHERE t.tenant_id=$1 AND (t.parent_task_id=$2 OR t.id=$2) GROUP BY 1,2`, [tenantId, rootId]);
  const label = (k) => `${k.step}${k.suffix ? `#${k.suffix}` : ''}`;
  const byId = new Map(kids.map((k) => [k.id, label(k)])); byId.set(rootId, 'ROOT');
  const events = {}; for (const e of ev) { const k = byId.get(e.id); events[k] = events[k] || {}; events[k][e.event] = e.n; }
  const sup = Number((await q('SELECT count(*) n FROM max_p005_objective_supersessions WHERE tenant_id=$1 AND root_task_id=$2', [tenantId, rootId]))[0].n);
  const tasks = Object.fromEntries(kids.map((k) => [label(k), k.state]).sort());
  return { root: root && root.state, tasks, events: Object.fromEntries(Object.entries(events).sort().map(([k, v]) => [k, Object.fromEntries(Object.entries(v).sort())])), supersessions: sup };
}

const TERMINAL = ['completed', 'failed', 'escalated', 'cancelled'];
const BAD_CODE = (c) => !c || c === 'unknown' || /inconsistent/.test(c) || /^[0-9A-Z]{5}$/.test(c);

/** Durable-graph invariants that must hold after ANY interleaving or interruption. */
async function checkInvariants(fxq, o, contract, context = '') {
  const t = o.tenantId; const r = o.rootId; const where = `${context} root=${r}`;
  const plan = contract.plan; const maxAttempts = contract.verification.maxAttempts;
  const kids = await fxq('SELECT id, state, execution_scope->>\'role\' AS role FROM max_durable_execution_tasks WHERE tenant_id=$1 AND parent_task_id=$2', [t, r]);
  const root = (await fxq('SELECT state FROM max_durable_execution_tasks WHERE id=$1 AND tenant_id=$2', [r, t]))[0];
  const sup = await fxq('SELECT superseded_task_id, replacement_task_id FROM max_p005_objective_supersessions WHERE tenant_id=$1 AND root_task_id=$2', [t, r]);
  assert.ok(sup.length <= plan.maxReplans, `${where}: supersessions ${sup.length} > maxReplans ${plan.maxReplans}`);
  assert.equal(new Set(sup.map((s) => s.superseded_task_id)).size, sup.length, `${where}: a task was superseded twice`);
  assert.ok(kids.length <= plan.maxSteps + plan.maxReplans, `${where}: ${kids.length} children > maxSteps+maxReplans`);
  const ids = new Set(kids.map((k) => k.id));
  for (const s of sup) assert.ok(ids.has(s.superseded_task_id) && ids.has(s.replacement_task_id), `${where}: supersession references a missing child (partial correction)`);
  const ev = await fxq(`SELECT task_id, event, count(*)::int AS n FROM max_durable_execution_task_events WHERE tenant_id=$1 AND task_id = ANY($2::uuid[]) AND event IN ('objective_verdict_applied','objective_verification_error','objective_verification_exhausted') GROUP BY 1,2`, [t, kids.map((k) => k.id)]);
  for (const e of ev) {
    if (e.event === 'objective_verdict_applied') assert.ok(e.n <= 1, `${where}: verdict applied ${e.n}x`);
  }
  // Package D: error, pending and verifier-refresh observations are ONE cumulative attempt count per task.
  const att = await fxq(`SELECT task_id, count(*)::int AS n FROM max_durable_execution_task_events WHERE tenant_id=$1 AND task_id = ANY($2::uuid[])
    AND event IN ('objective_verification_error','objective_verification_pending','objective_verifier_refresh') GROUP BY 1`, [t, kids.map((k) => k.id)]);
  for (const a of att) assert.ok(a.n <= maxAttempts, `${where}: ${a.n} verification attempts > maxAttempts ${maxAttempts}`);
  // an applied verdict and the task state agree (no half-applied verdict)
  const applied = await fxq(`SELECT e.task_id, e.to_state, t.state FROM max_durable_execution_task_events e JOIN max_durable_execution_tasks t ON t.id=e.task_id AND t.tenant_id=e.tenant_id
    WHERE e.tenant_id=$1 AND e.event='objective_verdict_applied' AND t.parent_task_id=$2`, [t, r]);
  for (const a of applied) assert.ok(a.to_state === a.state || a.state === 'cancelled', `${where}: verdict event says ${a.to_state} but task is ${a.state}`);
  for (const k of kids) {
    const n = Number((await fxq(`SELECT count(*) n FROM max_durable_execution_task_events WHERE tenant_id=$1 AND task_id=$2 AND event='objective_verdict_applied'`, [t, k.id]))[0].n);
    if (k.state === 'completed') assert.equal(n, 1, `${where}: child ${k.id} is completed without exactly one applied verdict (reported is not verified)`);
  }
  if (TERMINAL.includes(root.state)) for (const k of kids) assert.ok(TERMINAL.includes(k.state), `${where}: root ${root.state} but child ${k.state}`);
  if (root.state === 'completed') {
    const superseded = new Set(sup.map((s) => s.superseded_task_id));
    for (const k of kids) assert.ok(k.state === 'completed' || superseded.has(k.id), `${where}: root completed with an unverified effective child (${k.state})`);
  }
  // N-5: a SIGKILLed or terminated backend is reaped by the server asynchronously, so under load the first read can still see its
  // connection `idle in transaction`. The property is that no lock LEAKS: poll (bounded) for the server to reap it, then assert zero.
  const countLocks = async () => Number((await fxq("SELECT count(*) n FROM pg_locks l JOIN pg_stat_activity a ON a.pid=l.pid WHERE a.datname=current_database() AND a.state LIKE 'idle in transaction%' AND a.pid<>pg_backend_pid()"))[0].n);
  let locks = await countLocks();
  for (let i = 0; locks !== 0 && i < 100; i += 1) { await new Promise((r) => setTimeout(r, 100)); locks = await countLocks(); }
  assert.equal(locks, 0, `${where}: a transaction is left open (leaked lock) after the 10s reap window`);
}

module.exports = { rng, spawnWorker, snapshot, checkInvariants, BAD_CODE, TERMINAL };
