'use strict';
/**
 * MAX-P0-005 Package F -- governance completion on real PostgreSQL: least-privilege dispatch, atomic budget reservation/settlement/recovery,
 * operator halt/resume/escalate, heartbeat of waiting claims, driver-event visibility and bounded refused/exhausted verification.
 * Representative behavior with controlled providers; nothing here dispatches externally.
 */
const { test, before, after, beforeEach } = require('node:test');
const assert = require('node:assert/strict');
const F = require('./helpers/maxObjectiveGraphFixtures');
const { createTrackedPostgresPool, closePostgresPool } = require('./helpers/closePostgresPool');
const registry = require('../services/maxReliability/outcomeVerifiers/registry');
const catalog = require('../services/maxReliability/outcomeVerifiers/catalog');
const { createDurableExecutionOwnership } = require('../services/maxReliability/durableExecutionOwnership');
const { createMaxObjectiveDriver } = require('../services/maxReliability/maxObjectiveDriver');
const { scoutExecutors, transient } = require('../services/maxReliability/scoutObjectiveExecutors');

const ANCHOR = '10'; const OTHER = '11';
let fx; let saved; const extraPools = [];
const pools = async () => { const mk = () => { const p = createTrackedPostgresPool({ connectionString: fx.instance.connectionString, max: 6 }); extraPools.push(p); return p; }; return { pool: mk(), reader: mk() }; };
let skew = 0; let currentTenant = ANCHOR;
const clock = () => { skew += 120_000; return Date.now() + skew; }; // the same test clock seam as the fixture: every read advances 2 minutes

before(async () => {
  fx = await F.setup('e-driver-');
  await fx.pool.query(`
    CREATE TABLE prospects(id SERIAL PRIMARY KEY, client_id INTEGER NOT NULL, company_id INTEGER, email TEXT, phone TEXT, website TEXT, source TEXT, is_synthetic BOOLEAN NOT NULL DEFAULT false,
      icp_score NUMERIC, status TEXT, service_area_match TEXT, do_not_contact BOOLEAN DEFAULT false, ao_outreach_review_required BOOLEAN NOT NULL DEFAULT false,
      created_at TIMESTAMPTZ NOT NULL DEFAULT now());
    CREATE TABLE touchpoints(id SERIAL PRIMARY KEY, client_id INTEGER, action_type TEXT, outcome TEXT, external_ref TEXT, created_at TIMESTAMPTZ DEFAULT now());`);
  saved = { v: process.env.MAX_OBJECTIVE_VERIFIERS, d: process.env.MAX_OBJECTIVE_DRIVER, rv: fx.authority.resolveVerdictSource, rp: fx.authority.resolvePredicateRequirement };
  process.env.MAX_OBJECTIVE_VERIFIERS = 'true'; process.env.MAX_OBJECTIVE_DRIVER = 'true';
  fx.authority.resolveVerdictSource = (id) => registry.resolveVerdictSource(id);
  fx.authority.resolvePredicateRequirement = (p) => registry.resolvePredicateRequirement(p);
  void catalog;
});
after(async () => {
  for (const [k, v] of [['MAX_OBJECTIVE_VERIFIERS', saved.v], ['MAX_OBJECTIVE_DRIVER', saved.d]]) { if (v === undefined) delete process.env[k]; else process.env[k] = v; }
  // Await each pool's physical client closures before the synchronous pg_ctl stop in fx.close(); a bare end() can resolve first and the server
  // then terminates a still-open socket, surfacing as an uncaught 'terminating connection' error attributed to the last test.
  await Promise.all(extraPools.map((p) => closePostgresPool(p)));
  await fx.close();
});
beforeEach(() => { process.env.MAX_OBJECTIVE_DRIVER = 'true'; });

const rootState = async (o) => (await fx.q('SELECT state FROM max_durable_execution_tasks WHERE id=$1', [o.rootId]))[0].state;
const driverFor = async (executors, extra = {}) => {
  const { pool, reader } = await pools();
  return createMaxObjectiveDriver({ pool: extra.wrapPool ? extra.wrapPool(pool) : pool, verificationReaderPool: reader, executors, storeOptions: { verificationClock: clock }, tasks: extra.tasks && extra.tasks(pool, reader),
    options: { leaseMs: 1000, backoffBaseMs: 1, backoffMaxMs: 5, tenantIds: [currentTenant], ...(extra.options || {}) }, ...(extra.deps || {}) });
};
const insertProspect = (client, site) => fx.q(`INSERT INTO prospects (client_id, email, phone, website, source, icp_score, status, service_area_match, created_at)
   VALUES ($1,$2,'603-555-0100',$3,'places',84,'cold','manchester',now()) RETURNING id::text AS id`, [client, `office@${site}`, site]).then((r) => r[0].id);
const provider = (tenant, site, calls = { n: 0 }) => async () => { calls.n += 1; return { prospectIds: [await insertProspect(tenant, site)], provenance: 'controlled' }; };
const escalationOf = async (id) => (await fx.q('SELECT state, escalation_reason FROM max_durable_execution_tasks WHERE id=$1', [id]))[0];
const runUntil = async (d, pred, max = 10) => { for (let i = 0; i < max; i += 1) { await d.tick(); if (await pred()) return; } };
const budgetOf = (o) => fx.tasks.getObjectiveBudget({ tenantId: o.tenantId, rootTaskId: o.rootId });
const actor = (t) => F.actor(t);

test('F-1 least privilege: an executor that declares a provider or action class beyond the contract is denied before it runs, once, and escalated', async () => {
  currentTenant = '40';
  const calls = { n: 0 };
  const o1 = await fx.admitted('40', F.contract());
  const wrongProvider = scoutExecutors({ discover: provider('40', 'wp.test', calls) }); wrongProvider.scout.observe.provider = 'gemini';
  await (await driverFor(wrongProvider)).tick();
  assert.deepEqual(await escalationOf(o1.observe), { state: 'escalated', escalation_reason: 'governance_denied' });
  const o2 = await fx.admitted('40', F.contract());
  const sends = scoutExecutors({ discover: provider('40', 'sd.test', calls) }); sends.scout.observe.actionClasses = ['send_email'];
  await (await driverFor(sends)).tick();
  assert.equal((await escalationOf(o2.observe)).escalation_reason, 'governance_denied');
  assert.equal(calls.n, 0, 'a denied executor never runs');
  assert.equal(await fx.n('SELECT count(*) AS n FROM max_external_action_claims'), 0);
  assert.ok((await fx.q("SELECT 1 FROM max_durable_execution_task_events WHERE task_id=$1 AND event='objective_driver_decision' AND detail->>'decision'='dispatch_denied'", [o1.rootId])).length >= 1);
});

test('F-2 budget: reservation precedes a chargeable step, settlement converts it once, overspend escalates budget_exhausted, concurrent reservations cannot oversubscribe', async () => {
  currentTenant = '41';
  const o = await fx.admitted('41', F.contract({ budget: { caps: { calls: 10 } } })); // each specialist step may use a third of the cap
  const exec = scoutExecutors({ discover: provider('41', 'ok-budget.test'), budget: { calls: 2 } });
  await runUntil(await driverFor(exec), async () => ['completed', 'escalated', 'failed'].includes(await rootState(o)));
  assert.equal(await rootState(o), 'completed');
  assert.deepEqual(await budgetOf(o), { calls: { settledMicro: '2000000', reservedMicro: '0' } }, 'exactly one settlement, nothing left reserved');
  // over the step's share: escalated before the executor runs
  const calls = { n: 0 }; const o2 = await fx.admitted('41', F.contract({ budget: { caps: { calls: 10 } } }));
  const alerts = [];
  await (await driverFor(scoutExecutors({ discover: provider('41', 'too-big.test', calls), budget: { calls: 5 } }),
    { deps: { onAlert: alert => alerts.push(alert) } })).tick();
  assert.deepEqual(await escalationOf(o2.observe), { state: 'escalated', escalation_reason: 'budget_exhausted' }); assert.equal(calls.n, 0);
  assert.ok(alerts.some(a => a.type === 'objective_budget_rejected' && a.taskId === o2.observe));
  // unknown dimension is refused, never an unmetered call
  const o3 = await fx.admitted('41', F.contract({ budget: { caps: { calls: 10 } } })); const owner = await fx.claimRun('41', o3.observe);
  await assert.rejects(fx.tasks.reserveObjectiveBudget({ ...owner, dimension: 'usd', amount: 1 }), F.code('objective_budget_dimension_unknown'));
  // concurrent reservations are decided atomically: only what fits is admitted
  const o4 = await fx.admitted('41', F.contract({ budget: { caps: { calls: 10 } } })); const ow = await fx.claimRun('41', o4.observe);
  const both = await Promise.all([1, 2].map(() => fx.tasks.reserveObjectiveBudget({ ...ow, dimension: 'calls', amount: 2 })));
  assert.equal(new Set(both.map((r) => r.reservationId)).size, 1, 'one reservation per task, dimension and fence: a duplicate request is a replay, never a second charge');
  assert.equal((await budgetOf(o4)).calls.reservedMicro, '2000000', 'never more reserved than requested once');
});

test('F-3 budget recovery: a crash leaves the reservation durable; recovery releases it (no effect possible) and the retry is charged once', async () => {
  currentTenant = '42';
  const o = await fx.admitted('42', F.contract({ budget: { caps: { calls: 10 } } })); let attempt = 0;
  const exec = scoutExecutors({ discover: async () => { attempt += 1; if (attempt === 1) throw transient('provider_unavailable'); return provider('42', 'retry-charged.test')(); }, budget: { calls: 2 } });
  const d1 = await driverFor(exec); await d1.tick(); // abandoned mid-step
  assert.equal((await budgetOf(o)).calls.reservedMicro, '2000000', 'the reservation survives the crash');
  await fx.withReplica((c) => c.query("UPDATE max_durable_execution_tasks SET lease_expires_at = now() - interval '1 second' WHERE id=$1", [o.observe]));
  await runUntil(await driverFor(exec), async () => await rootState(o) === 'completed');
  assert.equal(await rootState(o), 'completed'); assert.equal(attempt, 2);
  assert.deepEqual(await budgetOf(o), { calls: { settledMicro: '2000000', reservedMicro: '0' } }, 'the crashed attempt was released, the retry settled once');
  assert.equal(await fx.n("SELECT count(*) AS n FROM max_durable_execution_task_events WHERE task_id=$1 AND event='objective_budget_released'", [o.rootId]), 1);
});

test('F-4 operator controls: halt stops dispatch and wakes, resume continues, escalate ends the objective; controls are authorized and idempotent', async () => {
  currentTenant = '43';
  const o = await fx.admitted('43', F.contract()); const exec = scoutExecutors({ discover: provider('43', 'halt-resume.test') });
  const base = { tenantId: '43', rootTaskId: o.rootId, actor: actor('43') };
  await assert.rejects(fx.tasks.controlObjective({ ...base, action: 'halt', controlKey: 'k0', actor: { id: 'mallory', authorizedTenantId: '999' } }), F.code('objective_admission_unauthorized'));
  assert.equal((await fx.tasks.controlObjective({ ...base, action: 'halt', controlKey: 'k1', reason: 'operator review' })).applied, true);
  assert.equal((await fx.tasks.controlObjective({ ...base, action: 'halt', controlKey: 'k1' })).replay, true);
  const d = await driverFor(exec);
  const t = await d.tick();
  assert.equal(await fx.state(o.observe), 'queued', 'halted: nothing claimed'); assert.ok(t.waiting.some((w) => w.reason === 'objective_halted'));
  const wake = await d.nextWakeAt(); assert.ok(wake === null || Date.parse(wake) > Date.now() + 30 * 60_000, 'a halted objective does not wake the driver');
  await fx.tasks.controlObjective({ ...base, action: 'resume', controlKey: 'k2' });
  await runUntil(d, async () => await rootState(o) === 'completed'); assert.equal(await rootState(o), 'completed');
  const e = await fx.admitted('43', F.contract());
  await fx.tasks.controlObjective({ tenantId: '43', rootTaskId: e.rootId, actor: actor('43'), action: 'escalate', controlKey: 'k3', reason: 'stop' });
  assert.deepEqual(await escalationOf(e.rootId), { state: 'escalated', escalation_reason: 'operator_escalated' });
  assert.equal(await fx.state(e.observe), 'cancelled'); await d.tick(); assert.equal(await fx.state(e.observe), 'cancelled');
});

test('F-5 a step claimed behind a slower one keeps its lease until its own execution begins', async () => {
  currentTenant = '44';
  // The reviewed Scout plan never has two ready steps at once, so the queue the driver sees for objective A also lists objective B's ready step:
  // both are claimed in one tick and (concurrency 1) the second waits behind a step that outlives the lease.
  const A = await fx.admitted('44', F.contract()); const B = await fx.admitted('44', F.contract());
  const wrapPool = (real) => ({ connect: (...a) => real.connect(...a), query: async (sql, params) => { const r = await real.query(sql, params);
    if (/parent_task_id=\$2 AND state = ANY/.test(sql) && Array.isArray(params[2]) && params[2].includes('queued') && String(params[1]) === A.rootId) r.rows.push({ id: B.observe }); return r; } });
  let n = 0;
  const slowThenFast = { scout: async () => { n += 1; if (n === 1) await new Promise((r) => setTimeout(r, 1800)); return { resultRef: { prospectIds: [await insertProspect('44', `hb-${n}.test`)], provenance: 'controlled' }, evidenceRefs: [] }; } };
  const t = await (await driverFor(slowThenFast, { wrapPool, options: { concurrency: 1, leaseMs: 1000, tenantIds: ['44'] } })).tick();
  assert.equal(t.reported.length >= 2, true, JSON.stringify({ r: t.reported, a: t.abandoned }));
  assert.deepEqual(t.abandoned, [], 'the waiting claim was heartbeated; it was not lost to lease expiry');
});

test('F-6 a failed driver-event write is visible: counted, alerted once per tick, exposed in stats, and never silently lost', async () => {
  currentTenant = '45';
  const o = await fx.admitted('45', F.contract()); const alerts = [];
  const d = await driverFor(scoutExecutors({ discover: provider('45', 'evt.test') }), { deps: { onAlert: (a) => alerts.push(a) },
    tasks: (pool, reader) => { const real = createDurableExecutionOwnership(pool, { verificationReaderPool: reader, verificationClock: clock }); return { ...real, recordDriverEvent: async () => { throw Object.assign(new Error('disk full'), { code: 'event_write_failed' }); } }; } });
  const t = await d.tick();
  assert.ok(t.eventFailures > 0 && d.stats().eventFailures === t.eventFailures);
  assert.equal(alerts.filter((a) => a.type === 'objective_driver_event_persist_failed').length, 1, 'one alert per tick, not a flood');
  assert.equal(await fx.state(o.observe), 'completed', 'the work itself still proceeds');
});

test('F-7 refused verification and exhausted refreshes are bounded: each escalates once instead of repeating forever', async () => {
  currentTenant = '46';
  // refused: the contract names no predicate for the recommend step, so its verification is refused every time
  const o = await fx.admitted('46', F.contract({ successPredicates: ['lead_list_ready'] }));
  const d = await driverFor(scoutExecutors({ discover: provider('46', 'refused.test') }), { options: { maxRefusals: 3 } });
  await runUntil(d, async () => (await escalationOf(o.recommend)).state === 'escalated', 8);
  assert.deepEqual(await escalationOf(o.recommend), { state: 'escalated', escalation_reason: 'verification_refused_exhausted' });
  assert.equal(await fx.n("SELECT count(*) AS n FROM max_durable_execution_task_events WHERE task_id=$1 AND detail->>'decision'='verification_refused' AND detail->>'taskId'=$2", [o.rootId, o.recommend]), 3);
  // refresh: a verifier that stays stale after the allowed refreshes is escalated, not refreshed forever
  currentTenant = '47';
  const p = await fx.admitted('47', F.contract()); let refreshes = 0;
  const stale = await driverFor(scoutExecutors({ discover: provider('47', 'stale-refresh.test') }), { options: { maxRefreshesPerTask: 2 },
    tasks: (pool, reader) => { const real = createDurableExecutionOwnership(pool, { verificationReaderPool: reader, verificationClock: clock });
      return { ...real, applyVerdict: async () => { throw Object.assign(new Error('stale'), { code: 'objective_verifier_stale' }); }, refreshVerifierReport: async () => { refreshes += 1; return { refreshed: true }; } }; } });
  await stale.tick();
  assert.equal(refreshes, 2); assert.deepEqual(await escalationOf(p.observe), { state: 'escalated', escalation_reason: 'verifier_refresh_exhausted' });
});
