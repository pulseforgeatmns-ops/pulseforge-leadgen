'use strict';
/**
 * MAX-P0-005 Package E -- the default-off Max objective driver on real PostgreSQL (representative behavior, controlled test providers,
 * no live dispatch). The headline case is a bounded Anchor Cleaning prospecting objective: accepted, planned, delegated to Scout,
 * continued by a brand-new driver/process after the initiating session is gone, independently verified and persisted.
 */
const { test, before, after, beforeEach } = require('node:test');
const assert = require('node:assert/strict');
const F = require('./helpers/maxObjectiveGraphFixtures');
const { createTrackedPostgresPool, closePostgresPool } = require('./helpers/closePostgresPool');
const registry = require('../services/maxReliability/outcomeVerifiers/registry');
const catalog = require('../services/maxReliability/outcomeVerifiers/catalog');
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
  // Await physical client closure before the synchronous pg_ctl stop in fx.close(); a bare end() can resolve first (flaky 'terminating connection' after the last test).
  await Promise.all(extraPools.map((p) => closePostgresPool(p)));
  await fx.close();
});
beforeEach(() => { process.env.MAX_OBJECTIVE_DRIVER = 'true'; });

const insertProspect = (client, f = {}) => fx.q(
  `INSERT INTO prospects (client_id, email, phone, website, source, icp_score, status, service_area_match, do_not_contact, created_at)
   VALUES ($1,$2,$3,$4,$5,$6,'cold',$7,$8,$9) RETURNING id::text AS id`,
  [client, f.email === undefined ? `office@${f.site}` : f.email, f.phone || '603-555-0100', f.site, f.source || 'places', f.icp ?? 84, f.area === undefined ? 'manchester' : f.area, f.dnc || false, f.createdAt || new Date()]).then((r) => r[0].id);
/** A controlled Scout provider: it only writes the tenant's own prospect rows (as Scout would) and reports their ids. */
const providerFor = (tenant, sites, calls = { n: 0 }) => async () => {
  calls.n += 1; const ids = [];
  for (const site of sites) ids.push(await insertProspect(tenant, { site }));
  return { prospectIds: ids, provenance: 'controlled_test_provider' };
};
const driverFor = async (executors, extra = {}) => {
  const { pool, reader } = await pools();
  return createMaxObjectiveDriver({ pool, verificationReaderPool: extra.reader || reader, executors, storeOptions: { verificationClock: clock },
    options: { leaseMs: 1000, backoffBaseMs: 1, backoffMaxMs: 5, alertAfterFailures: 2, tenantIds: [currentTenant], ...(extra.options || {}) }, ...(extra.deps || {}) });
};
const rootState = async (o) => (await fx.q('SELECT state FROM max_durable_execution_tasks WHERE id=$1', [o.rootId]))[0].state;
const events = (o, name) => fx.q('SELECT detail FROM max_durable_execution_task_events WHERE task_id=$1 AND event=$2 ORDER BY id', [o.rootId, name]);
async function runUntil(driver, o, pred, max = 12) { let last; for (let i = 0; i < max; i += 1) { last = await driver.tick(); if (await pred(last)) return last; } return last; }
const terminal = async (o) => ['completed', 'failed', 'cancelled', 'escalated'].includes(await rootState(o));

test('E-1 Anchor Cleaning objective: accepted, planned, delegated to Scout, continued by a NEW driver after the initiating session is gone, verified and persisted', async () => {
  const o = await fx.admitted(ANCHOR, F.contract({ successPredicates: ['lead_list_ready', 'evidence_verified'] })); // the initiating session ends here
  const calls = { n: 0 };
  const executors = scoutExecutors({ discover: providerFor(ANCHOR, ['harbor-law.test', 'granite-cpa.test', 'harbor-law.test'], calls) });
  assert.equal((await fx.n("SELECT count(*) AS n FROM max_durable_execution_tasks WHERE parent_task_id=$1 AND state='queued'", [o.rootId])) >= 1, true);

  const first = await driverFor(executors, { options: { maxTasksPerTick: 1 } });          // a first process does some work...
  const t1 = await first.tick();
  assert.equal(t1.claimed, 1); assert.equal(await rootState(o) === 'completed', false);
  assert.equal(await fx.state(o.observe), 'completed', 'the observe step was verified before the process died');
  // ...and is gone (nothing in memory carries over): a brand-new driver with brand-new pools continues from the durable state only.
  const second = await driverFor(executors);
  await runUntil(second, o, () => terminal(o));
  assert.equal(await rootState(o), 'completed');
  for (const step of [o.observe, o.recommend, o.verify]) assert.equal(await fx.state(step), 'completed');
  const verdicts = (await fx.q("SELECT detail FROM max_durable_execution_task_events WHERE task_id=$1 AND event='objective_verdict_applied'", [o.observe]))[0].detail;
  assert.equal(verdicts.evidenceRefs.length, 2, 'two unique businesses; the duplicate counts once');
  const rec = (await fx.q('SELECT result_ref FROM max_durable_execution_tasks WHERE id=$1', [o.recommend]))[0].result_ref;
  assert.equal(rec.recommendations.length, 2);
  assert.ok((await events(o, 'objective_driver_decision')).length >= 6, 'every driver decision is a persisted event');
  assert.equal(await fx.n('SELECT count(*) AS n FROM max_external_action_claims'), 0, 'no external dispatch of any kind');
  assert.equal(calls.n, 1, 'Scout discovery ran exactly once: the replacement driver continued from durable state and never re-discovered');
});

test('E-2 interruption and recovery: a transient pre-effect failure is recovered by the store within the retry budget, then the objective completes', async () => {
  currentTenant = '12';
  const o = await fx.admitted('12', F.contract());
  let attempt = 0;
  const flaky = scoutExecutors({ discover: async () => { attempt += 1; if (attempt === 1) throw transient('provider_unavailable'); return providerFor('12', ['north-end-law.test'])(); } });
  const d = await driverFor(flaky);
  const t1 = await d.tick();
  assert.deepEqual(t1.abandoned.map((a) => a.why), ['transient']);
  assert.equal(await fx.state(o.observe), 'running', 'abandoned, not failed: nothing is retried until its lease expires');
  await fx.withReplica((c) => c.query("UPDATE max_durable_execution_tasks SET lease_expires_at = now() - interval '1 second' WHERE id=$1", [o.observe]));
  const survivor = await driverFor(flaky); // yet another process
  await runUntil(survivor, o, () => terminal(o));
  assert.equal(await rootState(o), 'completed'); assert.equal(attempt, 2);
  assert.equal(Number((await fx.q('SELECT recovery_attempts FROM max_durable_execution_tasks WHERE id=$1', [o.observe]))[0].recovery_attempts), 1);
});

test('E-3 verification failure: unqualified evidence is contradicted; stale and future-dated evidence fail closed; nothing downstream runs', async () => {
  currentTenant = '13';
  // contradicted: every prospect is do-not-contact
  const o = await fx.admitted('13', F.contract()); const spy = { recommend: 0 };
  const bad = { scout: { observe: async () => ({ resultRef: { prospectIds: [await insertProspect('13', { site: 'dnc-firm.test', dnc: true })], count: 1, provenance: 'controlled' }, evidenceRefs: [] }),
    recommend: async () => { spy.recommend += 1; return { resultRef: {}, evidenceRefs: [] }; } } };
  const d = await driverFor(bad);
  await runUntil(d, o, () => terminal(o), 6);
  assert.equal(await fx.state(o.observe), 'failed'); assert.equal(spy.recommend, 0); assert.notEqual(await rootState(o), 'completed');
  // stale: the evidence is older than the contract's freshness bound -> not applied (pending), never completed
  const s = await fx.admitted('13', F.contract({ evidenceFreshnessMs: 60_000 }));
  await fx.withReplica((c) => c.query("UPDATE max_durable_execution_tasks SET created_at = now() - interval '2 hours' WHERE id=$1", [s.rootId]));
  const old = await insertProspect('13', { site: 'stale-firm.test', createdAt: new Date(Date.now() - 30 * 60_000) });
  const ds = await driverFor({ scout: { observe: async () => ({ resultRef: { prospectIds: [old], count: 1, provenance: 'controlled' }, evidenceRefs: [] }) } });
  const t = await ds.tick();
  assert.equal(await fx.state(s.observe), 'awaiting_verification'); assert.equal(t.verified.length, 0);
  assert.ok(t.waiting.some((w) => w.reason === 'pending'));
  const pend = (await fx.q("SELECT detail FROM max_durable_execution_task_events WHERE task_id=$1 AND event='objective_verification_pending'", [s.observe]))[0];
  assert.match(JSON.stringify(pend.detail), /evidence_stale/, 'the pending attempt names the freshness reason');
  // future-dated: fails closed (the step is contradicted/unverifiable, never completed)
  const f = await fx.admitted('13', F.contract());
  const future = await insertProspect('13', { site: 'future-firm.test', createdAt: new Date(Date.now() + 3600_000) });
  const df = await driverFor({ scout: { observe: async () => ({ resultRef: { prospectIds: [future], count: 1, provenance: 'controlled' }, evidenceRefs: [] }) } });
  await df.tick();
  assert.notEqual(await fx.state(f.observe), 'completed');
});

test('E-4 bounded retry: a step that keeps failing transiently is escalated when the retry budget is spent, never retried forever', async () => {
  currentTenant = '14';
  const o = await fx.admitted('14', F.contract());
  const budget = Number((await fx.q('SELECT retry_budget FROM max_durable_execution_tasks WHERE id=$1', [o.observe]))[0].retry_budget);
  const calls = { n: 0 };
  const alerts = [];
  const d = await driverFor(scoutExecutors({ discover: async () => { calls.n += 1; throw transient('provider_unavailable'); } }),
    { deps: { onAlert: alert => alerts.push(alert) } });
  for (let i = 0; i < budget + 3 && !(await terminal(o)); i += 1) {
    await d.tick();
    await fx.withReplica((c) => c.query("UPDATE max_durable_execution_tasks SET lease_expires_at = now() - interval '1 second' WHERE id=$1 AND state IN ('claimed','running')", [o.observe]));
  }
  await d.tick();
  assert.equal(await fx.state(o.observe), 'escalated');
  assert.equal(calls.n, budget + 1, 'the original attempt plus exactly the budgeted retries');
  assert.equal((await fx.q('SELECT escalation_reason FROM max_durable_execution_tasks WHERE id=$1', [o.observe]))[0].escalation_reason, 'retry_budget_exhausted');
  assert.ok(alerts.some(a => a.type === 'objective_lease_lost' && a.taskId === o.observe));
  assert.ok(alerts.some(a => a.type === 'objective_requires_intervention' && a.taskId === o.observe));
  // a definitive (non-transient) failure is never retried
  const o2 = await fx.admitted('14', F.contract()); const c2 = { n: 0 };
  const d2 = await driverFor({ scout: { observe: async () => { c2.n += 1; throw new Error('boom'); } } });
  await d2.tick(); await d2.tick();
  assert.equal(c2.n, 1); assert.equal(await fx.state(o2.observe), 'failed');
});

test('E-5 authorization boundaries: default-off, default-deny, tenant-bound evidence, distinct reader pool, no dispatch', async () => {
  currentTenant = '15';
  const o = await fx.admitted('15', F.contract());
  process.env.MAX_OBJECTIVE_DRIVER = 'false';
  const off = await driverFor(scoutExecutors({ discover: providerFor('15', ['x.test']) }));
  assert.deepEqual(await off.tick(), { skipped: 'driver_disabled' });
  assert.equal(await fx.state(o.observe), 'queued');
  process.env.MAX_OBJECTIVE_DRIVER = 'true';
  const deny = await driverFor({}); // no executor registered: nothing is claimed
  const t = await deny.tick();
  assert.equal(t.claimed, 0); assert.equal(await fx.state(o.observe), 'queued');
  assert.equal((await fx.q('SELECT ownership_token FROM max_durable_execution_tasks WHERE id=$1', [o.observe]))[0].ownership_token, null);
  // a provider that reaches into ANOTHER tenant's prospects cannot make them evidence
  const foreign = await insertProspect(OTHER, { site: 'other-tenant-firm.test' });
  const d = await driverFor({ scout: { observe: async () => ({ resultRef: { prospectIds: [foreign], count: 1, provenance: 'controlled' }, evidenceRefs: [] }) } });
  await runUntil(d, o, () => terminal(o), 4);
  assert.notEqual(await fx.state(o.observe), 'completed'); assert.notEqual(await rootState(o), 'completed');
  // the verification reader pool is required and must be distinct from the task pool
  const { pool } = await pools();
  assert.throws(() => createMaxObjectiveDriver({ pool, verificationReaderPool: pool, executors: {} }), (e) => e.code === 'driver_reader_pool_required');
  assert.throws(() => createMaxObjectiveDriver({ pool, executors: {} }), (e) => e.code === 'driver_reader_pool_required');
  assert.equal(await fx.n('SELECT count(*) AS n FROM max_external_action_claims'), 0);
});

test('E-6 reader unavailability: bounded backoff, no verification attempt consumed, durable operator alert, then recovery', async () => {
  currentTenant = '16';
  const o = await fx.admitted('16', F.contract());
  const { pool: realReader } = await pools(); let healthy = false;
  const flapping = { connect: (...a) => (healthy ? realReader.connect(...a) : Promise.reject(Object.assign(new Error('reader down'), { code: 'ECONNREFUSED' }))), query: (...a) => realReader.query(...a), on: () => {} };
  const alerts = [];
  const d = await driverFor(scoutExecutors({ discover: providerFor('16', ['elm-street-law.test']) }), { reader: flapping, deps: { onAlert: (a) => alerts.push(a) } });
  await d.tick(); await new Promise((r) => setTimeout(r, 30)); await d.tick(); await new Promise((r) => setTimeout(r, 30)); await d.tick();
  assert.equal(await fx.state(o.observe), 'awaiting_verification');
  assert.equal(await fx.n("SELECT count(*) AS n FROM max_durable_execution_task_events WHERE task_id=$1 AND event IN ('objective_verification_error','objective_verification_pending')", [o.observe]), 0, 'infrastructure outage consumes no attempt');
  assert.ok(alerts.length >= 1 && alerts[0].type === 'objective_verification_reader_unavailable');
  assert.ok((await events(o, 'objective_driver_alert')).length >= 1); assert.ok((await events(o, 'objective_driver_backoff')).length >= 2);
  healthy = true; await new Promise((r) => setTimeout(r, 30));
  await runUntil(d, o, () => terminal(o));
  assert.equal(await rootState(o), 'completed');
});

test('E-7 fairness and caps: one global cap per tick, least-recently-served tenant first', async () => {
  currentTenant = '20';
  const a = await fx.admitted('20', F.contract()); const b = await fx.admitted('21', F.contract());
  const d = await driverFor({ scout: { observe: async () => { throw new Error('stop'); } } }, { options: { maxTasksPerTick: 1, tenantIds: ['20', '21'] } });
  await d.tick(); await d.tick();
  const failedA = await fx.state(a.observe); const failedB = await fx.state(b.observe);
  assert.deepEqual([failedA, failedB].sort(), ['failed', 'failed'], 'the second tick served the other tenant instead of the same one again');
});

test('E-8 discovery freshness is per qualifying record: a stale record never rides on a fresh one, and a stale-only claim is pending, not contradicted', async () => {
  currentTenant = '30';
  const run = async (claimCount) => {
    const o = await fx.admitted('30', F.contract({ evidenceFreshnessMs: 60_000 }));
    await fx.withReplica((c) => c.query("UPDATE max_durable_execution_tasks SET created_at = now() - interval '2 hours' WHERE id=$1", [o.rootId]));
    const stale = await insertProspect('30', { site: `stale-${claimCount}.test`, createdAt: new Date(Date.now() - 30 * 60_000) });
    const fresh = await insertProspect('30', { site: `fresh-${claimCount}.test` });
    const d = await driverFor({ scout: { observe: async () => ({ resultRef: { prospectIds: [stale, fresh], ...(claimCount ? { count: claimCount } : {}), provenance: 'controlled' }, evidenceRefs: [] }) } });
    await d.tick(); return { o, stale, fresh };
  };
  const a = await run(0);
  assert.equal(await fx.state(a.o.observe), 'completed', 'the fresh record qualifies on its own');
  const refs = (await fx.q("SELECT detail FROM max_durable_execution_task_events WHERE task_id=$1 AND event='objective_verdict_applied'", [a.o.observe]))[0].detail.evidenceRefs;
  assert.deepEqual(refs, [`prospect:${a.fresh}`], 'the stale record is not in the verified set');
  const b = await run(2); // claims two qualified but only one is fresh: pending (refreshable), never verified, never contradicted
  assert.equal(await fx.state(b.o.observe), 'awaiting_verification');
  assert.match(JSON.stringify((await fx.q("SELECT detail FROM max_durable_execution_task_events WHERE task_id=$1 AND event='objective_verification_pending'", [b.o.observe]))[0].detail), /evidence_stale/);
});

test('E-9 tenantIds fails closed and out-of-scope tenants are untouched; wake scheduling only reflects actionable, in-scope work', async () => {
  const { pool, reader } = await pools();
  for (const bad of [[], null, '31', ['31', ''], ['31', { $ne: 1 }], [' '], ['a b']]) {
    assert.throws(() => createMaxObjectiveDriver({ pool, verificationReaderPool: reader, executors: {}, options: { tenantIds: bad } }), (e) => e.code === 'driver_tenant_scope_invalid', JSON.stringify(bad));
  }
  const inScope = await fx.admitted('31', F.contract()); const outScope = await fx.admitted('32', F.contract());
  const exec = scoutExecutors({ discover: providerFor('31', ['scoped-firm.test']) });
  currentTenant = '31';
  const none = await driverFor({}); // no executor registered: queued work is not actionable
  const idle = await none.nextWakeAt(); // only the persisted objective deadline (far away) may remain; nothing is due
  assert.ok(idle === null || Date.parse(idle) > Date.now() + 30 * 60_000, 'blocked / non-actionable work never wakes the driver');
  const d = await driverFor({ scout: { observe: exec.scout.observe, recommend: exec.scout.recommend } });
  assert.ok(await d.nextWakeAt(), 'registered executor + ready step: due now');
  await d.tick();
  assert.equal(await fx.state(outScope.observe), 'queued', 'an out-of-scope tenant is never claimed');
  assert.equal(await fx.n('SELECT count(*) AS n FROM max_durable_execution_task_events WHERE tenant_id=$1 AND event LIKE $2', ['32', 'objective_driver%']), 0);
  assert.ok(['completed', 'awaiting_verification', 'queued'].includes(await fx.state(inScope.recommend)));
  // a persisted verification due time (not "now") drives the wake; a lease drives it for a running step
  currentTenant = '33';
  const o = await fx.admitted('33', F.contract({ evidenceFreshnessMs: 60_000 }));
  await fx.withReplica((c) => c.query("UPDATE max_durable_execution_tasks SET created_at = now() - interval '2 hours' WHERE id=$1", [o.rootId]));
  const old = await insertProspect('33', { site: 'later-firm.test', createdAt: new Date(Date.now() - 30 * 60_000) });
  const w = await driverFor({ scout: { observe: async () => ({ resultRef: { prospectIds: [old], provenance: 'controlled' }, evidenceRefs: [] }) } });
  await w.tick();
  const due = (await fx.q("SELECT max((detail->>'nextCheckAt')::timestamptz) AS t FROM max_durable_execution_task_events WHERE task_id=$1 AND event='objective_verification_pending'", [o.observe]))[0].t;
  const wake = await w.nextWakeAt();
  assert.ok(due && Date.parse(wake) === new Date(due).getTime() && Date.parse(wake) > Date.now(), 'wake is the persisted nextCheckAt, not now');
});

test('E-10 single-flight survives a tick timeout: the lock is held until the tick settles; a second driver is skipped meanwhile', async () => {
  currentTenant = '34';
  const o = await fx.admitted('34', F.contract()); let release; const gate = new Promise((r) => { release = r; }); let entered;
  const inside = new Promise((r) => { entered = r; });
  const slow = await driverFor({ scout: { observe: async () => { entered(); await gate; return { resultRef: { prospectIds: [await insertProspect('34', { site: 'slow-firm.test' })], provenance: 'controlled' }, evidenceRefs: [] }; } } }, { options: { tickTimeoutMs: 400 } });
  const other = await driverFor({ scout: { observe: async () => { throw new Error('must not run'); } } });
  const first = slow.tick(); await inside; await new Promise((r) => setTimeout(r, 700)); // well past the tick timeout; the work is still running
  assert.deepEqual(await other.tick(), { skipped: 'worker_already_running' });
  release(); const done = await first;
  assert.equal(done.reported.length, 1, 'the timed-out tick finished its own work and did not throw');
  assert.notEqual(await fx.state(o.observe), 'failed');
  assert.notDeepEqual(await other.tick(), { skipped: 'worker_already_running' }, 'released only after the work settled');
});
