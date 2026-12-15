'use strict';
/**
 * MAX-P0-006 -- the Anchor Cleaning (Tenant 10) research objective on real PostgreSQL: progress is counted once from the durable research
 * ledger across cycles, UTC days and restarts; a daily ceiling is a wait, not a failure; nothing here touches outreach state, enrichment or
 * outbound. Fixture cycles establish ORCHESTRATION correctness only -- they say nothing about real-world discovery yield.
 */
const { test, before, after, beforeEach } = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const F = require('./helpers/maxObjectiveGraphFixtures');
const { createTrackedPostgresPool, closePostgresPool } = require('./helpers/closePostgresPool');
const registry = require('../services/maxReliability/outcomeVerifiers/registry');
const { createMaxObjectiveDriver } = require('../services/maxReliability/maxObjectiveDriver');
const { researchExecutors } = require('../services/maxReliability/researchObjectiveExecutors');
const { createResearchObjectiveRunner, nextUtcDay } = require('../services/maxReliability/researchObjectiveRunner');
const { runObjectiveRecovery } = require('../services/maxReliability/objectiveRecovery');
const { objectiveSpend } = require('../services/maxReliability/researchObjectiveBinding');
const { resolveDeployedRevision } = require('../services/maxReliability/platformRevision');
// The fixture patches the shared module's export; load a pristine copy so this test exercises the real production authority.
const authz = (() => { const p = require.resolve('../services/maxReliability/objectiveAdmissionAuthorization'); const kept = require.cache[p]; delete require.cache[p]; const m = require(p); require.cache[p] = kept; return m; })();
const { qualify } = require('../services/maxReliability/outcomeVerifiers/researchDiscovery');

const T = '10';
const SHA = 'a'.repeat(40); const SHA2 = 'b'.repeat(40);
let fx; let saved; const extraPools = [];
let skew = 0; const clock = () => { skew += 120_000; return Date.now() + skew; };
const mkPool = () => { const p = createTrackedPostgresPool({ connectionString: fx.instance.connectionString, max: 6 }); extraPools.push(p); return p; };

before(async () => {
  fx = await F.setup('p006-');
  await fx.pool.query(`
    CREATE TABLE prospects(id SERIAL PRIMARY KEY, client_id INTEGER, website TEXT, created_at TIMESTAMPTZ DEFAULT now(), do_not_contact BOOLEAN DEFAULT false, setter_visible BOOLEAN DEFAULT false);
    CREATE TABLE touchpoints(id SERIAL PRIMARY KEY, client_id INTEGER, action_type TEXT, outcome TEXT, external_ref TEXT, created_at TIMESTAMPTZ DEFAULT now());
    CREATE TABLE companies(id SERIAL PRIMARY KEY, client_id INTEGER, website TEXT, created_at TIMESTAMPTZ DEFAULT now());
    CREATE TABLE clients(id INTEGER PRIMARY KEY, service_area TEXT[]);
    CREATE TABLE users(id SERIAL PRIMARY KEY, client_id INTEGER, role TEXT, active BOOLEAN);
    CREATE TABLE scout_research_only_cycles(grant_id TEXT, cycle_number INT, tenant_id TEXT, cycle_id TEXT UNIQUE, state TEXT, finished_at TIMESTAMPTZ, lease_expires_at TIMESTAMPTZ, PRIMARY KEY(grant_id, cycle_number));
    CREATE TABLE scout_research_candidates(id BIGSERIAL PRIMARY KEY, tenant_id TEXT, grant_id TEXT, cycle_number INT, name_key TEXT, domain TEXT, vertical TEXT, location TEXT, discovered_at TIMESTAMPTZ DEFAULT clock_timestamp());
    CREATE TABLE scout_research_google_spend(id SERIAL PRIMARY KEY, tenant_id TEXT, grant_id TEXT, cycle_number INT, usage_day DATE, reserved_usd_micros INT, api_usage_id TEXT, state TEXT DEFAULT 'reserved');
    CREATE TABLE scout_research_only_grants(grant_id TEXT PRIMARY KEY, tenant_id TEXT, revoked_at TIMESTAMPTZ,
      manifest JSONB DEFAULT '{}'::jsonb, max_cycles INT DEFAULT 8, expires_at TIMESTAMPTZ DEFAULT now()+interval '1 day');
    CREATE TABLE scout_research_cycle_releases(grant_id TEXT, released_cycles INT);
    CREATE TABLE api_spend_policies(provider TEXT PRIMARY KEY, daily_usd_limit NUMERIC, monthly_usd_limit NUMERIC, paused BOOLEAN DEFAULT false);
    CREATE TABLE api_usage_events(id SERIAL PRIMARY KEY, provider TEXT, tenant_id INT, estimated_usd NUMERIC, reserved_usd NUMERIC, created_at TIMESTAMPTZ DEFAULT now());
    INSERT INTO clients VALUES (10, ARRAY['Manchester','Bedford','Goffstown','Hooksett','Londonderry','Auburn']);`);
  saved = { v: process.env.MAX_OBJECTIVE_VERIFIERS, d: process.env.MAX_OBJECTIVE_DRIVER, rv: fx.authority.resolveVerdictSource, rp: fx.authority.resolvePredicateRequirement };
  process.env.MAX_OBJECTIVE_VERIFIERS = 'true'; process.env.MAX_OBJECTIVE_DRIVER = 'true';
  fx.authority.resolveVerdictSource = (id) => registry.resolveVerdictSource(id);
  fx.authority.resolvePredicateRequirement = (p) => registry.resolvePredicateRequirement(p);
});
after(async () => {
  for (const [k, v] of [['MAX_OBJECTIVE_VERIFIERS', saved.v], ['MAX_OBJECTIVE_DRIVER', saved.d]]) { if (v === undefined) delete process.env[k]; else process.env[k] = v; }
  await Promise.all(extraPools.map((p) => closePostgresPool(p)));
  await fx.close();
});
beforeEach(() => { process.env.MAX_OBJECTIVE_DRIVER = 'true'; });

const { buildResearchObjectiveContract, matchesResearchAccountingShape } = require('../services/maxReliability/researchObjectiveContract');
const RC = buildResearchObjectiveContract();
const contract = () => F.contract({ allowedProviders: ['deterministic_fixture', 'google_places'], budget: { caps: { usd: 10, calls: 400 } }, successPredicates: ['research_candidates_verified_10', 'research_discovery_milestone_recorded_10'],
  verification: { initialPollMs: 5000, maxPollMs: 60_000, maxAttempts: 48, backoffMultiplier: 1, deadlineAt: new Date(Date.now() + 3_600_000 / 2).toISOString() } });
const rootState = async (o) => (await fx.q('SELECT state FROM max_durable_execution_tasks WHERE id=$1', [o.rootId]))[0].state;
const statusPlan = (rootTaskId, pool = fx.pool) => runObjectiveRecovery(pool, { tenantId: T, rootTaskId, mode: 'plan' });
const qualifiedCount = async () => Number((await fx.q(`SELECT count(*) AS n FROM scout_research_candidates WHERE tenant_id='10'`))[0].n);

let cycleSeq = 0;
/** A controlled research cycle: claims a cycle row for the supplied id and retains the given candidates (as the real cycle's sink would). */
const fakeCycle = (plan, calls = []) => async (cycleId) => {
  calls.push(cycleId); const spec = plan.shift() || { rows: [] };
  if (spec.halted) return { halted: spec.halted };
  cycleSeq += 1; const grant = 'g1';
  const n = Number((await fx.q(`SELECT count(*) AS n FROM scout_research_only_cycles WHERE grant_id=$1`, [grant]))[0].n) + 1;
  await fx.q(`INSERT INTO scout_research_only_cycles VALUES ($1,$2,'10',$3,'completed',clock_timestamp(),clock_timestamp())`, [grant, n, cycleId]);
  for (const r of spec.rows) await fx.q(`INSERT INTO scout_research_candidates(tenant_id,grant_id,cycle_number,name_key,domain,vertical,location) VALUES ('10',$1,$2,$3,$4,$5,$6)`,
    [grant, n, r.name || r.domain, r.domain, r.vertical === undefined ? 'school' : r.vertical, r.location === undefined ? 'Manchester, NH' : r.location]);
  return { researchOnly: { cycleNumber: n, retainedCandidates: spec.rows.length } };
};
const good = (prefix, count, extra = {}) => Array.from({ length: count }, (_, i) => ({ domain: `${prefix}${i}.test`, ...extra }));
const mkDriver = (runner, extra = {}) => createMaxObjectiveDriver({ pool: mkPool(), verificationReaderPool: mkPool(), executors: researchExecutors(),
  storeOptions: { verificationClock: clock }, advance: { run: runner.advance, nextAt: runner.nextAt },
  options: { leaseMs: 1000, tenantIds: [T], concurrency: 1, ...(extra.options || {}) }, ...(extra.deps || {}) });
/** One process lifetime: brand-new pools, runner and driver for a single tick, all closed afterwards (a restart between ticks). */
const lifetime = async (mkRunner) => { const before = extraPools.length; try { return await mkDriver(mkRunner()).tick(); } finally { await Promise.all(extraPools.splice(before).map((p) => closePostgresPool(p))); } };
const runUntilTerminal = async (mk, o, max = 25) => { for (let i = 0; i < max; i += 1) { await lifetime(mk); if (['completed', 'failed', 'cancelled', 'escalated'].includes(await rootState(o))) return; } };

test('P6-1 revision resolution requires one valid full SHA and refuses missing, short, mixed-case or conflicting identifiers', () => {
  assert.equal(resolveDeployedRevision({}).reason, 'revision_unavailable');
  assert.equal(resolveDeployedRevision({ RENDER_GIT_COMMIT: 'abc1234' }).reason, 'revision_invalid');
  assert.equal(resolveDeployedRevision({ RENDER_GIT_COMMIT: SHA.toUpperCase() }).reason, 'revision_invalid');
  assert.equal(resolveDeployedRevision({ RENDER_GIT_COMMIT: SHA, RAILWAY_GIT_COMMIT_SHA: SHA2 }).reason, 'revision_conflict');
  assert.deepEqual(resolveDeployedRevision({ RENDER_GIT_COMMIT: SHA }), { ok: true, revision: SHA, sources: ['RENDER_GIT_COMMIT'] });
  assert.equal(resolveDeployedRevision({ RENDER_GIT_COMMIT: SHA, RAILWAY_GIT_COMMIT_SHA: SHA }).ok, true);
  assert.equal(resolveDeployedRevision({ RENDER_GIT_COMMIT: SHA, RAILWAY_GIT_COMMIT_SHA: 'zzz' }).reason, 'revision_invalid', 'one bad identifier is never masked by a good one');
});

test('P6-2 control authority fails closed: only an allowlisted, ACTIVE Tenant 10 admin or manager', async () => {
  const ins = async (client, role, active) => Number((await fx.q('INSERT INTO users(client_id,role,active) VALUES ($1,$2,$3) RETURNING id', [client, role, active]))[0].id);
  const admin = await ins(10, 'admin', true); const mgr = await ins(10, 'manager', true); const viewer = await ins(10, 'viewer', true);
  const inactive = await ins(10, 'admin', false); const other = await ins(11, 'admin', true);
  const keep = process.env[authz.ALLOWLIST_ENV];
  try {
    const ok = async (id, tenant = '10') => (await authz.authorizeObjectiveAdmission(fx.pool, { id: String(id) }, tenant)).authorized === true;
    delete process.env[authz.ALLOWLIST_ENV]; assert.equal(await ok(admin), false, 'unset allowlist denies everyone');
    process.env[authz.ALLOWLIST_ENV] = `${admin},abc`; assert.equal(await ok(admin), false, 'one malformed token invalidates the list');
    process.env[authz.ALLOWLIST_ENV] = ''; assert.equal(await ok(admin), false);
    process.env[authz.ALLOWLIST_ENV] = [admin, mgr, viewer, inactive, other].join(',');
    assert.equal(await ok(admin), true); assert.equal(await ok(mgr), true);
    assert.equal(await ok(viewer), false, 'role'); assert.equal(await ok(inactive), false, 'inactive'); assert.equal(await ok(other), false, 'other tenant account');
    assert.equal(await ok(admin, '11'), false, 'only Tenant 10');
    process.env[authz.ALLOWLIST_ENV] = String(mgr); assert.equal(await ok(admin), false, 'not on the allowlist');
  } finally { if (keep === undefined) delete process.env[authz.ALLOWLIST_ENV]; else process.env[authz.ALLOWLIST_ENV] = keep; }
});

test('P6-3 qualification: unique, net-new, in-area, target-vertical only; each business counts once', () => {
  const area = ['Manchester', 'Bedford'];
  const started = new Date(Date.now() - 1000).toISOString(); const at = new Date().toISOString();
  const row = (o) => ({ id: o.domain, domain: o.domain, name_key: o.name_key || o.domain, vertical: 'school', location: 'Manchester, NH', discovered_at: at, previously_known: false, ...o });
  const rows = [row({ domain: 'a.test' }), row({ domain: 'a.test', name_key: 'a2' }), row({ domain: 'b.test', name_key: 'a.test' }), row({ domain: 'c.test', location: 'Nashua, NH' }),
    row({ domain: 'd.test', previously_known: true }), row({ domain: 'e.test', previously_known: null }), row({ domain: 'f.test', vertical: 'unknown_kind' }),
    row({ domain: 'g.test', discovered_at: new Date(Date.now() - 86_400_000).toISOString() }), row({ domain: 'h.test' })];
  const q = qualify(rows, { serviceArea: area, startedAt: started, verticals: new Set(['school']) });
  assert.deepEqual(q.map((r) => r.domain), ['a.test', 'h.test']);
});

test('P6-4 progress is counted once across cycles, UTC days and restarts; the objective completes only at the verified target', async () => {
  const o = await fx.admitted(T, contract());
  const calls = []; const plan = [
    { rows: [...good('first', 4), { domain: 'first0.test', name: 'dup-domain' }] },                            // 4 unique + a duplicate domain
    { rows: [...good('second', 3), ...good('known', 2, { known: true }), { domain: 'nashua.test', location: 'Nashua, NH' }] },
    { rows: [...good('third', 2), { domain: 'first1.test', name: 'again' }] },                                   // 9 unique so far: still waiting
    { rows: [...good('fourth', 3)] }];
  await fx.q(`INSERT INTO companies(client_id, website, created_at) VALUES (10,'https://www.known0.test', now() - interval '30 days'), (10,'known1.test', now() - interval '30 days')`);
  let t = Date.now(); const mkRunner = () => createResearchObjectiveRunner({ pool: mkPool(), runCycle: fakeCycle(plan, calls), gapMs: 1, now: () => (t += 60_000) });
  const mk = mkRunner;                                                                                           // a brand-new driver, runner and pools every tick: restarts
  await lifetime(mk);
  assert.equal(await rootState(o) === 'completed', false);
  await runUntilTerminal(mk, o, 30);
  assert.equal(await rootState(o), 'completed');
  assert.deepEqual(calls.slice(0, 4), [1, 2, 3, 4].map((n) => `obj:${o.rootId}:${n}`), 'sequential, deterministic cycle ids; no cycle replays');
  assert.equal(calls.length, 4, 'no cycle after the target was verified');
  const verdict = (await fx.q("SELECT detail FROM max_durable_execution_task_events WHERE task_id=$1 AND event='objective_verdict_applied'", [o.observe]))[0].detail;
  assert.ok(verdict.evidenceRefs.length >= 8 && verdict.evidenceRefs.every((r) => r.startsWith('research_candidate:')));
  // Zero outreach/CRM side effects and no dispatch of any kind.
  for (const [table, expected] of [['prospects', 0], ['touchpoints', 0], ['max_external_action_claims', 0]]) assert.equal(Number((await fx.q(`SELECT count(*) AS n FROM ${table}`))[0].n), expected, table);
  assert.equal(await qualifiedCount(), 17, 'every retained row is preserved; only qualification differs');

  const completed = await statusPlan(o.rootId);
  assert.equal(completed.status.achieved, true);
  assert.equal(completed.status.budget.usd.available, true);
  assert.equal(completed.status.budget.usd.used, '0', 'fixture discovery has no Google debits');
  // A broken accounting read must not take a completed root or its verifier evidence offline.
  await fx.q('ALTER TABLE scout_research_google_spend RENAME TO unavailable_spend');
  try {
    const { status, applied } = await statusPlan(o.rootId);
    assert.equal(applied, false);
    assert.equal(status.achieved, true);
    assert.deepEqual(status.stepStates, completed.status.stepStates);
    assert.deepEqual(status.predicates.verified, RC.successPredicates);
    assert.equal(status.predicates.evidence, 'verdict');
    for (const dimension of ['usd', 'calls']) {
      const entry = status.budget[dimension];
      assert.equal(entry.available, false);
      assert.equal(entry.reason, 'research_ledger_unavailable');
      assert.equal(entry.used, null);
      assert.equal(entry.remaining, null);
    }
  } finally {
    await fx.q('ALTER TABLE unavailable_spend RENAME TO scout_research_google_spend');
  }
});

test('P6-5 a spent daily ceiling is a DERIVED wait to the next UTC day (no cycle, survives restart); exhausted cycles end the objective as an escalation that keeps progress', async () => {
  const o = await fx.admitted(T, contract());
  let t = Date.now(); const calls = [];
  const plan = [{ rows: good('wait', 2) }, { halted: 'research_only_cycles_exhausted' }];
  await fx.q(`INSERT INTO api_spend_policies VALUES ('google_places', 2, 20, false)`);
  await fx.q(`INSERT INTO scout_research_google_spend(tenant_id,grant_id,cycle_number,usage_day,reserved_usd_micros) VALUES ('10','gx',1,(clock_timestamp() AT TIME ZONE 'UTC')::date,1990000)`);
  const esc = []; const fresh = () => createResearchObjectiveRunner({ pool: mkPool(), runCycle: fakeCycle(plan, calls), gapMs: 1, now: () => t });
  const r1 = await fresh().advance({ contract: RC, tenantId: T, rootTaskId: o.rootId, escalate: async (...a) => esc.push(a) });
  assert.equal(r1.reason, 'daily_budget_wait'); assert.equal(r1.nextAt, new Date(nextUtcDay(t)).toISOString()); assert.equal(esc.length, 0, 'not terminal'); assert.equal(calls.length, 0, 'no cycle claimed while the day is spent');
  const restarted = fresh();                                                                                       // a restart: nothing in memory
  assert.equal((await restarted.advance({ contract: RC, tenantId: T, rootTaskId: o.rootId })).reason, 'daily_budget_wait'); assert.equal(calls.length, 0, 'no polling inside the wait window');
  assert.ok(await restarted.nextAt([o.rootId]) >= nextUtcDay(t), 'the driver is offered the next UTC day, not now');
  await fx.q(`DELETE FROM scout_research_google_spend WHERE grant_id='gx'`); await fx.q(`DELETE FROM api_spend_policies`);   // the next day: ledger clear
  assert.equal((await fresh().advance({ contract: RC, tenantId: T, rootTaskId: o.rootId })).ran, true); t += 60_000;
  const r3 = await fresh().advance({ contract: RC, tenantId: T, rootTaskId: o.rootId, escalate: async (...a) => esc.push(a) });
  assert.equal(r3.terminal, true); assert.equal(esc[0][0], 'research_cycles_exhausted');
  assert.equal(await qualifiedCount() >= 2, true, 'retained progress is never discarded');
});

test('P6-6 the runner serves Tenant 10 only, one cycle at a time, never while halted, and records (not writes) holds', async () => {
  const calls = []; let t = Date.now();
  const r = createResearchObjectiveRunner({ pool: mkPool(), runCycle: fakeCycle([{ rows: [] }], calls), gapMs: 60_000, now: () => t });
  const U1 = '11111111-1111-4111-8111-111111111111'; const U2 = '22222222-2222-4222-8222-222222222222';
  assert.equal((await r.advance({ tenantId: '11', rootTaskId: U1 })).reason, 'tenant_not_permitted');
  assert.equal((await r.advance({ tenantId: T, rootTaskId: U1, halted: true })).reason, 'objective_halted');
  assert.equal((await r.advance({ tenantId: T, rootTaskId: "x'; DROP" })).reason, 'root_invalid');
  assert.equal((await r.advance({ tenantId: T, rootTaskId: 'serial-1' })).reason, 'root_invalid', 'a cycle id is only a label: the root must be a canonical id');
  assert.equal(calls.length, 0);
  assert.equal((await r.advance({ contract: RC, tenantId: T, rootTaskId: U1 })).ran, true);
  assert.equal((await r.advance({ contract: RC, tenantId: T, rootTaskId: U1 })).reason, 'between_cycles', 'concurrency one: no second cycle inside the gap');
  const blocked = []; const r2 = createResearchObjectiveRunner({ pool: mkPool(), runCycle: async () => ({ halted: 'research_only_revision_mismatch' }), alert: (a) => blocked.push(a), now: () => t });
  assert.equal((await r2.advance({ contract: RC, tenantId: T, rootTaskId: U2 })).reason, 'blocked'); await r2.advance({ contract: RC, tenantId: T, rootTaskId: U2 }); assert.equal(blocked.length, 1, 'alert is rate limited');
});

test('P6-7 no enrichment, verification-provider, outbound or hold-writing code is reachable from the new modules', () => {
  const root = path.join(__dirname, '..', 'services', 'maxReliability');
  const files = ['researchObjectiveRunner.js', 'researchObjectiveExecutors.js', 'outcomeVerifiers/researchDiscovery.js'].map((f) => fs.readFileSync(path.join(root, f), 'utf8'));
  for (const src of files) for (const bad of [/prospeo/i, /hunter/i, /serpapi/i, /brevo/i, /emmett/i, /nodemailer/i, /sendMail/, /recordReplenishmentHold/, /do_not_contact\s*=/, /setter_visible\s*=/, /INSERT INTO|UPDATE |DELETE FROM/i])
    assert.equal(bad.test(src.replace(/\/\*[\s\S]*?\*\//g, '').replace(/^\s*\/\/.*$/gm, '')), false, `${bad} in new module`);
});

test('P6-8 the LOWEST authorized Google limit applies: policy daily cap, remaining monthly cap and pause all beat the grant ceiling', async () => {
  const grants = require('../services/scoutResearchOnlyGrant');
  const grantMicros = 5_000_000;
  assert.deepEqual(await grants.policyLimits(fx.pool), { dailyMicros: null, monthlyRemainingMicros: null });
  assert.equal(grants.effectiveDailyCap(grantMicros, await grants.policyLimits(fx.pool)), grantMicros, 'no policy row: the grant ceiling');
  await fx.q(`INSERT INTO api_spend_policies VALUES ('google_places', 2, 20, false)`);
  assert.equal(grants.effectiveDailyCap(grantMicros, await grants.policyLimits(fx.pool)), 2_000_000, 'the $2/day policy is lower than the $5 grant');
  assert.equal(grants.effectiveDailyCap(1_000_000, await grants.policyLimits(fx.pool)), 1_000_000, 'a lower grant still wins');
  await fx.q(`INSERT INTO api_usage_events(provider, tenant_id, estimated_usd) VALUES ('google_places', 10, 19.99)`);
  assert.ok((await grants.policyLimits(fx.pool)).monthlyRemainingMicros < 20_000, 'remaining monthly allowance is what is left, not the monthly limit');
  await fx.q(`UPDATE api_spend_policies SET paused=true`);
  assert.equal(grants.effectiveDailyCap(grantMicros, await grants.policyLimits(fx.pool)), 0, 'a paused provider funds nothing');
  await fx.q('DELETE FROM api_spend_policies'); await fx.q('DELETE FROM api_usage_events');
});

test('P6-9 real Google activity needs explicit contract authority and is accounted cumulatively; denial runs nothing', async () => {
  const gov = require('../services/maxReliability/objectiveGovernance');
  assert.equal(gov.evaluateResearchProvider({ contract: RC, nextUsd: 0.04 }).allowed, true);
  const noProvider = { ...RC, allowedProviders: ['deterministic_fixture'] };
  assert.equal(gov.evaluateResearchProvider({ contract: noProvider }).reason, 'provider_not_allowed', 'the fixture label is never a substitute for provider authority');
  assert.equal(gov.evaluateResearchProvider({ contract: RC, halted: true }).reason, 'objective_halted');
  assert.equal(gov.evaluateResearchProvider({ contract: { ...RC, deadlineAt: new Date(Date.now() - 1000).toISOString() } }).reason, 'objective_deadline_passed');
  assert.equal(gov.evaluateResearchProvider({ contract: RC, spentUsd: 9.99, nextUsd: 0.04 }).terminal, true, 'cumulative usd cap');
  assert.equal(gov.evaluateResearchProvider({ contract: RC, calls: 400 }).reason, 'research_budget_exhausted', 'cumulative call cap');
  assert.equal(gov.evaluateResearchProvider({ contract: undefined }).allowed, false);
  // The plan's own steps stay on the fixture and can never be dispatched to the live provider.
  const task = { specialist: 'scout', immutableInput: { provider: 'deterministic_fixture' } };
  assert.equal(gov.evaluateDispatch({ contract: RC, task, executor: { provider: 'google_places' } }).reason, 'provider_mismatch');
  // Enforced at execution: no authority, no cycle.
  const o = await fx.admitted(T, contract()); const calls = []; const esc = [];
  const run = () => createResearchObjectiveRunner({ pool: mkPool(), runCycle: fakeCycle([{ rows: good('auth', 1) }], calls), gapMs: 1, now: () => Date.now() });
  assert.equal((await run().advance({ contract: noProvider, tenantId: T, rootTaskId: o.rootId })).reason, 'provider_not_allowed');
  assert.equal((await run().advance({ tenantId: T, rootTaskId: o.rootId })).reason, 'governance_context_missing');
  assert.equal(calls.length, 0);
  // Accounting is read from the durable per-cycle debit ledger and exhaustion is terminal.
  await fx.q(`INSERT INTO scout_research_only_cycles VALUES ('gA',1,'10',$1,'completed',now() - interval '1 day',now())`, [`obj:${o.rootId}:1`]);
  await fx.q(`INSERT INTO scout_research_google_spend(tenant_id,grant_id,cycle_number,usage_day,reserved_usd_micros) VALUES ('10','gA',1,current_date,4000000),('10','gA',1,current_date,4000000),('10','gA',1,current_date,1990000)`);
  const out = await run().advance({ contract: RC, tenantId: T, rootTaskId: o.rootId, escalate: async (...a) => esc.push(a) });
  assert.equal(out.reason, 'research_budget_exhausted'); assert.equal(out.terminal, true); assert.equal(out.accounting.calls, 3);
  assert.ok(Math.abs(out.accounting.spentUsd - 9.99) < 1e-6); assert.equal(esc[0][0], 'research_objective_budget_exhausted'); assert.equal(calls.length, 0);
  await fx.q(`DELETE FROM scout_research_google_spend WHERE grant_id='gA'`); await fx.q(`DELETE FROM scout_research_only_cycles WHERE grant_id='gA'`);
});

test('P6-10 release and gap waits are derived from the ledger (no memory, no tight poll) and a halt is honoured when admission is off', async () => {
  const o = await fx.admitted(T, contract()); const calls = [];
  await fx.q(`INSERT INTO scout_research_only_grants(grant_id,tenant_id) VALUES ('gR','10')`); await fx.q(`INSERT INTO scout_research_cycle_releases VALUES ('gR',1)`);
  await fx.q(`INSERT INTO scout_research_only_cycles VALUES ('gR',1,'10','other-cycle','completed',now() - interval '2 days',now())`);
  const fresh = (extra = {}) => createResearchObjectiveRunner({ pool: mkPool(), runCycle: fakeCycle([{ rows: [] }], calls), gapMs: 1, now: () => Date.now(), ...extra });
  const alerts = [];
  const gated = await fresh({ alert: (a) => alerts.push(a) }).advance({ contract: RC, tenantId: T, rootTaskId: o.rootId });
  assert.equal(gated.reason, 'awaiting_cycle_release'); assert.equal(calls.length, 0, 'the cycle is never claimed beyond the released allowance'); assert.equal(alerts.length, 1);
  assert.equal(await fresh().nextAt([o.rootId]), null, 'a release-gated objective offers no wake of its own: the durable verification poll retries it');
  await fx.q(`INSERT INTO scout_research_cycle_releases VALUES ('gR',2)`);                                  // the operator's existing release
  assert.equal((await fresh().advance({ contract: RC, tenantId: T, rootTaskId: o.rootId })).ran, true, 'a release wakes it with no code change');
  const next = await fresh({ gapMs: 6 * 3_600_000 }).nextAt([o.rootId]);
  assert.ok(next > Date.now(), 'the next cycle is the durable gap after the last finished cycle');
  await fx.q(`INSERT INTO max_durable_execution_task_events(task_id,tenant_id,fence_epoch,event,detail)
    SELECT id,'10',fence_epoch,'objective_execute_now_requested',$2::jsonb FROM max_durable_execution_tasks WHERE id=$1`,
  [o.rootId, JSON.stringify({ cycleId: `obj:${o.rootId}:2`, grantId: 'gR', controlKey: 'cycle-2' })]);
  const immediate = fresh({ gapMs: 6 * 3_600_000 });
  assert.equal((await immediate.advance({ contract: RC, tenantId: T, rootTaskId: o.rootId })).reason, 'between_cycles');
  assert.equal((await immediate.advance({ contract: RC, tenantId: T, rootTaskId: o.rootId,
    executeNow: { cycleId: `obj:${o.rootId}:9`, grantId: 'gR', controlKey: 'cycle-2' } })).reason, 'execute_now_cycle_changed');
  assert.equal((await immediate.advance({ contract: RC, tenantId: T, rootTaskId: o.rootId,
    executeNow: { cycleId: `obj:${o.rootId}:2`, grantId: 'unrelated', controlKey: 'cycle-2' } })).reason, 'execute_now_not_authorized');
  assert.equal((await immediate.advance({ contract: RC, tenantId: T, rootTaskId: o.rootId,
    executeNow: { cycleId: `obj:${o.rootId}:2`, grantId: 'gR', controlKey: 'cycle-2' } })).ran, true, 'only the bound released cycle bypasses the six-hour gap');
  assert.equal((await immediate.advance({ contract: RC, tenantId: T, rootTaskId: o.rootId,
    executeNow: { cycleId: `obj:${o.rootId}:2`, grantId: 'gR', controlKey: 'cycle-2' } })).reason, 'execute_now_cycle_changed', 'replay cannot advance another cycle');
  // Halt for owned work is not gated by admission or the objective flags.
  const before = calls.length; const priorAdmission = process.env.MAX_AUTONOMOUS_OBJECTIVES; process.env.MAX_AUTONOMOUS_OBJECTIVES = 'false'; process.env.MAX_OBJECTIVE_DRIVER = 'false';
  try { assert.equal((await fresh().advance({ contract: RC, tenantId: T, rootTaskId: o.rootId, halted: true })).reason, 'objective_halted'); }
  finally { if (priorAdmission === undefined) delete process.env.MAX_AUTONOMOUS_OBJECTIVES; else process.env.MAX_AUTONOMOUS_OBJECTIVES = priorAdmission; process.env.MAX_OBJECTIVE_DRIVER = 'true'; }
  assert.equal(calls.length, before);
  await fx.q(`DELETE FROM scout_research_only_cycles WHERE grant_id='gR'`); await fx.q(`DELETE FROM scout_research_only_grants WHERE grant_id='gR'`); await fx.q(`DELETE FROM scout_research_cycle_releases`);
});

test('standing root authority schedules successive cycles without a release or fixed gap', async () => {
  const researchMissionId = 'mission-synthetic', researchMissionHash = 'h'.repeat(64);
  const expected = require('../services/maxReliability/researchObjectiveContext').deterministicObjectiveId({
    grantId: 'standing', researchMissionId, researchMissionHash });
  const o = await fx.admitted(T, contract(), expected); const calls = [];
  await fx.q(`INSERT INTO scout_research_only_grants(grant_id,tenant_id,manifest,max_cycles)
    VALUES ('standing','10',$1::jsonb,3)`, [JSON.stringify({ authorizationPolicyVersion: 'scout-research-authorization-v2',
      researchMissionId, researchMissionHash, objectiveBinding: 'grant_mission_deterministic_v1' })]);
  const runCycle = async id => {
    calls.push(id);
    const n = calls.length;
    await fx.q(`INSERT INTO scout_research_only_cycles VALUES ('standing',$1,'10',$2,'completed',clock_timestamp(),clock_timestamp())`, [n, id]);
    return { researchOnly: { cycleNumber: n, retainedCandidates: 0 } };
  };
  const runner = createResearchObjectiveRunner({ pool: mkPool(), runCycle });
  assert.ok((await runner.nextAt([o.rootId])) <= Date.now() + 1000);
  assert.equal((await runner.advance({ contract: RC, tenantId: T, rootTaskId: o.rootId })).ran, true);
  assert.equal((await runner.advance({ contract: RC, tenantId: T, rootTaskId: o.rootId })).ran, true);
  assert.deepEqual(calls, [`obj:${o.rootId}:1`, `obj:${o.rootId}:2`]);
  for (let i = 0; i < 10; i += 1) await fx.q(`INSERT INTO scout_research_candidates(tenant_id,grant_id,cycle_number,name_key,domain,vertical,location)
    VALUES ('10','standing',2,$1,$2,'school','Manchester, NH')`, [`standing-${i}`, `standing-${i}.test`]);
  assert.equal(await runner.nextAt([o.rootId]), null, 'target attainment cannot create a hot scheduling loop');
  assert.equal((await runner.advance({ contract: RC, tenantId: T, rootTaskId: o.rootId })).reason, 'target_met');
  await fx.q(`UPDATE scout_research_only_grants SET revoked_at=clock_timestamp() WHERE grant_id='standing'`);
  assert.equal(await runner.nextAt([o.rootId]), null, 'revocation removes the standing wake');
  await fx.q(`DELETE FROM scout_research_candidates WHERE grant_id='standing'`);
  await fx.q(`DELETE FROM scout_research_only_cycles WHERE grant_id='standing'`);
  await fx.q(`DELETE FROM scout_research_only_grants WHERE grant_id='standing'`);
});

test('P6-11 the persistent worker is default-off, Tenant 10 only, concurrency one, and started from server.js alone', () => {
  const w = require('../services/maxReliability/researchObjectiveWorker');
  assert.deepEqual(w.startResearchObjectiveWorker({ pool: {}, env: {} }), { started: false, reason: 'worker_disabled' });
  const src = fs.readFileSync(path.join(__dirname, '..', 'services/maxReliability/researchObjectiveWorker.js'), 'utf8');
  assert.match(src, /tenantIds: \['10'\], concurrency: 1, perTenantMax: 1/); assert.match(src, /MAX_RESEARCH_OBJECTIVE_WORKER_ENABLED/);
  const server = fs.readFileSync(path.join(__dirname, '..', 'server.js'), 'utf8');
  const at = server.indexOf('startResearchObjectiveWorker'); assert.ok(at > server.indexOf('app.listen('), 'started inside the listen block, outside the PF_DISABLE_BACKGROUND_WORKERS branch');
});

test('P6-12 (review B1) an authorized emergency halt is durable with the objective flags OFF, survives re-enabling, and the objective cannot advance; resume/escalate stay gated', async () => {
  const policy = require('../services/maxReliability/objectiveAdmissionAuthorization');
  const ins = async (client, role) => Number((await fx.q('INSERT INTO users(client_id,role,active) VALUES ($1,$2,true) RETURNING id', [client, role]))[0].id);
  const operator = await ins(10, 'admin'); const stranger = await ins(10, 'admin'); const otherTenant = await ins(11, 'admin');
  const o = await fx.admitted(T, contract()); const calls = [];
  const ctl = (action, actorId, key, tenant = T) => fx.tasks.controlObjective({ tenantId: tenant, rootTaskId: o.rootId, action, controlKey: key, reason: 'test', actor: { id: String(actorId), authorizedTenantId: tenant } });
  const events = async (name) => Number((await fx.q('SELECT count(*) AS n FROM max_durable_execution_task_events WHERE task_id=$1 AND event=$2', [o.rootId, name]))[0].n);
  const keep = { a: process.env.MAX_AUTONOMOUS_OBJECTIVES, d: process.env.MAX_DURABLE_TASKS, list: process.env[authz.ALLOWLIST_ENV], fixture: policy.authorizeObjectiveAdmission };
  const childStates = async () => (await fx.q('SELECT id, state FROM max_durable_execution_tasks WHERE parent_task_id=$1 ORDER BY id', [o.rootId]));
  const childrenBefore = await childStates();
  try {
    policy.authorizeObjectiveAdmission = authz.authorizeObjectiveAdmission;         // the REAL production authority: tenant 10, active admin/manager, allowlisted
    process.env.MAX_AUTONOMOUS_OBJECTIVES = 'false'; process.env.MAX_DURABLE_TASKS = 'false';
    process.env[authz.ALLOWLIST_ENV] = String(operator);
    await assert.rejects(ctl('halt', stranger, 'k-stranger'), F.code('objective_admission_unauthorized'));     // not allowlisted
    await assert.rejects(ctl('halt', otherTenant, 'k-other', '11'), F.code('objective_admission_unauthorized')); // another tenant's account
    await assert.rejects(ctl('halt', operator, 'k-wrong-tenant', '11'));                                          // tenant isolation: not a Tenant 10 objective
    assert.equal(await events('objective_halted'), 0, 'no refused halt leaves a trace');
    await assert.rejects(ctl('resume', operator, 'k-resume-off'), F.code('objective_progression_disabled'));
    await assert.rejects(ctl('escalate', operator, 'k-esc-off'), F.code('objective_progression_disabled'));
    const halted = await ctl('halt', operator, 'k-halt'); assert.equal(halted.applied, true);
    assert.equal((await ctl('halt', operator, 'k-halt')).replay, true, 'idempotent by control key');
    assert.equal(await events('objective_halted'), 1);
    await assert.rejects(ctl('resume', operator, 'k-resume-still-off'), F.code('objective_progression_disabled'), 'a halt can never be lifted while the flags are off');
  } finally {
    policy.authorizeObjectiveAdmission = keep.fixture;
    for (const [k, v] of [['MAX_AUTONOMOUS_OBJECTIVES', keep.a], ['MAX_DURABLE_TASKS', keep.d], [authz.ALLOWLIST_ENV, keep.list]]) { if (v === undefined) delete process.env[k]; else process.env[k] = v; }
  }
  // Flags are back ON. The durable halt still holds: nothing is claimed, dispatched or researched.
  assert.equal((await fx.tasks.getObjectiveControl({ tenantId: T, rootTaskId: o.rootId })).halted, true);
  const runner = createResearchObjectiveRunner({ pool: mkPool(), runCycle: fakeCycle([{ rows: good('halt', 3) }, { rows: good('halt-b', 3) }], calls), gapMs: 1, now: () => Date.now() });
  const mine = () => calls.filter((id) => id.startsWith(`obj:${o.rootId}:`));          // other objectives in this database keep running normally
  const tick = await mkDriver(runner).tick();
  assert.ok(tick.waiting.some((w) => w.rootTaskId === o.rootId && w.reason === 'objective_halted'), 'the driver reports the halted objective as waiting');
  assert.equal(mine().length, 0); assert.deepEqual(await childStates(), childrenBefore, 'no step claimed or advanced');
  assert.equal((await runner.advance({ contract: RC, tenantId: T, rootTaskId: o.rootId })).reason, 'objective_halted',
    'the runner re-reads the DURABLE halt itself: a stale caller snapshot (halted:false) cannot start a cycle');
  assert.equal(mine().length, 0);
  // Resume is the only way back, and it needs the flags and the authority.
  assert.equal((await fx.tasks.controlObjective({ tenantId: T, rootTaskId: o.rootId, action: 'resume', controlKey: 'k-resume', actor: { id: 'operator-10', authorizedTenantId: T } })).applied, true);
  assert.equal((await runner.advance({ contract: RC, tenantId: T, rootTaskId: o.rootId })).ran, true);
  assert.equal(mine().length, 1);
});

test('Max records a blocked Scout task reference on the owning objective once across ticks', async () => {
  const objective = await fx.admitted(T, contract());
  const cycleId = `obj:${objective.rootId}:1`;
  const taskId = '4351257c-662d-4404-882c-37617a82c339';
  const reason = 'research_only_intelligence_providers_not_granted';
  const mk = () => ({
    advance: async ({ rootTaskId }) => rootTaskId === objective.rootId ? {
      ran: false, reason: 'blocked',
      disposition: { taskId, cycleId, objective: { rootTaskId }, replenishment: { status: 'blocked', stoppedBy: reason } },
    } : { ran: false },
    nextAt: async () => null,
  });
  await lifetime(mk);
  await lifetime(mk);
  const rows = await fx.q(`SELECT detail FROM max_durable_execution_task_events
    WHERE tenant_id=$1 AND task_id=$2 AND event='objective_driver_decision'
      AND detail->>'decision'='research_blocked'`, [T, objective.rootId]);
  assert.equal(rows.length, 1);
  assert.deepEqual(rows[0].detail, {
    decision: 'research_blocked', researchTaskId: taskId, cycleId, reason, dedupeKey: `research-blocked:${cycleId}`,
  });
});

test('research status uses the 57 Google debits exactly once, even with linked usage, generic reservations and flags off', async (t) => {
  const o = await fx.admitted(T, RC);
  const other = await fx.admitted(T, RC);
  const owner = await fx.claimRun(T, o.observe);
  for (const dimension of ['usd', 'calls']) {
    const reservation = await fx.tasks.reserveObjectiveBudget({ ...owner, dimension, amount: 1 });
    assert.equal(reservation.reserved, true);
  }
  await fx.q(`INSERT INTO scout_research_only_cycles (grant_id,cycle_number,tenant_id,cycle_id,state)
    VALUES ('status',1,'10',$1,'completed'), ('status',2,'10',$2,'claimed'),
           ('other',1,'10',$3,'completed'), ('foreign',1,'11',$4,'completed')`,
  [`obj:${o.rootId}:1`, `obj:${o.rootId}:2`, `obj:${other.rootId}:1`, `obj:${o.rootId}:3`]);
  // 54 x $0.025 + 3 x $0.05. Only the first 54 have linked shared-meter records.
  await fx.q(`WITH usage AS (
    INSERT INTO api_usage_events (tenant_id,provider,reserved_usd)
      SELECT 10,'google_places',0.025 FROM generate_series(1,54) RETURNING id
    ) INSERT INTO scout_research_google_spend (tenant_id,grant_id,cycle_number,reserved_usd_micros,state,api_usage_id)
      SELECT '10','status',1,25000,'ok',id::text FROM usage`);
  await fx.q(`INSERT INTO scout_research_google_spend (tenant_id,grant_id,cycle_number,reserved_usd_micros,state)
    VALUES ('10','status',2,50000,'reserved'), ('10','status',2,50000,'uncertain'), ('10','status',1,50000,'error'),
           ('10','other',1,100000,'ok'), ('11','status',1,100000,'ok'), ('10','foreign',1,100000,'ok')`);
  for (const flag of ['MAX_OBJECTIVE_DRIVER', 'MAX_DURABLE_TASKS', 'MAX_AUTONOMOUS_OBJECTIVES', 'MAX_OBJECTIVE_VERIFIERS']) {
    const savedFlag = process.env[flag];
    process.env[flag] = 'false';
    t.after(() => {
      if (savedFlag === undefined) delete process.env[flag];
      else process.env[flag] = savedFlag;
    });
  }
  const totals = await objectiveSpend(fx.pool, o.rootId);
  assert.deepEqual(totals, { micros: 1500000, calls: 57, spentUsd: 1.5 });
  const result = await statusPlan(o.rootId);
  assert.equal(result.consistent, true);
  assert.equal(result.applied, false);
  assert.deepEqual(result.status.budget, {
    usd: { source: 'scout_research_google_spend', available: true, cap: '10', used: '1.5', remaining: '8.5', overrun: false },
    calls: { source: 'scout_research_google_spend', available: true, cap: '400', used: '57', remaining: '343', overrun: false },
  });
  await assert.rejects(runObjectiveRecovery(fx.pool, { tenantId: '11', rootTaskId: o.rootId }),
    F.code('recovery_objective_not_found'));
});

test('mixed-provider research status never substitutes Google debits for generic usage', async () => {
  const o = await fx.admitted(T, RC);
  const owner = await fx.claimRun(T, o.observe);
  const usd = await fx.tasks.reserveObjectiveBudget({ ...owner, dimension: 'usd', amount: 1 });
  await fx.tasks.settleObjectiveBudget({ ...owner, reservationId: usd.reservationId });
  await fx.tasks.reserveObjectiveBudget({ ...owner, dimension: 'calls', amount: 2 });
  const generic = await fx.tasks.getObjectiveBudget({ tenantId: T, rootTaskId: o.rootId });
  assert.equal(generic.usd.settledMicro, '1000000');
  assert.equal(generic.calls.reservedMicro, '2000000');
  await fx.q(`INSERT INTO scout_research_only_cycles (grant_id,cycle_number,tenant_id,cycle_id)
    VALUES ('mixed',1,'10',$1)`, [`obj:${o.rootId}:1`]);
  await fx.q(`INSERT INTO scout_research_google_spend (tenant_id,grant_id,cycle_number,reserved_usd_micros)
    VALUES ('10','mixed',1,25000)`);

  // Simulate a persisted contract from a wider provider registry only in disposable PostgreSQL.
  const mixed = { ...RC, allowedProviders: [...RC.allowedProviders, 'other_fixture'] };
  // Today's admission validator already rejects a third provider. Check accounting independently.
  assert.equal(matchesResearchAccountingShape(RC), true);
  assert.equal(matchesResearchAccountingShape(mixed), false);
  await fx.withReplica(client => client.query(`UPDATE max_durable_execution_tasks
    SET immutable_input=jsonb_set(immutable_input,'{contract}',$1::jsonb) WHERE tenant_id=$2 AND id=$3`,
    [JSON.stringify(mixed), T, o.rootId]));
  const { status, applied } = await statusPlan(o.rootId);
  assert.equal(applied, false);
  assert.equal(status.steps.total, 3);
  for (const dimension of ['usd', 'calls']) {
    assert.deepEqual(status.budget[dimension], {
      cap: String(RC.budget.caps[dimension]), available: false, reason: 'research_binding_invalid',
      used: null, remaining: null, overrun: null,
    });
  }
});

test('research accounting requires the exact predicates, Scout alone and both approved providers', async () => {
  for (const change of [
    { allowedSpecialists: ['scout', 'sketch'] },
    { successPredicates: [...RC.successPredicates, 'lead_list_ready'] },
    { allowedProviders: ['google_places'] },
    { providerPolicy: { 'scout:acquisition_intelligence': 'deterministic_fixture' } },
  ]) {
    const o = await fx.newObjective(T, F.contract({ ...RC, ...change }));
    const { status } = await statusPlan(o.root.id);
    assert.equal(status.budget.usd.reason, 'research_binding_invalid', JSON.stringify(change));
    assert.equal(status.budget.calls.remaining, null);
  }
});

test('a Tenant 10 generic objective with the Anchor title keeps its event budget', async () => {
  const o = await fx.admitted(T, F.contract());
  await fx.q('UPDATE operator_objectives SET title=$1 WHERE tenant_id=$2 AND id=$3',
    ['Anchor research: 10 net-new qualified facility prospects', T, o.objective.id]);
  const owner = await fx.claimRun(T, o.observe);
  await fx.tasks.reserveObjectiveBudget({ ...owner, dimension: 'calls', amount: 2 });
  const { status } = await statusPlan(o.rootId);
  assert.deepEqual(status.budget.calls, { cap: '10', settled: '0', reserved: '2', remaining: '8', overrun: false });
});

test('research status rejects a malformed debit and an incomplete provider binding', async () => {
  const o = await fx.admitted(T, RC);
  await fx.q(`INSERT INTO scout_research_only_cycles (grant_id,cycle_number,tenant_id,cycle_id)
    VALUES ('malformed',1,'10',$1)`, [`obj:${o.rootId}:1`]);
  await fx.q(`INSERT INTO scout_research_google_spend (tenant_id,grant_id,cycle_number,reserved_usd_micros)
    VALUES ('10','malformed',1,10000), ('10','malformed',1,NULL)`);
  const { status } = await statusPlan(o.rootId);
  assert.equal(status.budget.usd.reason, 'research_debits_invalid');
  assert.equal(status.budget.calls.remaining, null);
  const unbound = await fx.newObjective(T, F.contract({ successPredicates: RC.successPredicates }));
  const plan = await statusPlan(unbound.root.id);
  assert.equal(plan.status.budget.usd.reason, 'research_binding_invalid');
  assert.equal(plan.status.budget.usd.used, null);
  const noCalls = await fx.newObjective(T, F.contract({ ...RC, budget: { caps: { usd: 10 } } }));
  const missingCap = await statusPlan(noCalls.root.id);
  assert.equal(missingCap.status.budget.calls.reason, 'research_caps_invalid');
  assert.equal(missingCap.status.budget.usd.remaining, null);
});

test('a disconnected ledger reader preserves the graph and reports unavailable accounting', async (t) => {
  const o = await fx.admitted(T, RC);
  const reader = mkPool();
  const client = await reader.connect();
  const query = client.query.bind(client);
  let terminated = false;
  t.mock.method(client, 'query', async (sql, ...args) => {
    if (sql.includes('scout_research_google_spend')) {
      const [result] = await fx.q('SELECT pg_terminate_backend($1, 5000) AS killed', [client.processID]);
      terminated = result.killed;
    }
    return query(sql, ...args);
  });
  const { status } = await statusPlan(o.rootId, { connect: async () => client });
  assert.equal(terminated, true);
  assert.equal(status.steps.total, 3);
  assert.equal(status.budget.usd.reason, 'research_ledger_unavailable');
  assert.equal(status.budget.calls.used, null);
  assert.equal(reader.totalCount, 0, 'the broken connection is removed');
});

test('a debit committed during status assembly is visible only in the next read-only snapshot', async (t) => {
  const o = await fx.admitted(T, F.contract({ ...RC, budget: { caps: { usd: 2.000001, calls: 3 } } }));
  await fx.q(`INSERT INTO scout_research_only_cycles (grant_id,cycle_number,tenant_id,cycle_id)
    VALUES ('snapshot',1,'10',$1)`, [`obj:${o.rootId}:1`]);
  const debit = () => fx.q(`INSERT INTO scout_research_google_spend (tenant_id,grant_id,cycle_number,reserved_usd_micros)
    VALUES ('10','snapshot',1,1000000)`);
  await debit();
  const reader = mkPool();
  const client = await reader.connect();
  const query = client.query.bind(client);
  let inserted = false;
  t.mock.method(client, 'query', async (sql, ...args) => {
    if (!inserted && sql.includes('scout_research_google_spend')) {
      const mode = await query("SELECT current_setting('transaction_read_only') AS access, current_setting('transaction_isolation') AS isolation");
      assert.deepEqual(mode.rows[0], { access: 'on', isolation: 'repeatable read' });
      await debit(); // separate PostgreSQL connection, no root update
      inserted = true;
    }
    return query(sql, ...args);
  });
  const before = await statusPlan(o.rootId, { connect: async () => client });
  assert.equal(inserted, true);
  assert.equal(before.consistent, true);
  assert.equal(before.status.budget.usd.remaining, '1.000001');
  assert.equal(before.status.budget.calls.remaining, '2');
  const after = await statusPlan(o.rootId);
  assert.equal(after.status.budget.usd.remaining, '0.000001');
  assert.equal(after.status.budget.calls.remaining, '1');
  await debit();
  const over = await statusPlan(o.rootId);
  assert.equal(over.status.budget.usd.overrun, true);
  assert.equal(over.status.budget.usd.remaining, '0');
  assert.equal(over.status.budget.calls.overrun, false);
});
