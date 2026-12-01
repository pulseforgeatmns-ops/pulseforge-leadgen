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

const contract = () => F.contract({ successPredicates: ['research_qualified_prospects_10', 'research_recommendation_recorded_10'],
  verification: { initialPollMs: 5000, maxPollMs: 60_000, maxAttempts: 32, backoffMultiplier: 1, deadlineAt: new Date(Date.now() + 3_600_000 / 2).toISOString() } });
const rootState = async (o) => (await fx.q('SELECT state FROM max_durable_execution_tasks WHERE id=$1', [o.rootId]))[0].state;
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
});

test('P6-5 a daily ceiling is a WAIT to the next UTC day; exhausted cycles end the objective as an escalation that keeps progress', async () => {
  const o = await fx.admitted(T, contract());
  let t = Date.parse('2026-12-05T23:30:00Z'); const calls = [];
  const plan = [{ halted: 'research_only_daily_budget_exhausted' }, { rows: good('wait', 2) }, { halted: 'research_only_cycles_exhausted' }];
  const runner = createResearchObjectiveRunner({ pool: mkPool(), runCycle: fakeCycle(plan, calls), gapMs: 1, now: () => t });
  const esc = []; const r1 = await runner.advance({ tenantId: T, rootTaskId: o.rootId, escalate: async (...a) => esc.push(a) });
  assert.equal(r1.reason, 'daily_budget_wait'); assert.equal(r1.nextAt, new Date(nextUtcDay(t)).toISOString()); assert.equal(esc.length, 0, 'not terminal');
  assert.equal((await runner.advance({ tenantId: T, rootTaskId: o.rootId })).ran, false); assert.equal(calls.length, 1, 'no polling inside the wait window');
  assert.ok(await runner.nextAt([o.rootId]) >= nextUtcDay(Date.parse('2026-12-05T23:30:00Z')), 'the driver is offered the next window, not now');
  t = nextUtcDay(t) + 1000;
  assert.equal((await runner.advance({ tenantId: T, rootTaskId: o.rootId })).ran, true); t += 5;
  const r3 = await runner.advance({ tenantId: T, rootTaskId: o.rootId, escalate: async (...a) => esc.push(a) });
  assert.equal(r3.terminal, true); assert.equal(esc[0][0], 'research_cycles_exhausted');
  assert.equal(await qualifiedCount() >= 2, true, 'retained progress is never discarded');
});

test('P6-6 the runner serves Tenant 10 only, one cycle at a time, never while halted, and records (not writes) holds', async () => {
  const calls = []; let t = Date.now();
  const r = createResearchObjectiveRunner({ pool: mkPool(), runCycle: fakeCycle([{ rows: [] }], calls), gapMs: 60_000, now: () => t });
  assert.equal((await r.advance({ tenantId: '11', rootTaskId: 'abc' })).reason, 'tenant_not_permitted');
  assert.equal((await r.advance({ tenantId: T, rootTaskId: 'abc', halted: true })).reason, 'objective_halted');
  assert.equal((await r.advance({ tenantId: T, rootTaskId: "x'; DROP" })).reason, 'root_invalid');
  assert.equal(calls.length, 0);
  assert.equal((await r.advance({ tenantId: T, rootTaskId: 'serial-1' })).ran, true);
  assert.equal((await r.advance({ tenantId: T, rootTaskId: 'serial-1' })).reason, 'between_cycles', 'concurrency one: no second cycle inside the gap');
  const blocked = []; const r2 = createResearchObjectiveRunner({ pool: mkPool(), runCycle: async () => ({ halted: 'research_only_revision_mismatch' }), alert: (a) => blocked.push(a), now: () => t });
  assert.equal((await r2.advance({ tenantId: T, rootTaskId: 'serial-2' })).reason, 'blocked'); await r2.advance({ tenantId: T, rootTaskId: 'serial-2' }); assert.equal(blocked.length, 1, 'alert is rate limited');
});

test('P6-7 no enrichment, verification-provider, outbound or hold-writing code is reachable from the new modules', () => {
  const root = path.join(__dirname, '..', 'services', 'maxReliability');
  const files = ['researchObjectiveRunner.js', 'researchObjectiveExecutors.js', 'outcomeVerifiers/researchDiscovery.js'].map((f) => fs.readFileSync(path.join(root, f), 'utf8'));
  for (const src of files) for (const bad of [/prospeo/i, /hunter/i, /serpapi/i, /brevo/i, /emmett/i, /nodemailer/i, /sendMail/, /recordReplenishmentHold/, /do_not_contact\s*=/, /setter_visible\s*=/, /INSERT INTO|UPDATE |DELETE FROM/i])
    assert.equal(bad.test(src.replace(/\/\*[\s\S]*?\*\//g, '').replace(/^\s*\/\/.*$/gm, '')), false, `${bad} in new module`);
});

test('P6-8 the LOWEST authorized Google limit applies: policy daily cap, remaining monthly cap and pause all beat the grant ceiling', async () => {
  const grants = require('../services/scoutResearchOnlyGrant');
  await fx.q(`CREATE TABLE api_spend_policies(provider TEXT PRIMARY KEY, daily_usd_limit NUMERIC, monthly_usd_limit NUMERIC, paused BOOLEAN DEFAULT false);
    CREATE TABLE api_usage_events(id SERIAL PRIMARY KEY, provider TEXT, tenant_id INT, estimated_usd NUMERIC, reserved_usd NUMERIC, created_at TIMESTAMPTZ DEFAULT now())`);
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
});
