'use strict';
/**
 * MAX-P0-005 PR-B2-R2: POSITIVE scout_execution evidence coverage on REAL PostgreSQL.
 * Seeds agent_log + prospects for two tenants, reads scout_execution evidence through the
 * production reader over a genuine READ ONLY transaction, then admits a plan that REQUIRES
 * that evidence and checks persistence and tenant isolation with independent SQL.
 * Support tables (clients, missions, touchpoints, agent_log, prospects) are minimal stubs of
 * the application schema; the acquisition-mission migration is the repository's own.
 */
const { test, before, after } = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');

const R = (p) => require(path.join(__dirname, '..', p));
const { startDisposablePostgres } = R('test/helpers/disposablePostgres');
const { createTrackedPostgresPool, closePostgresFixture } = R('test/helpers/closePostgresPool');
const { createDurableExecutionOwnership } = R('services/maxReliability/durableExecutionOwnership');
const { createObjectiveEvidenceReaders } = R('services/maxReliability/objectiveEvidenceReader');
const objectives = R('services/operatorObjectives');
const policy = R('services/maxReliability/objectiveAdmissionAuthorization');
const C = R('packages/max/objectiveOrchestration/ObjectiveContract');
const A = R('packages/max/objectiveOrchestration/ObjectiveTaskAdmission');

const MIG = (f) => fs.readFileSync(path.join(__dirname, '..', 'migrations', f), 'utf8');
const BASE = ['2026-08-13-operator-objectives.sql', '2026-08-16-specialist-delegation.sql', '2026-08-17-specialist-result-payload.sql', '2026-11-25-max-p0-003-reliability-core.sql',
  '2026-11-25-max-p0-004-durable-execution-ownership.sql', '2026-11-27-max-p0-005-package-a-contract-roots.sql'];
const B2 = '2026-11-29-max-p0-005-package-b-durable-admission.sql';
const C1 = '2026-12-02-max-p0-005-package-c-graph-progression.sql';
const C2 = '2026-12-03-max-p0-005-package-c-corrections.sql';
const HOUR = 3600 * 1000;
const COMPLETE = { geography: ['Manchester NH'], segments: ['law_firm'] };

let fixture; let pool; let tasks; let original; let saved;
const actor = (t) => ({ id: `operator-${t}`, authorizedTenantId: t });
const input = (tenantId, rootTaskId, extra = {}) => ({ tenantId, rootTaskId, actor: actor(tenantId), ...extra });
const opts = () => ({ env: process.env, pool });
const q = async (sql, params = []) => (await pool.query(sql, params)).rows;
const n = async (sql, params = []) => Number((await q(sql, params))[0].n);
const FIXTURE_AUTH = async (p, c, t) => (p && c && c.id && String(c.authorizedTenantId) === String(t)
  ? { authorized: true, policy: 'isolated_postgres_scout_execution_fixture', actorId: String(c.id) } : { authorized: false });
const contract = (over = {}) => C.validateObjectiveContract({
  successPredicates: ['lead_list_ready', 'evidence_verified'], allowedSpecialists: ['scout'], allowedProviders: ['deterministic_fixture'],
  evidenceFreshnessMs: 60_000, deadlineAt: new Date(Date.now() + HOUR).toISOString(),
  plan: { maxSteps: 5, maxChildren: 5, maxReplans: 2, maxRetries: 4 }, budget: { caps: { usd: 1, calls: 10 } }, wakeConditions: ['objective_accepted'],
  verification: { initialPollMs: 5000, maxPollMs: 60_000, maxAttempts: 3, backoffMultiplier: 2, deadlineAt: new Date(Date.now() + HOUR / 2).toISOString() },
  escalationPolicy: 'operator', ...over,
});
async function newRoot(tenantId, c = contract(), context = COMPLETE) {
  const objective = await objectives.createOperatorObjective({ tenantId, scope: 'operator', title: `p-${tenantId}`, objectiveText: 'Find durable leads.', context }, { pool });
  const root = (await tasks.accept(C.rootTaskInput({ tenantId, objective, contract: c }))).task;
  return { objective, root, contract: c };
}
const preview = async (t, rootId, extra = {}) => (await A.previewObjectivePlan(input(t, rootId, extra), opts())).plan;
const code = (c) => (e) => { assert.equal(e && e.code, c, `expected ${c} got ${e && e.code}: ${e && e.message}`); return true; };
const withReplica = async (fn) => { const c = await pool.connect(); try { await c.query("SET session_replication_role = 'replica'"); await fn(c); } finally { await c.query("SET session_replication_role = 'origin'").catch(() => {}); c.release(); } };

before(async () => {
  const instance = await startDisposablePostgres('max-p0-005-r2-scout-');
  pool = createTrackedPostgresPool({ connectionString: instance.connectionString, max: 12 });
  fixture = { instance, pool };
  for (const f of [...BASE, B2, C1, C2]) await pool.query(MIG(f));
  await pool.query(`CREATE TABLE prospects(id uuid PRIMARY KEY DEFAULT gen_random_uuid(), client_id int NOT NULL, first_name text, last_name text, company text,
    company_id int, source text, status text, acquisition_metadata jsonb, icp_score int, setter_visible boolean, do_not_contact boolean, last_contacted_at timestamptz,
    created_at timestamptz DEFAULT now(), updated_at timestamptz DEFAULT now())`);
  await pool.query(`CREATE TABLE clients(id int primary key, name text, slug text)`);
  await pool.query(MIG('2026-08-19-acquisition-mission-orchestration.sql'));
  await pool.query(`CREATE TABLE missions(id uuid primary key default gen_random_uuid(), tenant_id text, client_id int, type text, status text, objective_text text, title text, created_at timestamptz default now(), updated_at timestamptz default now(), completed_at timestamptz)`);
  await pool.query(`CREATE TABLE touchpoints(id serial primary key, client_id int, channel text, created_at timestamptz default now())`);
  await pool.query(`CREATE TABLE agent_log(id serial PRIMARY KEY, client_id int, agent_name text, ran_at timestamptz DEFAULT now(), status text)`);
  tasks = createDurableExecutionOwnership(pool);
  original = policy.authorizeObjectiveAdmission;
  saved = { a: process.env.MAX_AUTONOMOUS_OBJECTIVES, d: process.env.MAX_DURABLE_TASKS };
  process.env.MAX_AUTONOMOUS_OBJECTIVES = 'true'; process.env.MAX_DURABLE_TASKS = 'true';
  policy.authorizeObjectiveAdmission = FIXTURE_AUTH;
});
after(async () => {
  policy.authorizeObjectiveAdmission = original;
  for (const [k, v] of [['MAX_AUTONOMOUS_OBJECTIVES', saved && saved.a], ['MAX_DURABLE_TASKS', saved && saved.d]]) { if (v === undefined) delete process.env[k]; else process.env[k] = v; }
  if (fixture) await closePostgresFixture(fixture.pool, fixture.instance);
});

const seed = async (cid, ageMs) => {
  await pool.query("INSERT INTO agent_log(client_id,agent_name,ran_at,status) VALUES ($1,'scout', now() - ($2 || ' milliseconds')::interval,'ok')", [cid, String(ageMs)]);
  await pool.query("INSERT INTO prospects(client_id,first_name,company,source,status,icp_score,created_at,updated_at) VALUES ($1,'A','Co','scout','new',80, now() - ($2 || ' milliseconds')::interval, now())", [cid, String(ageMs)]);
};
const readerNow = async () => new Date((await q('SELECT clock_timestamp() AS n'))[0].n);
const NEED = { domains: ['scout_execution'], minItems: 1 };

test('R2-PS1 the production reader returns tenant-scoped, observed scout_execution evidence from agent_log and prospects', async () => {
  await seed(9301, 1000); await seed(9302, 500);
  const reader = createObjectiveEvidenceReaders({ db: pool, now: await readerNow() });
  const p1 = await reader.evidence({ tenantId: '9301', domain: 'scout_execution' });
  const p2 = await reader.evidence({ tenantId: '9302', domain: 'scout_execution' });
  for (const [page, tenant] of [[p1, '9301'], [p2, '9302']]) {
    assert.equal(page.status, 'ok');
    assert.deepEqual(page.items.map((i) => i.ref).sort(), ['scout_execution:agent_run:scout', 'scout_execution:prospect_aggregate:prospects']);
    assert.deepEqual(page.items.map((i) => i.source).sort(), ['agent_log', 'prospects']);
    assert.ok(page.items.every((i) => i.tenantId === tenant && i.kind === 'observed'), 'every item is observed and bound to its own tenant');
  }
  const stamps = (p) => JSON.stringify(p.items.map((i) => i.observedAt));
  assert.notEqual(stamps(p1), stamps(p2), 'each tenant reflects its OWN rows, not a shared aggregate');
});

test('R2-PS2 admission that REQUIRES scout_execution evidence commits the plan and records scout_execution refs for the owning tenant only', async () => {
  const { root } = await newRoot('9301');
  const before1 = await n('SELECT count(*)::int AS n FROM max_durable_execution_tasks WHERE tenant_id=$1 AND parent_task_id=$2', ['9301', root.id]);
  assert.equal(before1, 0);
  const res = await A.admitObjectiveTasks(input('9301', root.id, { evidenceNeeds: NEED }), opts());
  assert.equal(res.admitted, true);
  assert.equal(res.replay, false);
  assert.ok(res.children.length >= 2, 'plan children are persisted');
  assert.equal(await n('SELECT count(*)::int AS n FROM max_durable_execution_tasks WHERE tenant_id=$1 AND parent_task_id=$2', ['9301', root.id]), res.children.length);
  const events = await q("SELECT detail::text AS p FROM max_durable_execution_task_events WHERE tenant_id=$1 AND task_id=$2 AND event='objective_plan_admitted'", ['9301', root.id]);
  assert.equal(events.length, 1);
  assert.match(events[0].p, /scout_execution:agent_run:scout/, 'the persisted admission cites the scout_execution evidence it was planned on');
  assert.doesNotMatch(events[0].p, /"tenantId":"9302"|9302/, 'no foreign tenant identity appears in the persisted evidence');
  const replay = await A.admitObjectiveTasks(input('9301', root.id, { evidenceNeeds: NEED }), opts());
  assert.equal(replay.replay, true, 'an identical retry replays and is verified against the persisted rows');
});

test('R2-PS3 a tenant with NO scout rows cannot satisfy a required scout_execution need, and another tenant\'s rows never fill the gap', async () => {
  // 9301 and 9302 have rows; 9303 has none.
  const { root } = await newRoot('9303');
  let outcome;
  try { outcome = await A.admitObjectiveTasks(input('9303', root.id, { evidenceNeeds: NEED }), opts()); } catch (e) { outcome = { error: e.code }; }
  assert.ok(outcome.error || outcome.admitted !== true, `a tenant without evidence must not admit a plan requiring it: ${JSON.stringify(outcome).slice(0, 200)}`);
  assert.deepEqual(await counts('9303', root.id), ZERO, 'nothing is persisted for the evidence-less tenant');
  const reader = createObjectiveEvidenceReaders({ db: pool, now: await readerNow() });
  const page = await reader.evidence({ tenantId: '9303', domain: 'scout_execution' });
  assert.ok(!(page.items || []).some((i) => i.tenantId !== '9303'), 'no foreign-tenant item is ever returned');
  assert.ok(!(page.items || []).some((i) => i.source === 'agent_log'), 'no agent_log observation exists for a tenant without rows');
});

async function counts(tenantId, rootId) {
  const c = (sql, p) => n(sql, p);
  return {
    children: await c('SELECT count(*)::int AS n FROM max_durable_execution_tasks WHERE tenant_id=$1 AND parent_task_id=$2', [tenantId, rootId]),
    planEvents: await c("SELECT count(*)::int AS n FROM max_durable_execution_task_events WHERE tenant_id=$1 AND task_id=$2 AND event='objective_plan_admitted'", [tenantId, rootId]),
  };
}
const ZERO = { children: 0, planEvents: 0 };
