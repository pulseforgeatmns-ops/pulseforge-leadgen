'use strict';

/**
 * ANCHOR-ACQ-TARGET-002 — trigger research budget settlement on disposable PostgreSQL.
 *
 * Settlement keeps the immutable cycle attribution (budgetScope, cycleId,
 * targetingHash), which provider- or caller-supplied usage can never replace,
 * so sequential, concurrent, failed and retried calls all stay inside the
 * unchanged per-cycle caps (serpQueries, cycleUsd). Never skips: missing
 * PostgreSQL binaries fail this suite.
 */
require('./helpers/denyExternalProviders.cjs');

const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const axios = require('axios');
const { Pool } = require('pg');
const { startDisposablePostgres } = require('./helpers/disposablePostgres');
const config = require('../config/anchorTriggerEventTargeting');
const { resolveTriggerEventTargeting, targetingStrategyHash } = require('../packages/acquisition-mission/AnchorTriggerEventTargeting');
const budget = require('../services/anchorTriggerEventResearchBudget');

const SCOPE_KEYS = ['budgetScope', 'cycleId', 'targetingHash'];

function missionRow(id, limits = {}) {
  const targetingStrategy = {
    specId: config.SPEC_ID, version: config.TARGETING_VERSION, enabled: true,
    geography: { cities: [...config.SERVICE_CITIES], state: 'NH' },
  };
  const hash = targetingStrategyHash(resolveTriggerEventTargeting({ payload: { structuredMission: { targetingStrategy } } }));
  return {
    id,
    tenant_id: '10',
    payload: { structuredMission: { targetingStrategy, triggerEventResearchBudget: {
      authorized: true, targetingHash: hash,
      limits: { cycleUsd: 2, serpQueries: 8, google_places: { text_search: 0, place_details: 0 }, ...limits },
    } } },
  };
}

async function startPg(t, label) {
  const pg = await startDisposablePostgres(label);
  const pool = new Pool({ connectionString: pg.connectionString, max: 12 });
  // Idle clients are terminated when the disposable server stops; that is
  // teardown, not a test failure.
  pool.on('error', () => {});
  t.after(async () => {
    assert.equal(pool.totalCount - pool.idleCount, 0, 'no connection left checked out');
    await pool.end().catch(() => {});
    await pg.stop().catch(() => {});
  });
  const dir = path.join(__dirname, '../migrations');
  for (const file of ['2026-10-14-api-usage-control.sql', '2026-12-03-bouncer-api-spend.sql', '2026-12-07-serpapi-api-spend-provider.sql']) {
    await pool.query(fs.readFileSync(path.join(dir, file), 'utf8'));
  }
  await pool.query(`INSERT INTO api_spend_policies (provider, paused, updated_by) VALUES ('serpapi', false, 'test')
    ON CONFLICT (provider) DO UPDATE SET paused = false`);
  return pool;
}

function admissionFor(pool, missionId, cycleId, limits) {
  const auth = budget.resolveTriggerEventResearchBudgetAuthorization(missionRow(missionId, limits), { tenantId: '10' });
  assert.equal(auth.ok, true, JSON.stringify(auth));
  return budget.createResearchBudgetAdmission({ pool, authorization: auth, cycleId });
}

/** One Serp call as lib/serpapi makes it: reserve in scope, settle through wrapSpendControl. */
function serpCall(admission, { usage, outcome = { status: 'ok' }, estimatedUsd = budget.DEFAULT_SERP_PER_QUERY_USD } = {}) {
  return budget.withResearchBudgetScope(admission, async () => {
    const id = await budget.getResearchBudgetScope().admitAndReserve({
      provider: 'serpapi', agentName: 'trigger_event_research', tenantId: '10',
      operation: 'trigger_event_serp_query', estimatedUsd, pricingBasis: 'test',
      ...(usage ? { usage } : {}),
    }, { existingSchemaOnly: false });
    await budget.wrapSpendControl().settleApiCall(id, { estimatedUsd, httpStatus: 200, ...outcome });
    return id;
  });
}

async function rows(pool, missionId) {
  const { rows: out } = await pool.query(
    `SELECT id, status, estimated_usd, usage FROM api_usage_events WHERE mission_id = $1 ORDER BY id`, [missionId]);
  return out;
}

function assertAttribution(row, admission) {
  for (const key of SCOPE_KEYS) assert.equal(row.usage[key], admission.usageBase[key], `${key} is authoritative`);
}

test('settlement keeps immutable cycle attribution; supplied usage cannot replace scope keys', { timeout: 120_000 }, async (t) => {
  const pool = await startPg(t, 'anchor-te-settle-attr-');
  const admission = admissionFor(pool, 'mission_settle_attr', 'moc_10_attr');
  assert.ok(Object.isFrozen(admission.usageBase), 'cycle attribution is immutable');
  const forged = { budgetScope: 'other_scope', cycleId: 'moc_other', targetingHash: 'forged' };
  // Supplied at reservation (caller) and at settlement (provider outcome).
  await serpCall(admission, {
    usage: { ...forged, triggerCategory: 'hiring_shortage', coverageCity: 'Nashua NH' },
    outcome: { status: 'ok', usage: { ...forged, providerRequestId: 'r-1' } },
  });
  const [row] = await rows(pool, admission.authorization.missionId);
  assertAttribution(row, admission);
  assert.equal(row.usage.triggerCategory, 'hiring_shortage', 'reserved descriptive usage survives settlement');
  assert.equal(row.usage.coverageCity, 'Nashua NH');
  assert.equal(row.usage.providerRequestId, 'r-1', 'non-scope provider fields are kept');
  assert.equal(row.status, 'ok');
  // The forged scope never counts anywhere else.
  assert.equal((await admission.cycleUsage()).serpQueries, 1);
  const other = admissionFor(pool, 'mission_settle_attr', 'moc_other');
  assert.equal((await other.cycleUsage()).serpQueries, 0);
});

test('sequential calls stop exactly at the eight-query ceiling; failed and uncertain calls count', { timeout: 120_000 }, async (t) => {
  const pool = await startPg(t, 'anchor-te-settle-seq-');
  const admission = admissionFor(pool, 'mission_settle_seq', 'moc_10_seq');
  const outcomes = ['ok', 'error', 'uncertain', 'ok', 'error', 'ok', 'ok', 'ok'];
  for (const status of outcomes) await serpCall(admission, { outcome: { status } });
  await assert.rejects(serpCall(admission), (err) => err.code === 'anchor_trigger_research_budget_exhausted');
  const persisted = await rows(pool, admission.authorization.missionId);
  assert.equal(persisted.length, 8);
  assert.deepEqual(persisted.map((r) => r.status).sort(), [...outcomes].sort());
  for (const row of persisted) assertAttribution(row, admission);
  assert.equal((await admission.cycleUsage()).serpQueries, 8);
});

test('concurrent reservations cannot exceed the Serp ceiling', { timeout: 120_000 }, async (t) => {
  const pool = await startPg(t, 'anchor-te-settle-conc-');
  const admission = admissionFor(pool, 'mission_settle_conc', 'moc_10_conc');
  // One sequential call first: the shared spend meter's one-time schema check
  // (ensureApiUsageSchema) runs on a second pool connection while the cycle
  // lock is held. Under a cold concurrent burst that check waits for a
  // connection held by a lock waiter and the waiters fail closed on
  // lock_timeout (55P03) — never an overspend. Warming isolates the cap logic.
  await serpCall(admission);
  const results = await Promise.allSettled(Array.from({ length: 13 }, (_, i) => serpCall(admission, {
    outcome: { status: i % 3 === 0 ? 'error' : 'ok' },
  })));
  const ok = results.filter((r) => r.status === 'fulfilled');
  const rejected = results.filter((r) => r.status === 'rejected');
  assert.equal(ok.length, 7, rejected.map((r) => r.reason.code || r.reason.message).join());
  assert.equal(rejected.length, 6);
  assert.ok(rejected.every((r) => r.reason.code === 'anchor_trigger_research_budget_exhausted'));
  const persisted = await rows(pool, admission.authorization.missionId);
  assert.equal(persisted.length, 8);
  assert.ok(persisted.every((r) => r.status !== 'reserved'), 'every admitted call settled');
  for (const row of persisted) assertAttribution(row, admission);
});

test('a retry is a new reservation against the cap; re-settling a settled row changes nothing', { timeout: 120_000 }, async (t) => {
  const pool = await startPg(t, 'anchor-te-settle-retry-');
  const admission = admissionFor(pool, 'mission_settle_retry', 'moc_10_retry', { serpQueries: 2 });
  const first = await serpCall(admission, { outcome: { status: 'error', httpStatus: 503 } });
  // Duplicate settlement of the same reservation (e.g. a retried callback).
  await budget.withResearchBudgetScope(admission, () => budget.wrapSpendControl().settleApiCall(first, {
    status: 'ok', estimatedUsd: 0, usage: { cycleId: 'moc_forged' },
  }));
  const [afterDup] = await rows(pool, admission.authorization.missionId);
  assert.equal(afterDup.status, 'error', 'a settled reservation is never re-settled');
  assertAttribution(afterDup, admission);
  await serpCall(admission); // the retry
  await assert.rejects(serpCall(admission), (err) => err.code === 'anchor_trigger_research_budget_exhausted');
  assert.equal((await rows(pool, admission.authorization.missionId)).length, 2);
});

test('the $2 aggregate cycle ceiling holds on settled amounts', { timeout: 120_000 }, async (t) => {
  const pool = await startPg(t, 'anchor-te-settle-usd-');
  const admission = admissionFor(pool, 'mission_settle_usd', 'moc_10_usd', { serpQueries: 100 });
  // Reserved at 0.3, settled at the actual 0.5: settled spend is what counts.
  for (let i = 0; i < 4; i++) {
    await serpCall(admission, { estimatedUsd: 0.3, outcome: { status: 'ok', estimatedUsd: 0.5 } });
  }
  const usage = await admission.cycleUsage();
  assert.equal(Number(usage.cycleUsd.toFixed(2)), 2);
  await assert.rejects(serpCall(admission, { estimatedUsd: 0.01 }),
    (err) => err.code === 'anchor_trigger_research_budget_exhausted');
  assert.equal(admission.authorization.limits.cycleUsd, 2, 'ceiling unchanged');
  // A new cycle has its own ceiling; the previous cycle's settled spend does not leak in.
  const next = admissionFor(pool, 'mission_settle_usd', 'moc_10_usd_next', { serpQueries: 100 });
  await serpCall(next, { estimatedUsd: 0.3 });
  assert.equal((await next.cycleUsage()).serpQueries, 1);
});

test('lib/serpapi records category/city coverage under the authoritative scope, including failed calls', { timeout: 120_000 }, async (t) => {
  const pool = await startPg(t, 'anchor-te-settle-lib-');
  const admission = admissionFor(pool, 'mission_settle_lib', 'moc_10_lib');
  const original = axios.get;
  const prevKey = process.env.SERPAPI_KEY;
  process.env.SERPAPI_KEY = 'test-key';
  t.after(() => { axios.get = original; if (prevKey === undefined) delete process.env.SERPAPI_KEY; else process.env.SERPAPI_KEY = prevKey; });
  let fail = false;
  axios.get = async () => {
    if (fail) throw Object.assign(new Error('bad gateway'), { response: { status: 502, data: {} } });
    return { status: 200, data: { organic_results: [] } };
  };
  const { searchSerpApi } = require('../lib/serpapi');
  await budget.withResearchBudgetScope(admission, () => searchSerpApi({
    query: 'ribbon cutting Bedford NH', tenantId: '10', operation: 'trigger_event_serp_query',
    coverage: { triggerCategory: 'opening_or_expansion', city: 'Bedford NH', queryHint: 'ribbon cutting', cycleId: 'x' },
  }));
  fail = true;
  const failed = await budget.withResearchBudgetScope(admission, () => searchSerpApi({
    query: 'staffing Nashua NH', tenantId: '10', operation: 'trigger_event_serp_query',
    coverage: { triggerCategory: 'hiring_shortage', city: 'Nashua NH', queryHint: 'staffing' },
  }));
  assert.equal(failed.error.status, 502);
  const persisted = await rows(pool, admission.authorization.missionId);
  assert.deepEqual(persisted.map((r) => [r.status, r.usage.coverageCity, r.usage.triggerCategory]).sort(),
    [['error', 'Nashua NH', 'hiring_shortage'], ['ok', 'Bedford NH', 'opening_or_expansion']]);
  for (const row of persisted) assertAttribution(row, admission);
  const coverage = await budget.loadTriggerGeographyCoverage(pool, admission.authorization);
  assert.deepEqual(coverage.map((r) => [r.triggerCategory, r.city, r.queryHint, r.count]).sort(), [
    ['hiring_shortage', 'Nashua NH', 'staffing', 1],
    ['opening_or_expansion', 'Bedford NH', 'ribbon cutting', 1],
  ]);
});
