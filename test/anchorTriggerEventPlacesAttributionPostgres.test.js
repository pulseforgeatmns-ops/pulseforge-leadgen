'use strict';

/**
 * SPEC-SCOUT-P0-DISCOVERY-INTELLIGENCE-001 — exact cycle attribution of every
 * billable research operation, on disposable PostgreSQL.
 *
 * Production cycle moc_10_4affcbc99af01c97 reported Places spend as "unscoped
 * window attribution". Root cause: utils/placesApi always supplies its own
 * settleApiCall, so wrapSpendControl delegated settlement to the global
 * settleApiCall, which REPLACES `usage`. The reservation was admitted under the
 * cycle budget (keys present), but settlement dropped budgetScope/cycleId/
 * targetingHash, so every settled Places call fell out of the cycle's USD
 * ceiling and per-operation caps — a reporting defect and a real enforcement
 * gap. These tests drive the real Places client and the real spend meter; only
 * the Google HTTP boundary is replaced.
 */
require('./helpers/denyExternalProviders.cjs');

const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const { Pool } = require('pg');
const { startDisposablePostgres } = require('./helpers/disposablePostgres');
const config = require('../config/anchorTriggerEventTargeting');
const { resolveTriggerEventTargeting, targetingStrategyHash } = require('../packages/acquisition-mission/AnchorTriggerEventTargeting');
const budget = require('../services/anchorTriggerEventResearchBudget');
const spend = require('../utils/apiSpendControl');
const placesApi = require('../utils/placesApi');
const { withPlacesContext } = require('../utils/placesCostAttribution');
const { buildAnchorTriggerEventReconciliationReport } = require('../services/anchorTriggerEventReconciliationReport');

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
      limits: { cycleUsd: 2, serpQueries: 8, google_places: { text_search: 1, place_details: 3 },
        contactEnrichment: { hunter: 2, prospeo: 0, bouncer: 0 }, ...limits },
    } } },
  };
}

async function startPg(t, label) {
  const pg = await startDisposablePostgres(label);
  const pool = new Pool({ connectionString: pg.connectionString, max: 8 });
  pool.on('error', () => {});
  t.after(async () => {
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

// The Google HTTP boundary: a successful Places response, no network.
const fetchImpl = async () => ({ ok: true, status: 200, json: async () => ({ status: 'OK', result: { name: 'x' }, results: [] }) });
const detailsCall = (admission, pool, n) => budget.withResearchBudgetScope(admission, () => placesApi.legacyPlaceDetails(
  { placeId: `place-${n}`, fields: 'name', apiKey: 'k', fetchImpl, useCache: false }, { db: pool }));
const searchCall = (admission, pool, n) => budget.withResearchBudgetScope(admission, () => placesApi.legacyTextSearch(
  { query: `law office ${n}`, apiKey: 'k', fetchImpl, useCache: false }, { db: pool }));

async function usageRows(pool, missionId) {
  const { rows } = await pool.query(
    `SELECT provider, operation, status, estimated_usd, usage FROM api_usage_events WHERE mission_id = $1 ORDER BY created_at, id`, [missionId]);
  return rows;
}

test('Places calls settle inside the authorized cycle budget with exact attribution', { timeout: 120_000 }, async (t) => {
  const pool = await startPg(t, 'anchor-te-places-attr-');
  const admission = admissionFor(pool, 'mission_places_attr', 'moc_10_places');
  await searchCall(admission, pool, 1);
  await detailsCall(admission, pool, 1);
  await detailsCall(admission, pool, 2);

  const rows = await usageRows(pool, 'mission_places_attr');
  assert.equal(rows.length, 3);
  for (const row of rows) {
    assert.equal(row.provider, 'google_places');
    assert.equal(row.status, 'ok', 'settled');
    for (const key of SCOPE_KEYS) assert.equal(row.usage[key], admission.usageBase[key], `${row.operation} keeps ${key} after settlement`);
  }
  const usage = await admission.cycleUsage();
  assert.equal(usage.byOp.text_search, 1);
  assert.equal(usage.byOp.place_details, 2);
  assert.ok(Math.abs(usage.cycleUsd - (0.04 + 0.025 * 2)) < 1e-9, `cycle USD includes settled Places spend: ${usage.cycleUsd}`);
});

test('settled Places calls count toward operation caps and the cycle ceiling (no enforcement bypass)', { timeout: 120_000 }, async (t) => {
  const pool = await startPg(t, 'anchor-te-places-cap-');
  // Three details authorized: the fourth must be refused even though the first three have settled.
  const capped = admissionFor(pool, 'mission_places_cap', 'moc_10_cap');
  for (let i = 1; i <= 3; i += 1) await detailsCall(capped, pool, i);
  await assert.rejects(detailsCall(capped, pool, 4),
    (err) => err.code === 'anchor_trigger_research_budget_exhausted' && err.detail === 'places_operation_cap');
  assert.equal((await usageRows(pool, 'mission_places_cap')).length, 3, 'no fourth reservation');

  // A second text search is likewise refused after the first settled.
  const searches = admissionFor(pool, 'mission_places_search_cap', 'moc_10_search_cap');
  await searchCall(searches, pool, 1);
  await assert.rejects(searchCall(searches, pool, 2), (err) => err.detail === 'places_operation_cap');

  // The shared cycle USD ceiling sees settled Places spend: $0.05 leaves room for one
  // $0.025 details call (the Serp headroom is zero with no Serp queries authorized).
  const ceiling = admissionFor(pool, 'mission_places_ceiling', 'moc_10_ceiling',
    { cycleUsd: 0.05, serpQueries: 0, google_places: { text_search: 0, place_details: 10 } });
  await detailsCall(ceiling, pool, 1);
  await detailsCall(ceiling, pool, 2);
  await assert.rejects(detailsCall(ceiling, pool, 3), (err) => err.detail === 'cycle_usd_ceiling');

  // Places spend can never take the USD the authorized Serp queries still need.
  const reserved = admissionFor(pool, 'mission_places_serp_reserve', 'moc_10_reserve',
    { cycleUsd: 0.5, serpQueries: 8, google_places: { text_search: 0, place_details: 50 } });
  let refused = null;
  for (let i = 1; i <= 20 && !refused; i += 1) {
    await detailsCall(reserved, pool, i).catch((err) => { refused = err; });
  }
  assert.equal(refused?.detail, 'cycle_usd_reserved_for_serp');
  const total = (await usageRows(pool, 'mission_places_serp_reserve')).reduce((n, r) => n + Number(r.estimated_usd), 0);
  assert.ok(total + 8 * budget.DEFAULT_SERP_PER_QUERY_USD <= 0.5 + 1e-9, 'Serp headroom preserved');
});

test('operations the cycle budget does not authorize are refused, never run unscoped', { timeout: 120_000 }, async (t) => {
  const pool = await startPg(t, 'anchor-te-places-refuse-');
  const admission = admissionFor(pool, 'mission_places_refuse', 'moc_10_refuse');
  for (const operation of ['geocode', 'autocomplete', 'find_place']) {
    await assert.rejects(budget.withResearchBudgetScope(admission, () => budget.getResearchBudgetScope().admitAndReserve({
      provider: 'google_places', operation, estimatedUsd: 0.005, pricingBasis: 'test',
    })), (err) => err.code === 'anchor_trigger_research_operation_not_authorized', operation);
  }
  for (const provider of ['prospeo', 'bouncer']) {
    await assert.rejects(budget.withResearchBudgetScope(admission, () => budget.getResearchBudgetScope().admitAndReserve({
      provider, operation: 'lookup', pricingBasis: 'request_count',
    })), (err) => err.code === 'anchor_trigger_research_enrichment_not_authorized', provider);
  }
  assert.equal((await usageRows(pool, 'mission_places_refuse')).length, 0, 'refusals reserve nothing');
});

test('enrichment settlement through an injected spend module keeps cycle attribution', { timeout: 120_000 }, async (t) => {
  const pool = await startPg(t, 'anchor-te-enrich-attr-');
  const admission = admissionFor(pool, 'mission_enrich_attr', 'moc_10_enrich');
  // hunterSpend/bouncerSpend wrap the REAL apiSpendControl module, which defines its
  // own settleApiCall (the same shape that dropped Places attribution).
  await budget.withResearchBudgetScope(admission, async () => {
    const wrapped = budget.wrapSpendControl(spend);
    const id = await wrapped.reserveApiCall({
      provider: 'hunter', agentName: 'hunter', tenantId: '10', operation: 'domain_search', pricingBasis: 'request_count',
    }, { existingSchemaOnly: false });
    await wrapped.settleApiCall(id, { status: 'ok', httpStatus: 200, usage: { providerRequestId: 'h-1' } });
  });
  const [row] = await usageRows(pool, 'mission_enrich_attr');
  for (const key of SCOPE_KEYS) assert.equal(row.usage[key], admission.usageBase[key], key);
  assert.equal(row.usage.providerRequestId, 'h-1');
  assert.equal((await admission.cycleUsage()).byOp.domain_search, 1);
});

test('the spend ledger itself never lets a settlement drop or replace cycle attribution', { timeout: 120_000 }, async (t) => {
  const pool = await startPg(t, 'anchor-te-ledger-attr-');
  const admission = admissionFor(pool, 'mission_ledger_attr', 'moc_10_ledger');
  const id = await budget.withResearchBudgetScope(admission, () => budget.getResearchBudgetScope().admitAndReserve({
    provider: 'google_places', agentName: 'PlacesProvider', tenantId: '10', operation: 'place_details',
    estimatedUsd: 0.025, pricingBasis: 'test',
  }, { existingSchemaOnly: false }));
  // A raw settlement that supplies no usage, then one that forges the scope keys.
  await spend.settleApiCall(id, { status: 'ok', estimatedUsd: 0.025, usage: { budgetScope: 'forged', cycleId: 'moc_forged' } }, { db: pool });
  const [row] = await usageRows(pool, 'mission_ledger_attr');
  for (const key of SCOPE_KEYS) assert.equal(row.usage[key], admission.usageBase[key], `${key} is immutable once reserved`);

  // Rows that were never cycle-scoped are unaffected (no attribution is invented).
  const plain = await spend.reserveApiCall({ provider: 'google_places', agentName: 'x', tenantId: '10', missionId: 'm_plain',
    operation: 'place_details', estimatedUsd: 0.025, pricingBasis: 'test' }, { db: pool });
  await spend.settleApiCall(plain, { status: 'ok', estimatedUsd: 0.025, usage: { note: 'n' } }, { db: pool });
  const [plainRow] = await usageRows(pool, 'm_plain');
  assert.deepEqual(plainRow.usage, { note: 'n' });
});

test('reconciliation: a cycle with only budgeted calls is fully scoped; an out-of-budget call is surfaced', { timeout: 120_000 }, async (t) => {
  const pool = await startPg(t, 'anchor-te-recon-attr-');
  await pool.query(`CREATE TABLE acquisition_outbound_programs(id text, tenant_id text, mode text, authorized_at timestamptz DEFAULT now(), source_mission_id text);
    CREATE TABLE acquisition_missions(id text, tenant_id text, payload jsonb);
    CREATE TABLE acquisition_outbound_events(tenant_id text, event_type text, payload jsonb, created_at timestamptz DEFAULT now());
    CREATE TABLE anchor_trigger_event_records(tenant_id text, mission_id text, targeting_hash text, record_kind text, primary_trigger_category text,
      organization_key text, reason text, created_at timestamptz DEFAULT now(), invalidated_at timestamptz, cycle_id text, provenance jsonb);
    CREATE TABLE acquisition_outbound_envelopes(id text, tenant_id text, status text);
    CREATE TABLE acquisition_outbound_items(envelope_id text, tenant_id text, status text);`);
  const admission = admissionFor(pool, 'mission_recon_attr', 'moc_10_recon');
  const started = new Date();
  await detailsCall(admission, pool, 1);
  await searchCall(admission, pool, 1);
  await pool.query(`INSERT INTO acquisition_outbound_events(tenant_id, event_type, payload) VALUES ('10', 'max_outbound_control',
    jsonb_build_object('cycleId', 'moc_10_recon', 'cycleStartedAt', $1::text, 'cycleCompletedAt', $2::text))`,
  [new Date(started.getTime() - 1000).toISOString(), new Date(Date.now() + 5000).toISOString()]);

  const scope = { tenantId: '10', missionId: 'mission_recon_attr', targetingHash: admission.authorization.targetingHash, cycleId: 'moc_10_recon' };
  const clean = await buildAnchorTriggerEventReconciliationReport(pool, scope);
  assert.equal(clean.providerSpendFullyScoped, true, JSON.stringify(clean.unscopedWindowUsage));
  assert.deepEqual(clean.unscopedWindowUsage, []);
  assert.equal(clean.providerUsageScope.mode, 'cycle_budget_metadata');
  const byOp = Object.fromEntries(clean.providerUsage.map((r) => [r.operation, r.calls]));
  assert.deepEqual(byOp, { place_details: 1, text_search: 1 });

  // A Places call made outside the cycle budget in the same window is never hidden.
  await withPlacesContext({ tenantId: 10 }, () => placesApi.legacyPlaceDetails(
    { placeId: 'unbudgeted', fields: 'name', apiKey: 'k', fetchImpl, useCache: false }, { db: pool }));
  const leaked = await buildAnchorTriggerEventReconciliationReport(pool, scope);
  assert.equal(leaked.providerSpendFullyScoped, false);
  assert.equal(leaked.unscopedWindowUsage[0].operation, 'place_details');
});

test('strategy yield history is tenant/mission/targeting scoped and ages out (never permanent)', { timeout: 120_000 }, async (t) => {
  const pool = await startPg(t, 'anchor-te-yield-scope-');
  const auth = budget.resolveTriggerEventResearchBudgetAuthorization(missionRow('mission_yield_a'), { tenantId: '10' });
  assert.equal(auth.ok, true);
  const insert = (tenant, mission, hash, ageDays, hint) => pool.query(
    `INSERT INTO api_usage_events (id, provider, agent_name, tenant_id, mission_id, operation, status, pricing_basis, usage, created_at)
     VALUES (gen_random_uuid(), 'google_places', 'test', $1, $2, 'trigger_event_serp_query', 'ok', 'test', $3::jsonb, now() - make_interval(days => $4))`,
    [tenant, mission, JSON.stringify({ budgetScope: 'anchor_trigger_event_research', targetingHash: hash, triggerCategory: 'regulatory_or_compliance',
      coverageCity: 'Manchester', queryHint: hint, yield: { organicResults: 8, candidates: 0 } }), ageDays]);
  await insert(10, 'mission_yield_a', auth.targetingHash, 1, 'recent');
  await insert(10, 'mission_yield_a', auth.targetingHash, budget.YIELD_EVIDENCE_WINDOW_DAYS + 5, 'old');
  await insert(11, 'mission_yield_a', auth.targetingHash, 1, 'other-tenant');
  await insert(10, 'mission_yield_b', auth.targetingHash, 1, 'other-mission');
  await insert(10, 'mission_yield_a', 'other-hash', 1, 'other-targeting');
  const rows = await budget.loadTriggerGeographyCoverage(pool, auth);
  assert.deepEqual(rows.map((r) => r.queryHint).sort(), ['old', 'recent'], 'only this tenant, mission and targeting');
  assert.equal(rows.find((r) => r.queryHint === 'recent').yieldSearches, 1);
  const old = rows.find((r) => r.queryHint === 'old');
  assert.equal(old.count, 1, 'coverage still counts the old search');
  assert.equal(old.yieldSearches, 0, 'but its yield evidence has aged out, so the strategy is retried');
  assert.equal(old.organicResults, 0);
});

test('failure and retry paths keep attribution and still count against caps and the shared ceiling (mixed Serp + Places)', { timeout: 120_000 }, async (t) => {
  const pool = await startPg(t, 'anchor-te-fail-retry-');
  const failing = async () => ({ ok: false, status: 503, json: async () => ({}) });
  const throwing = async () => { throw new Error('socket hang up'); };
  // Cap: 3 details; two fail (HTTP error, thrown), one retry succeeds: all three occupy the cap.
  const admission = admissionFor(pool, 'mission_fail_retry', 'moc_10_fail',
    { cycleUsd: 0.3, serpQueries: 2, google_places: { text_search: 0, place_details: 3 } });
  const run = (fetchImpl, n) => budget.withResearchBudgetScope(admission, () => placesApi.legacyPlaceDetails(
    { placeId: `p-${n}`, fields: 'name', apiKey: 'k', fetchImpl, useCache: false }, { db: pool })).catch((e) => e);
  await run(failing, 1);
  await run(throwing, 2);
  await run(fetchImpl, 3);
  const after = await run(fetchImpl, 4);
  assert.equal(after.detail, 'places_operation_cap', 'failed attempts are not free retries');
  const rows = await usageRows(pool, 'mission_fail_retry');
  assert.equal(rows.length, 3);
  for (const row of rows) {
    assert.notEqual(row.status, 'reserved', 'every reservation is settled, never left open');
    for (const key of SCOPE_KEYS) assert.equal(row.usage[key], admission.usageBase[key], `${row.status} row keeps ${key}`);
  }
  // Mixed operations: Serp reservations and Places spend draw on one $ ceiling.
  const serpHeadroom = 2 * budget.DEFAULT_SERP_PER_QUERY_USD;
  const usage = await admission.cycleUsage();
  assert.ok(usage.cycleUsd >= 0.025, 'Places attempts counted in the shared ceiling');
  assert.ok(usage.cycleUsd + serpHeadroom <= 0.3 + 1e-9);
});

test('Scout Hunter contact resolution consumes the mission allowance before HTTP, including after restart', { timeout: 120_000 }, async t => {
  const pool = await startPg(t, 'scout-hunter-mission-');
  const { enrichWithHunter } = require('../leadgen');
  const { withResearchProviderScope } = require('../utils/anchorResearchProviderPause');
  const mission = 'mission_scout_hunter';
  const key = process.env.HUNTER_API_KEY;
  process.env.HUNTER_API_KEY = 'fixture-only';
  t.after(() => { if (key == null) delete process.env.HUNTER_API_KEY; else process.env.HUNTER_API_KEY = key; });
  await pool.query(`INSERT INTO api_spend_policies (provider,paused,daily_request_limit,monthly_request_limit,updated_by)
    VALUES ('hunter',false,10,10,'test') ON CONFLICT (provider) DO UPDATE SET paused=false,daily_request_limit=10,monthly_request_limit=10`);
  let http = 0;
  t.mock.method(require('axios'), 'get', async () => {
    http++;
    const rows = await usageRows(pool, mission);
    assert.equal(rows.at(-1)?.status, 'reserved');
    if (http === 2) throw new Error('ambiguous fixture outcome');
    return { status: 200, data: { data: { emails: [] } } };
  });
  // Fresh admission object on each invocation, with the same persisted cycle.
  const run = (cycle, hunter) => withResearchProviderScope('10', () => budget.withResearchBudgetScope(
    admissionFor(pool, mission, cycle, { contactEnrichment: { hunter } }),
    () => enrichWithHunter('warehouse.example')));
  const denied = { code: 'anchor_trigger_research_enrichment_not_authorized' };
  await assert.rejects(run('disabled', 0), denied);
  assert.equal(http, 0);
  assert.equal(await run('success', 1), null);
  await assert.rejects(run('success', 1), denied);
  await assert.rejects(run('uncertain', 1), /ambiguous fixture outcome/);
  await assert.rejects(run('uncertain', 1), denied);
  assert.equal(http, 2);
  const rows = await usageRows(pool, mission);
  assert.deepEqual(rows.map(row => [row.provider, row.usage.cycleId, row.status]),
    [['hunter', 'success', 'ok'], ['hunter', 'uncertain', 'uncertain']]);
});
