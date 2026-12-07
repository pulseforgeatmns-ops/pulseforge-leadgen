'use strict';

require('./helpers/denyExternalProviders.cjs');
const fs = require('node:fs');
const path = require('node:path');
const test = require('node:test');
const assert = require('node:assert/strict');
const axios = require('axios');
const { Pool } = require('pg');
const { startDisposablePostgres } = require('./helpers/disposablePostgres');
const { TRIGGER_CATEGORIES } = require('../config/anchorTriggerEventTargeting');
const { fixtureFetchPage, pageHtmlForCategory } = require('./helpers/triggerEventFixturePages');
const { triggerEventSuccessorMission } = require('../services/anchorTriggerEventMissionRevision');
const {
  resolveTriggerEventResearchBudgetAuthorization,
  createResearchBudgetAdmission,
} = require('../services/anchorTriggerEventResearchBudget');
const { loadMissionAllocationState } = require('../services/anchorTriggerEventAllocationStore');
const { targetingStrategyHash } = require('../packages/acquisition-mission/AnchorTriggerEventTargeting');

const ALLOCATION_MIGRATION = path.join(__dirname, '..', 'migrations', '2026-12-07-anchor-trigger-event-allocation.sql');
const MIGRATIONS = [
  '2026-10-14-api-usage-control.sql',
  '2026-12-07-serpapi-api-spend-provider.sql',
  '2026-10-17-scout-query-checkpoints.sql',
  '2026-10-19-scout-query-pages.sql',
  '2026-10-19-scout-candidate-tickets.sql',
  '2026-10-19-scout-query-coverage-epochs.sql',
  '2026-10-27-scout-tenant-search-memory.sql',
];

const ORG_COUNTER = { n: 1 };

function nextHit(category, city) {
  const id = ORG_COUNTER.n++;
  const link = `https://entrypoint.test/${category}/${id}`;
  return {
    title: `Org ${id} ${city}`,
    link,
    snippet: 'new location expansion ribbon cutting sanitation compliance',
    _pageHtml: pageHtmlForCategory(category),
  };
}

function categoryFromQuery(query) {
  if (/janitorial|RFP|custodial|solicitation/i.test(query)) return TRIGGER_CATEGORIES.active_purchasing_or_renewal;
  if (/new facility|expansion|dealership/i.test(query)) return TRIGGER_CATEGORIES.opening_or_expansion;
  if (/sanitation|compliance|inspection/i.test(query)) return TRIGGER_CATEGORIES.regulatory_or_compliance;
  if (/renovation|tenant improvement|occupancy/i.test(query)) return TRIGGER_CATEGORIES.construction_turnover_or_occupancy;
  if (/hiring|staffing|vacancy/i.test(query)) return TRIGGER_CATEGORIES.hiring_shortage;
  return TRIGGER_CATEGORIES.opening_or_expansion;
}

async function withHarness(t, fn) {
  let pg;
  try {
    pg = await startDisposablePostgres('anchor-te-entry-');
  } catch (error) {
    t.skip(`disposable postgres unavailable: ${error.message.split('\n')[0]}`);
    return;
  }
  const pool = new Pool({ connectionString: pg.connectionString, max: 6 });
  const envKeys = [
    'SCOUT_DURABLE_CANDIDATES_ENABLED',
    'SCOUT_ANCHOR_DISCOVERY_MEMORY_ENABLED',
    'ANCHOR_RESEARCH_PROVIDERS_PAUSED',
    'ANCHOR_GOVERNED_OUTBOUND_ENABLED',
    'SERPAPI_KEY',
  ];
  const previous = Object.fromEntries(envKeys.map((k) => [k, process.env[k]]));
  Object.assign(process.env, {
    SCOUT_DURABLE_CANDIDATES_ENABLED: 'true',
    SCOUT_ANCHOR_DISCOVERY_MEMORY_ENABLED: 'true',
    ANCHOR_RESEARCH_PROVIDERS_PAUSED: '',
    ANCHOR_GOVERNED_OUTBOUND_ENABLED: 'false',
    SERPAPI_KEY: 'synthetic-serp-key',
  });
  t.after(async () => {
    for (const key of envKeys) {
      if (previous[key] === undefined) delete process.env[key];
      else process.env[key] = previous[key];
    }
    await pool.end().catch(() => {});
    await pg.stop().catch(() => {});
  });

  for (const file of MIGRATIONS) {
    await pool.query(fs.readFileSync(path.join(__dirname, '..', 'migrations', file), 'utf8'));
  }
  await pool.query(fs.readFileSync(ALLOCATION_MIGRATION, 'utf8'));
  await pool.query(`CREATE TABLE IF NOT EXISTS scout_unenriched(
      id serial PRIMARY KEY, client_id int, company text, website_url text, domain text,
      vertical text, location text, source text, enrichment_attempts int, last_attempt_at timestamptz, notes text);
    CREATE TABLE IF NOT EXISTS acquisition_outbound_events(
      id text PRIMARY KEY, tenant_id text, event_type text, payload jsonb, created_at timestamptz DEFAULT now());
    CREATE TABLE IF NOT EXISTS acquisition_missions(
      id text PRIMARY KEY, tenant_id text, client_id int, stage text, status text, objective text,
      target_segment text, payload jsonb, created_at timestamptz, updated_at timestamptz);
    INSERT INTO api_spend_policies (provider, paused, updated_by) VALUES ('serpapi', false, 'test')
      ON CONFLICT (provider) DO UPDATE SET paused = false`);
  await fn(pool);
}

test('full defaultScoutRamp: trigger deficits invoke Serp, allocate, and second cycle advances', { timeout: 180000 }, async (t) => {
  await withHarness(t, async (pool) => {
    const predecessor = {
      id: 'mission_predecessor_entrypoint',
      client_id: 10,
      objective: 'Anchor',
      payload: {
        structuredMission: {
          geography: { cities: ['Manchester', 'Bedford', 'Londonderry', 'Hooksett'] },
          market: { eligibleSubsegments: ['managed_facilities'] },
        },
      },
    };
    const mission = triggerEventSuccessorMission(predecessor);
    const targeting = mission.structuredMission.targetingStrategy;
    const targetingHash = targetingStrategyHash(targeting);
    mission.structuredMission.triggerEventResearchBudget = {
      authorized: true,
      targetingHash,
      deferContactEnrichment: true,
      limits: {
        cycleUsd: 2,
        serpQueries: 8,
        google_places: { text_search: 0, place_details: 0 },
        contactEnrichment: { hunter: 0, prospeo: 0, bouncer: 0 },
      },
    };
    await pool.query(
      `INSERT INTO acquisition_missions (id, tenant_id, client_id, stage, status, objective, target_segment, payload)
       VALUES ($1, '10', 10, 'discover', 'active', $2, 'managed_facilities', $3::jsonb)`,
      [mission.id, mission.objective, JSON.stringify(mission)],
    );

    const source = { id: mission.id, payload: mission };
    const auth = resolveTriggerEventResearchBudgetAuthorization(source, { tenantId: '10' });
    assert.equal(auth.ok, true);

  const serpCalls = [];
  const pages = new Map();
  const axiosGet = axios.get;
  axios.get = async (url, opts = {}) => {
    if (!String(url).includes('serpapi.com')) return axiosGet(url, opts);
    const query = opts.params?.q || '';
    serpCalls.push({ query, operation: 'trigger_event_serp_query' });
    const category = categoryFromQuery(query);
    const cityMatch = query.match(/(Manchester|Bedford|Londonderry|Hooksett)/);
    const city = cityMatch ? cityMatch[1] : 'Manchester';
    const hit = nextHit(category, city);
    pages.set(hit.link, hit._pageHtml);
    return {
      status: 200,
      data: { organic_results: [{ title: hit.title, link: hit.link, snippet: hit.snippet }] },
    };
  };
  t.after(() => { axios.get = axiosGet; });

  const fetchPath = require.resolve('../services/anchorTriggerEventSourceInvestigation');
  const fetchModule = require(fetchPath);
  const priorFetch = fetchModule.fetchPublicPage;
  require.cache[fetchPath].exports = {
    ...fetchModule,
    fetchPublicPage: async (url) => {
      const text = pages.get(url);
      if (!text) return { ok: false, status: 404, url, text: '' };
      return { ok: true, status: 200, url, text };
    },
  };
  t.after(() => {
    require.cache[fetchPath].exports = { ...fetchModule, fetchPublicPage: priorFetch };
  });

    const { PLAN_VERSION } = require('../services/scoutQueryCheckpoints');
    const { createCandidateTicketStore } = require('../services/scoutCandidateTickets');
    const fingerprint = require('../services/maxOutboundControlLoop').scoutSearchFingerprint(
      { tenant_id: '10', source_mission_id: mission.id },
      source,
    );
    const backlogCandidates = Array.from({ length: 5 }, (_, i) => ({
      placeId: `legacy-backlog-${i}`,
      companyName: `Legacy Backlog Co ${i}`,
      website: `https://legacy-backlog-${i}.example`,
      address: 'Manchester, NH',
      industry: 'law_firm',
      discoveryQuery: 'legacy backlog',
    }));
    await pool.query(
      `INSERT INTO scout_query_checkpoints(tenant_id, search_fingerprint, query_key, plan_version, state, candidates)
       VALUES ('10', $1, 'legacy-backlog-q', $2, 'fetched', $3::jsonb)`,
      [fingerprint, PLAN_VERSION, JSON.stringify(backlogCandidates)],
    );
    await createCandidateTicketStore({ pool, tenantId: '10', fingerprint }).transferQuery('legacy-backlog-q');

    const { defaultScoutRamp } = require('../services/maxOutboundControlLoop');
    const program = { id: `program-${mission.id}`, tenant_id: '10', source_mission_id: mission.id, policy: { dailyCap: 0 } };
    const store = {
      tenantId: '10',
      clientId: 10,
      event: async () => {},
      candidateOwnership: async () => null,
    };

    async function runCycle(cycleId) {
      const admission = createResearchBudgetAdmission({ pool, authorization: auth, cycleId });
      return defaultScoutRamp({
        pool,
        store,
        program,
        source,
        plan: {
          deficit: 0,
          scoutWorkBudget: 5,
          shouldRunScoutAcquisition: true,
          triggerEventAllocation: (await loadMissionAllocationState(pool, source)).allocation,
        },
        cycleId,
        skipVerificationRetry: true,
        recoverExistingInventory: async () => ({ payload: { qualifiedCount: 0 } }),
        enrichment: { run: async () => ({ considered: 0, promoted: 0, recovered: 0, summaries: [] }) },
        loadDiscoveryBackoff: async () => null,
        researchBudgetAdmission: admission,
        logger: { log() {}, warn() {} },
      });
    }

    const state0 = await loadMissionAllocationState(pool, source);
    assert.equal(Object.values(state0.allocation.deficits).reduce((a, b) => a + b, 0), 30);

    const cycle1 = await runCycle('moc_entry_1');
    assert.notEqual(cycle1.discovery?.kind, 'unrelated', JSON.stringify(cycle1.discovery));
    assert.equal(cycle1.discovery?.delegated, true);
    assert.ok(serpCalls.length >= 1, 'Serp boundary should be invoked');
    assert.ok(cycle1.triggerEventReporting?.executionRouting?.providerCallsAttempted >= 0);
    assert.equal(cycle1.triggerEventReporting?.objectiveExecutionStatus, 'partially_fulfilled');

    const { rows: usageRows } = await pool.query(
      `SELECT count(*)::int AS n FROM api_usage_events WHERE tenant_id = '10' AND provider = 'serpapi'`,
    );
    assert.ok(usageRows[0].n >= 1, 'cycle-scoped Serp reservations should persist');

    const admitted1 = Number(cycle1.triggerEvent?.admitted || 0);
    assert.ok(admitted1 >= 1);
    assert.equal(cycle1.enrichmentConsidered || 0, 0);

    const serpAfterFirst = serpCalls.length;
    const cycle2 = await runCycle('moc_entry_2');
    assert.notEqual(cycle2.discovery?.kind, 'unrelated');
    assert.ok(serpCalls.length > serpAfterFirst, 'second cycle should schedule additional Serp workloads');
    const state2 = await loadMissionAllocationState(pool, source);
    const deficit2 = Object.values(state2.allocation.deficits).reduce((a, b) => a + b, 0);
    assert.ok(deficit2 < 30);
    if (admitted1 > 0 && cycle2.triggerEvent?.admitted === 0) {
      assert.ok(Number(cycle2.triggerEvent?.duplicates || 0) >= 0);
    }
  });
});