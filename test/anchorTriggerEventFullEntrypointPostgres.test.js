'use strict';

/**
 * Canonical production control entrypoint: runBoundedMaxOutboundControl → runMaxOutboundControlLoop.
 * Network boundary mocks: Serp (axios) and public page fetch only.
 */
require('./helpers/denyExternalProviders.cjs');

const fs = require('node:fs');
const path = require('node:path');
const test = require('node:test');
const assert = require('node:assert/strict');
const axios = require('axios');
const { Pool } = require('pg');
const { startDisposablePostgres } = require('./helpers/disposablePostgres');
const { TRIGGER_CATEGORIES } = require('../config/anchorTriggerEventTargeting');
const { pageHtmlForCategory } = require('./helpers/triggerEventFixturePages');
const { triggerEventSuccessorMission } = require('../services/anchorTriggerEventMissionRevision');
const { loadMissionAllocationState } = require('../services/anchorTriggerEventAllocationStore');
const { targetingStrategyHash } = require('../packages/acquisition-mission/AnchorTriggerEventTargeting');
const { hash, missionScope } = require('../packages/acquisition-mission/DailyOutboundPolicy');
const { resetControlDispatchForTests, runBoundedMaxOutboundControl } = require('../services/governedOutboundControlDispatch');
const { buildDiscoveryPlan } = require('../packages/scout/coverage/DiscoveryCoverageEngine');
const { buildAcquisitionSearchDefinition } = require('../packages/max/scoutAcquisition/SearchDefinition');
const { defaultDiscoveryAdapters } = require('../packages/max/scoutAcquisition/DiscoveryAdapters');
const { resolveMissionResearchObjectives } = require('../services/anchorTriggerEventResearchObjectives');

const TESTED_ENTRYPOINT = 'runBoundedMaxOutboundControl→runMaxOutboundControlLoop→defaultScoutRamp→runAcquisitionIntelligenceLoop';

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

function controlOptions(pool) {
  return {
    available: true,
    discovered: 0,
    fit: 0,
    admittedToEnrichment: 0,
    pendingEnrichment: 0,
    unresolvedEnrichment: 0,
    promotedVerified: 0,
    permanentlyRejected: 0,
  };
}

function infrastructureStub() {
  return {
    cap: 0,
    snapshot: { sentToday: 0 },
    operating: {
      planningDailyCapacity: 0,
      authorizationLimitedCapacity: 0,
      dispatchCapacityNow: 0,
      scheduleLimitedCapacity: 0,
      dispatchDayAllowed: false,
      governor: 'proceed',
    },
    assessed: { governor: { outcome: 'proceed' }, health: { score: 80 } },
    totalAttempted: 0,
  };
}

async function withHarness(t, fn) {
  let pg;
  try {
    pg = await startDisposablePostgres('anchor-te-entry-');
  } catch (error) {
    t.skip(`disposable postgres unavailable: ${error.message.split('\n')[0]}`);
    return;
  }
  const pool = new Pool({ connectionString: pg.connectionString, max: 8 });
  const envKeys = [
    'SCOUT_DURABLE_CANDIDATES_ENABLED',
    'SCOUT_ANCHOR_DISCOVERY_MEMORY_ENABLED',
    'ANCHOR_RESEARCH_PROVIDERS_PAUSED',
    'ANCHOR_GOVERNED_OUTBOUND_ENABLED',
    'SERPAPI_KEY',
    'DATABASE_URL',
    'DATABASE_SSL',
  ];
  const previous = Object.fromEntries(envKeys.map((k) => [k, process.env[k]]));
  Object.assign(process.env, {
    SCOUT_DURABLE_CANDIDATES_ENABLED: 'true',
    SCOUT_ANCHOR_DISCOVERY_MEMORY_ENABLED: 'true',
    ANCHOR_RESEARCH_PROVIDERS_PAUSED: '',
    ANCHOR_GOVERNED_OUTBOUND_ENABLED: 'false',
    SERPAPI_KEY: 'synthetic-serp-key',
    DATABASE_URL: pg.connectionString,
    DATABASE_SSL: 'false',
  });
  resetControlDispatchForTests();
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
  await pool.query(`
    CREATE TABLE IF NOT EXISTS scout_unenriched(
      id serial PRIMARY KEY, client_id int, company text, website_url text, domain text,
      vertical text, location text, source text, enrichment_attempts int, last_attempt_at timestamptz, notes text);
    CREATE TABLE IF NOT EXISTS acquisition_outbound_events(
      id text PRIMARY KEY, tenant_id text, event_type text, payload jsonb, created_at timestamptz DEFAULT now());
    CREATE TABLE IF NOT EXISTS acquisition_missions(
      id text PRIMARY KEY, tenant_id text, client_id int, stage text, status text, objective text,
      target_segment text, payload jsonb, created_at timestamptz, updated_at timestamptz);
    CREATE TABLE IF NOT EXISTS acquisition_outbound_programs(
      id text PRIMARY KEY, tenant_id text, source_mission_id text, mode text, policy jsonb,
      policy_hash text, scope_hash text, authorized_by text, authorized_at timestamptz DEFAULT now());
    CREATE UNIQUE INDEX IF NOT EXISTS acquisition_outbound_one_program
      ON acquisition_outbound_programs(tenant_id) WHERE mode <> 'revoked';
  INSERT INTO api_spend_policies (provider, paused, updated_by) VALUES ('serpapi', false, 'test')
    ON CONFLICT (provider) DO UPDATE SET paused = false`);
  await fn(pool);
}

test('canonical control entrypoint: two-cycle trigger objective with Serp, allocation, and guards', { timeout: 240000 }, async (t) => {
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
    const targetingHash = targetingStrategyHash(mission.structuredMission.targetingStrategy);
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
    const policy = {
      tenantId: '10',
      dailyCap: 0,
      spacingMinutes: 60,
      startHour: 9,
      endHour: 17,
      timeZone: 'America/New_York',
    };
    const programId = `program-${mission.id}`;
    await pool.query(
      `INSERT INTO acquisition_outbound_programs (id, tenant_id, source_mission_id, mode, policy, policy_hash, scope_hash, authorized_by)
       VALUES ($1, '10', $2, 'active', $3::jsonb, $4, $5, 'synthetic-test')`,
      [programId, mission.id, JSON.stringify(policy), hash(policy), hash(missionScope(mission))],
    );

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
    const { scoutSearchFingerprint } = require('../services/maxOutboundControlLoop');
    const source = { id: mission.id, payload: mission };
    const fingerprint = scoutSearchFingerprint({ tenant_id: '10', source_mission_id: mission.id }, source);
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

    const inventory = { clean: [], excluded: [], scope: {}, exclusionCounts: {} };
    const sharedOpts = {
      pool,
      tenantId: '10',
      execute: true,
      logger: { log() {}, warn() {} },
      inventory,
      inventoryAfter: inventory,
      timestamps: {},
      funnel: controlOptions(pool),
      infrastructure: infrastructureStub(),
      refillAoBooks: async () => ({ assigned: [] }),
    };

    const state0 = await loadMissionAllocationState(pool, source);
    assert.equal(Object.values(state0.allocation.deficits).reduce((a, b) => a + b, 0), 30);

    const cycle1 = await runBoundedMaxOutboundControl(sharedOpts);
    assert.ok(cycle1.programId, 'control loop should complete without halt');
    assert.ok(!cycle1.halted, cycle1.halted || 'unexpected halt');
    assert.ok(cycle1.scout, 'expected scout ramp from control loop');
    assert.notEqual(cycle1.scout.discovery?.kind, 'unrelated', JSON.stringify(cycle1.scout.discovery));
    assert.equal(cycle1.scout.discovery?.delegated, true);
    assert.ok(serpCalls.length >= 1, `${TESTED_ENTRYPOINT}: Serp boundary must be invoked`);
    assert.equal(cycle1.scout.enrichmentConsidered || 0, 0);

    const routing1 = cycle1.scout.triggerEventReporting?.executionRouting;
    assert.equal(routing1?.objectiveExecutionFailed, false);
    assert.equal(routing1?.requestedWorkflow, 'trigger_event_research');

    const { rows: usageRows } = await pool.query(
      `SELECT count(*)::int AS n, count(DISTINCT usage->>'cycleId')::int AS cycles
       FROM api_usage_events WHERE tenant_id = 10 AND provider = 'serpapi'`,
    );
    assert.ok(usageRows[0].n >= 1, 'cycle-scoped Serp reservations');
    assert.ok(usageRows[0].cycles >= 1);

    const { rows: delivered } = await pool.query(
      `SELECT count(*)::int AS n FROM anchor_trigger_event_records
       WHERE mission_id = $1 AND record_kind = 'delivered'`,
      [mission.id],
    );
    const admitted1 = Number(cycle1.scout.triggerEvent?.admitted || 0);
    assert.ok(admitted1 >= 1);
    assert.ok(delivered[0].n >= 1, 'durable delivered allocation rows');

    const serpAfterFirst = serpCalls.length;
    const qualifiedBefore = delivered[0].n;

    const cycle2 = await runBoundedMaxOutboundControl({
      ...sharedOpts,
      inventoryAfter: {
        clean: [],
        excluded: [],
        scope: {},
        exclusionCounts: {},
      },
    });
    assert.notEqual(cycle2.scout.discovery?.kind, 'unrelated');
    assert.ok(serpCalls.length > serpAfterFirst, 'cycle 2 should consume updated deficits with more Serp queries');

    const state2 = await loadMissionAllocationState(pool, source);
    const deficit2 = Object.values(state2.allocation.deficits).reduce((a, b) => a + b, 0);
    assert.ok(deficit2 < 30);

    const { rows: delivered2 } = await pool.query(
      `SELECT count(*)::int AS n FROM anchor_trigger_event_records
       WHERE mission_id = $1 AND record_kind = 'delivered'`,
      [mission.id],
    );
    assert.ok(delivered2[0].n >= qualifiedBefore);
    assert.ok(delivered2[0].n <= admitted1 + Number(cycle2.scout.triggerEvent?.admitted || 0) + 5);

    const completedCat = Object.entries(state2.allocation.deficits).find(([, v]) => v === 0);
    if (completedCat) {
      const objectives = resolveMissionResearchObjectives(source, state2.allocation);
      const sd = buildAcquisitionSearchDefinition({
        tenantId: '10',
        targetContext: {
          geography: 'Greater Manchester NH',
          cities: mission.structuredMission.geography.cities,
          segments: ['managed_facilities'],
          triggerEventResearch: objectives,
        },
      });
      const plan = buildDiscoveryPlan(sd, {
        adapters: defaultDiscoveryAdapters({ searchDefinition: sd, triggerEventResearch: objectives }),
        triggerEventAllocation: state2.allocation,
        serpQueryBudget: 8,
        cycleKey: 'cycle-verify',
      });
      const forDone = plan.workloads.filter(
        (w) => w.triggerCategory === completedCat[0] && w.source === 'trigger_event_public_web',
      );
      assert.equal(forDone.length, 0, 'completed category must not schedule Serp workloads');
    }

    const { rows: hunterRows } = await pool.query(
      `SELECT count(*)::int AS n FROM api_usage_events WHERE tenant_id = 10 AND provider IN ('hunter','prospeo','bouncer')`,
    );
    assert.equal(hunterRows[0].n, 0);
    assert.equal(
      require('../services/governedOutboundContext').governedOutboundEnabledForTenant('10'),
      false,
    );
  });
});