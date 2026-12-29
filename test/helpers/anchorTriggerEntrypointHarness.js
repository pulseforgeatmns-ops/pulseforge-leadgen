'use strict';

/**
 * Shared harness for canonical Max→Scout trigger-research entrypoint tests on
 * disposable PostgreSQL. Only network boundaries are mocked (axios.get serves
 * SerpAPI and public source pages); every other transport is denied.
 */
require('./denyExternalProviders.cjs');

const fs = require('node:fs');
const path = require('node:path');
const assert = require('node:assert/strict');
const axios = require('axios');
const { Pool } = require('pg');
const { startDisposablePostgres } = require('./disposablePostgres');
const { triggerEventSuccessorMission } = require('../../services/anchorTriggerEventMissionRevision');
const { loadMissionAllocationState } = require('../../services/anchorTriggerEventAllocationStore');
const { targetingStrategyHash } = require('../../packages/acquisition-mission/AnchorTriggerEventTargeting');
const { hash, missionScope } = require('../../packages/acquisition-mission/DailyOutboundPolicy');
const { resetControlDispatchForTests } = require('../../services/governedOutboundControlDispatch');
const { resolveMissionResearchObjectives } = require('../../services/anchorTriggerEventResearchObjectives');
const { pageHtmlForCategory } = require('./triggerEventFixturePages');

const SERP_QUERIES_PER_CYCLE = 8;
const MIGRATIONS = [
  '2026-09-18-anchor-daily-outbound.sql',
  '2026-10-14-api-usage-control.sql',
  '2026-12-07-serpapi-api-spend-provider.sql',
  '2026-10-17-scout-query-checkpoints.sql',
  '2026-10-19-scout-query-pages.sql',
  '2026-10-19-scout-candidate-tickets.sql',
  '2026-10-19-scout-query-coverage-epochs.sql',
  '2026-10-27-scout-tenant-search-memory.sql',
  '2026-12-07-anchor-trigger-event-allocation.sql',
  '2026-08-27-canonical-execute-outbound.sql',
  '2026-10-28-scout-research-only-grants.sql',
  '2026-12-02-anchor-acquisition-candidate-decisions.sql',
];
const ENV_KEYS = [
  'SCOUT_DURABLE_CANDIDATES_ENABLED', 'SCOUT_ANCHOR_DISCOVERY_MEMORY_ENABLED', 'ANCHOR_RESEARCH_PROVIDERS_PAUSED',
  'ANCHOR_GOVERNED_OUTBOUND_ENABLED', 'ANCHOR_GOVERNED_PREPARATION_ENABLED', 'ANCHOR_MAX_OUTBOUND_CONTROL_ENABLED',
  'GOVERNED_OUTBOUND_DURABLE_SCHEDULING_ENABLED', 'SERPAPI_KEY', 'DATABASE_URL', 'DATABASE_SSL',
];

// Production-shaped Emmett snapshot: planning capacity exists (so an inventory
// deficit makes Max run acquisition) but sending is off, so nothing is dispatchable.
function infrastructureStub() {
  return {
    cap: 5,
    snapshot: { sentToday: 0 },
    operating: {
      planningDailyCapacity: 5,
      authorizationLimitedCapacity: 5,
      recommendedSafeDailyCapacity: 5,
      dispatchCapacityNow: 0,
      scheduleLimitedCapacity: 5,
      dispatchDayAllowed: false,
      governor: 'proceed',
    },
    assessed: { governor: { outcome: 'proceed' }, health: { score: 80 } },
    totalAttempted: 0,
  };
}

async function startHarness(t) {
  // Never skip: the required CI job provides PostgreSQL and a missing server is a failure.
  const pg = await startDisposablePostgres('anchor-te-entry-');
  const pool = new Pool({ connectionString: pg.connectionString, max: 8 });
  const previous = Object.fromEntries(ENV_KEYS.map((k) => [k, process.env[k]]));
  Object.assign(process.env, {
    SCOUT_DURABLE_CANDIDATES_ENABLED: 'true',
    SCOUT_ANCHOR_DISCOVERY_MEMORY_ENABLED: 'true',
    ANCHOR_RESEARCH_PROVIDERS_PAUSED: '',
    ANCHOR_GOVERNED_OUTBOUND_ENABLED: 'false',
    ANCHOR_GOVERNED_PREPARATION_ENABLED: 'false',
    ANCHOR_MAX_OUTBOUND_CONTROL_ENABLED: 'true',
    GOVERNED_OUTBOUND_DURABLE_SCHEDULING_ENABLED: 'false',
    SERPAPI_KEY: 'synthetic-serp-key',
    DATABASE_URL: pg.connectionString,
    DATABASE_SSL: 'false',
  });
  resetControlDispatchForTests();
  t.after(async () => {
    for (const key of ENV_KEYS) {
      if (previous[key] === undefined) delete process.env[key];
      else process.env[key] = previous[key];
    }
    // The app's shared pool (db.js) connects to this disposable server once any service loads it; close
    // it BEFORE the server stops, or its idle clients receive "terminating connection" after the test
    // ended and surface as an uncaught exception. Only touched if it was actually loaded.
    const shared = require.cache[require.resolve('../../db')];
    if (shared?.exports?.end) {
      shared.exports.on('error', () => {});
      await shared.exports.end().catch(() => {});
    }
    pool.on('error', () => {});
    await pool.end().catch(() => {});
    await pg.stop().catch(() => {});
  });

  // Synthetic CRM tables (columns Scout's CRM ownership reads), then the real
  // governed-outbound, spend, Scout memory/ticket and trigger allocation migrations.
  await pool.query(`
    CREATE TABLE acquisition_missions(
      id text PRIMARY KEY, tenant_id text, client_id int, stage text, status text, objective text,
      target_segment text, payload jsonb, created_at timestamptz DEFAULT now(), updated_at timestamptz DEFAULT now());
    CREATE TABLE clients(id int PRIMARY KEY, active boolean DEFAULT true, name text);
    INSERT INTO clients(id, name) VALUES (10, 'Anchor (synthetic)');
    CREATE TABLE companies(
      id text PRIMARY KEY DEFAULT gen_random_uuid()::text, client_id int, name text, domain text, website text,
      industry text, location text, icp_score int, created_at timestamptz DEFAULT now());
    CREATE TABLE prospects(
      id text PRIMARY KEY DEFAULT gen_random_uuid()::text, client_id int, company_id text, email text,
      do_not_contact boolean DEFAULT false, is_synthetic boolean DEFAULT false, ao_outreach_review_required boolean,
      email_verified boolean, email_status text, enrichment_provenance jsonb, acquisition_metadata jsonb,
      contact_classification text, assigned_ao_id int, last_contacted_at timestamptz, vertical text,
      service_area_match text, icp_score int, status text, created_at timestamptz DEFAULT now(), updated_at timestamptz,
      closer_id int, last_reply_at timestamptz, source text, source_type text, source_ref text, import_metadata jsonb,
      operational_status text, setter_status text, closer_status text, setter_visible boolean, name text, first_name text,
      last_name text, job_title text, phone text, linkedin_url text, notes text);
    CREATE TABLE touchpoints(id text PRIMARY KEY DEFAULT gen_random_uuid()::text, client_id int, prospect_id text,
      action_type text, channel text, content_summary text, outcome text, created_at timestamptz DEFAULT now());
    CREATE TABLE ao_prospect_tasks(id text PRIMARY KEY DEFAULT gen_random_uuid()::text, client_id int, prospect_id text);
    CREATE TABLE ao_leads(id text PRIMARY KEY DEFAULT gen_random_uuid()::text, client_id int, crm_prospect_id text,
      business_name text, website text, domain text, assigned_ao_id int, status text, created_at timestamptz DEFAULT now());
    CREATE TABLE ao_contacts(id text PRIMARY KEY DEFAULT gen_random_uuid()::text, lead_id text, email text);
    CREATE TABLE agent_actions(id serial PRIMARY KEY, created_by text, action_type text, title text, description text,
      payload jsonb, status text, client_id int, created_at timestamptz DEFAULT now());
    CREATE TABLE anchor_email_quarantines(tenant_id text,item_id text);
    CREATE TABLE scout_unenriched(
      id serial PRIMARY KEY, client_id int, company text, website_url text, domain text,
      vertical text, location text, source text, enrichment_attempts int, last_attempt_at timestamptz, notes text);`);
  for (const file of MIGRATIONS) {
    await pool.query(fs.readFileSync(path.join(__dirname, '..', '..', 'migrations', file), 'utf8'));
  }
  await pool.query(`INSERT INTO api_spend_policies (provider, paused, updated_by) VALUES ('serpapi', false, 'test')
    ON CONFLICT (provider) DO UPDATE SET paused = false`);
  return pool;
}

async function installMission(pool, { serpQueries = SERP_QUERIES_PER_CYCLE, omitSerpQueries = false, limits = null } = {}) {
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
  mission.structuredMission.triggerEventResearchBudget = {
    authorized: true,
    targetingHash: targetingStrategyHash(mission.structuredMission.targetingStrategy),
    deferContactEnrichment: true,
    limits: limits || {
      cycleUsd: 2,
      ...(omitSerpQueries ? {} : { serpQueries }),
      google_places: { text_search: 0, place_details: 0 },
      contactEnrichment: { hunter: 0, prospeo: 0, bouncer: 0 },
    },
  };
  await pool.query(
    `INSERT INTO acquisition_missions (id, tenant_id, client_id, stage, status, objective, target_segment, payload)
     VALUES ($1, '10', 10, 'discover', 'active', $2, 'managed_facilities', $3::jsonb)`,
    [mission.id, mission.objective, JSON.stringify(mission)],
  );
  const policy = { tenantId: '10', dailyCap: 5, spacingMinutes: 60, startHour: 9, endHour: 17, timeZone: 'America/New_York' };
  await pool.query(
    `INSERT INTO acquisition_outbound_programs (id, tenant_id, source_mission_id, mode, policy, policy_hash, scope_hash, authorized_by)
     VALUES ($1, '10', $2, 'active', $3::jsonb, $4, $5, 'synthetic-test')`,
    [`program-${mission.id}`, mission.id, JSON.stringify(policy), hash(policy), hash(missionScope(mission))],
  );
  return { mission, source: { id: mission.id, payload: mission } };
}

// Pre-existing legacy Places backlog: five fetched candidates already transferred
// into durable candidate tickets for this mission's search fingerprint.
async function seedLegacyBacklog(pool, mission) {
  const { PLAN_VERSION } = require('../../services/scoutQueryCheckpoints');
  const { createCandidateTicketStore } = require('../../services/scoutCandidateTickets');
  const { scoutSearchFingerprint, _test: { loadSource } } = require('../../services/maxOutboundControlLoop');
  // Same fingerprint the control loop derives from the persisted program and mission.
  const { rows: [program] } = await pool.query("SELECT * FROM acquisition_outbound_programs WHERE tenant_id='10'");
  const fingerprint = scoutSearchFingerprint(program, await loadSource(pool, program, '10'));
  const candidates = Array.from({ length: 5 }, (_, i) => ({
    placeId: `legacy-backlog-${i}`,
    companyName: `Legacy Backlog Co ${i}`,
    website: `https://legacy-backlog-${i}.example`,
    address: `${200+i} Ash Street, Manchester, NH 03101`,
    industry: 'law_firm',
    discoveryQuery: 'legacy backlog',
  }));
  await pool.query(
    `INSERT INTO scout_query_checkpoints(tenant_id, search_fingerprint, query_key, plan_version, state, candidates)
     VALUES ('10', $1, 'legacy-backlog-q', $2, 'fetched', $3::jsonb)`,
    [fingerprint, PLAN_VERSION, JSON.stringify(candidates)],
  );
  await createCandidateTicketStore({ pool, tenantId: '10', fingerprint }).transferQuery('legacy-backlog-q');
}

/**
 * Network-boundary mock for SerpAPI and public source pages (both via axios.get).
 * hitsFor(category, query) returns the organic results for one Serp query.
 */
async function installNetworkBoundary(t, pool, source, hitsFor, { servePages = true } = {}) {
  const { allocation } = await loadMissionAllocationState(pool, source);
  const hintToCategory = [];
  for (const row of resolveMissionResearchObjectives(source, allocation).objectives) {
    for (const hint of row.queryHints || []) hintToCategory.push([hint.toLowerCase(), row.triggerCategory]);
  }
  const serpCalls = [];
  const pageFetches = [];
  const pages = new Map();
  const original = axios.get;
  axios.get = async (url, opts = {}) => {
    if (String(url).includes('serpapi.com')) {
      const query = String(opts.params?.q || '');
      const match = hintToCategory.find(([hint]) => query.toLowerCase().includes(hint));
      const category = match ? match[1] : null;
      serpCalls.push({ query, category });
      const hits = category ? hitsFor(category, query) : [];
      if (servePages) for (const hit of hits) pages.set(hit.link, hit.pageHtml || pageHtmlForCategory(category, hit.title));
      return { status: 200, data: { organic_results: hits.map(({ title, link, snippet }) => ({ title, link, snippet })) } };
    }
    pageFetches.push(url);
    if (pages.has(url)) return { status: 200, data: pages.get(url), request: { res: { responseURL: url } } };
    return { status: 404, data: '', request: { res: { responseURL: url } } };
  };
  t.after(() => { axios.get = original; });
  return { serpCalls, pageFetches };
}

function controlOptions(pool) {
  const inventory = { clean: [], excluded: [], scope: {}, exclusionCounts: {} };
  return {
    pool,
    tenantId: '10',
    execute: true,
    logger: { log() {}, warn() {} },
    inventory,
    inventoryAfter: inventory,
    timestamps: {},
    funnel: { available: true, discovered: 0, fit: 0, admittedToEnrichment: 0, pendingEnrichment: 0,
      unresolvedEnrichment: 0, promotedVerified: 0, permanentlyRejected: 0 },
    infrastructure: infrastructureStub(),
    refillAoBooks: async () => ({ assigned: [] }),
    runPreparationRefill: async () => assert.fail('outbound preparation must stay disabled'),
  };
}

async function serpUsage(pool, missionId) {
  const { rows } = await pool.query(
    `SELECT usage->>'cycleId' AS cycle, status, usage->>'budgetScope' AS scope, operation, coalesce(estimated_usd, reserved_usd)::float AS usd
       FROM api_usage_events WHERE tenant_id = 10 AND provider = 'serpapi' AND mission_id = $1`, [missionId]);
  return rows;
}

async function triggerRecords(pool, missionId) {
  const { rows } = await pool.query(
    `SELECT record_kind, organization_key, primary_trigger_category, cycle_id, evidence, provenance
       FROM anchor_trigger_event_records WHERE mission_id = $1 AND invalidated_at IS NULL`, [missionId]);
  return rows;
}

module.exports = {
  SERP_QUERIES_PER_CYCLE, startHarness, installMission, seedLegacyBacklog,
  installNetworkBoundary, controlOptions, serpUsage, triggerRecords, infrastructureStub,
};
