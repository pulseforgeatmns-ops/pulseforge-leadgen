'use strict';

/**
 * ANCHOR-ACQ-TARGET-002 — canonical production control entrypoint on disposable PostgreSQL.
 *
 * runBoundedMaxOutboundControl → runMaxOutboundControlLoop → (trigger budget authorization)
 * → defaultScoutRamp → runAcquisitionIntelligenceLoop → specialistDelegation (normalizeTargetContext)
 * → assessScoutNeed → ScoutAdapter / SearchDefinition / DiscoveryCoverageEngine
 * → trigger_event_public_web (lib/serpapi) → source-page investigation → entity resolution
 * → processTriggerEventResearchCycle (qualification + durable allocation) → reconciliation.
 *
 * Only network boundaries are mocked: axios.get serves SerpAPI and public source pages.
 * Every other transport is denied by denyExternalProviders. This suite never skips:
 * missing PostgreSQL binaries fail it.
 */
require('./helpers/denyExternalProviders.cjs');

const fs = require('node:fs');
const path = require('node:path');
const test = require('node:test');
const assert = require('node:assert/strict');
const axios = require('axios');
const { startDisposablePostgres } = require('./helpers/disposablePostgres');
const { createTrackedPostgresPool, closePostgresFixture } = require('./helpers/closePostgresPool');
const { TRIGGER_CATEGORIES } = require('../config/anchorTriggerEventTargeting');
const productionFixtures = require('./helpers/anchorProductionTriggerFixtures');
const { pageHtmlForCategory } = require('./helpers/triggerEventFixturePages');
const { triggerEventSuccessorMission } = require('../services/anchorTriggerEventMissionRevision');
const { buildAnchorTriggerEventReconciliationReport } = require('../services/anchorTriggerEventReconciliationReport');
const { loadMissionAllocationState } = require('../services/anchorTriggerEventAllocationStore');
const { targetingStrategyHash } = require('../packages/acquisition-mission/AnchorTriggerEventTargeting');
const { hash, missionScope } = require('../packages/acquisition-mission/DailyOutboundPolicy');
const { resetControlDispatchForTests, runBoundedMaxOutboundControl } = require('../services/governedOutboundControlDispatch');
const { resolveMissionResearchObjectives } = require('../services/anchorTriggerEventResearchObjectives');
const { governedOutboundEnabledForTenant, governedOutboundPreparationEnabledForTenant } = require('../services/governedOutboundTenant');

const ENTRYPOINT = 'runBoundedMaxOutboundControl→runMaxOutboundControlLoop';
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
  const pool = createTrackedPostgresPool({ connectionString: pg.connectionString, max: 8 });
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
    // pool.end() can resolve before client sockets close; await their physical closure before
    // stopping the server so no 'terminating connection' error fires after the test ended.
    await closePostgresFixture(pool, pg);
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
    await pool.query(fs.readFileSync(path.join(__dirname, '..', 'migrations', file), 'utf8'));
  }
  await pool.query(`INSERT INTO api_spend_policies (provider, paused, updated_by) VALUES ('serpapi', false, 'test')
    ON CONFLICT (provider) DO UPDATE SET paused = false`);
  return pool;
}

async function installMission(pool, { serpQueries = SERP_QUERIES_PER_CYCLE } = {}) {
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
    limits: {
      cycleUsd: 2,
      serpQueries,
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
  const { PLAN_VERSION } = require('../services/scoutQueryCheckpoints');
  const { createCandidateTicketStore } = require('../services/scoutCandidateTickets');
  const { scoutSearchFingerprint, _test: { loadSource } } = require('../services/maxOutboundControlLoop');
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

function sum(obj) { return Object.values(obj || {}).reduce((a, b) => a + Number(b || 0), 0); }

test(`${ENTRYPOINT}: two consecutive trigger-research cycles fulfil category deficits durably`, { timeout: 240000 }, async (t) => {
  const pool = await startHarness(t);
  const { mission, source } = await installMission(pool);
  await seedLegacyBacklog(pool, mission);

  const names = {
    [TRIGGER_CATEGORIES.opening_or_expansion]: 'Granite Distribution',
    [TRIGGER_CATEGORIES.regulatory_or_compliance]: 'Elm Manufacturing',
    [TRIGGER_CATEGORIES.construction_turnover_or_occupancy]: 'Pine Office Group',
    [TRIGGER_CATEGORIES.active_purchasing_or_renewal]: 'Merrimack School District',
    [TRIGGER_CATEGORIES.hiring_shortage]: 'Brookside School District',
  };
  let cycle = 1;
  function control(category, name, path, city = 'Nashua') {
    return {
      title: `Event notice ${path}`,
      link: `https://entrypoint.test/${path}`,
      snippet: 'new location expansion sanitation compliance renovation occupancy staffing shortage RFP',
      pageHtml: pageHtmlForCategory(category, name, city),
    };
  }
  const hitsFor = (category) => {
    if (cycle === 1) return [
      ...productionFixtures.filter(row => row.category === category),
      control(category, names[category], `${category}-notice`),
    ];
    if (category === TRIGGER_CATEGORIES.opening_or_expansion) return [
      control(category, 'Granite Distribution LLC', 'granite-second-article', 'Bedford'),
      control(category, 'Riverbend Distribution', 'riverbend-expansion', 'Auburn'),
    ];
    if (category === TRIGGER_CATEGORIES.hiring_shortage) return [
      control(category, names[category], 'brookside-second-notice'),
    ];
    // A second credible non-hiring buyer: with purchasing deferred (procurement off)
    // it is what lifts delivered inventory enough to promote the pending hiring record.
    if (category === TRIGGER_CATEGORIES.construction_turnover_or_occupancy) return [
      control(category, 'Cedar Office Partners', 'cedar-occupancy', 'Bedford'),
    ];
    return [];
  };
  const net = await installNetworkBoundary(t, pool, source, hitsFor);

  const state0 = await loadMissionAllocationState(pool, source);
  assert.equal(sum(state0.allocation.deficits), 30, 'mission starts with 30 outstanding trigger-qualified organizations');

  // ---------------- Cycle 1 ----------------
  const cycle1 = await runBoundedMaxOutboundControl(controlOptions(pool));
  assert.ok(cycle1.programId && !cycle1.halted, `control loop must complete: ${cycle1.halted}`);
  assert.equal(cycle1.discoveryBlockedReason, null);
  const scout1 = cycle1.scout;
  assert.ok(scout1, 'Max must run the Scout ramp');

  // Max delegation → NeedAssessment: mandatory trigger research is delegated.
  assert.equal(scout1.discovery.delegated, true, JSON.stringify(scout1.discovery?.need));
  assert.equal(scout1.discovery.need.kind, 'investigate');
  assert.notEqual(scout1.discovery.kind, 'unrelated');

  // Context normalization preserved the structured objective across delegation.
  const delegatedTarget = scout1.discovery.delegation.targetContext;
  assert.ok(delegatedTarget.triggerEventResearch, 'normalizeTargetContext must keep triggerEventResearch');
  assert.equal(delegatedTarget.triggerEventResearch.specId, 'ANCHOR-ACQ-TARGET-002');
  const expectedObjectives = resolveMissionResearchObjectives(source, state0.allocation).objectives;
  assert.deepEqual(
    delegatedTarget.triggerEventResearch.objectives.map((o) => [o.triggerCategory, o.remainingCount]),
    expectedObjectives.map((o) => [o.triggerCategory, o.remainingCount]),
    'delegated objective equals the mission objective computed from durable allocation');
  const searchDefinition = scout1.discovery.result.payload.searchDefinition;
  assert.ok(searchDefinition.triggerEventResearch, 'search definition must carry the trigger objective');

  // Scout workflow resolution scheduled trigger workloads; Serp actually ran.
  const plan1 = scout1.discovery.result.payload.discoveryPlan;
  const triggerWorkloads1 = plan1.workloads.filter((w) => w.source === 'trigger_event_public_web');
  assert.ok(triggerWorkloads1.length >= 5, 'one trigger workload per outstanding category');
  assert.ok(net.serpCalls.length >= 5, 'SerpAPI network boundary must be invoked');
  assert.ok(net.serpCalls.length <= SERP_QUERIES_PER_CYCLE, 'never exceed the authorized Serp queries per cycle');
  const serpCycle1 = net.serpCalls.length;
  const triggerPageFetches = net.pageFetches.filter((u) => u.startsWith('https://entrypoint.test/'));
  assert.ok(triggerPageFetches.length >= 1, 'trigger source pages must be investigated');
  // Every previously invalidated production source is accounted for: either its
  // page was investigated, or the snippet screen stopped it (vendor advertising)
  // before any fetch. Neither admits it.
  const screened = new Map((cycle1.triggerEventExecution?.researchFunnel?.dispositions || [])
    .filter((d) => d.disposition === 'rejected_preliminary').map((d) => [d.url, d.reason]));
  for (const record of productionFixtures) {
    assert.ok(net.pageFetches.includes(record.link) || screened.has(record.link),
      `investigated or screened production source ${record.link}`);
  }

  // Cycle-scoped spend reservations, settled without losing their scope.
  const usage1 = await serpUsage(pool, mission.id);
  assert.equal(usage1.length, serpCycle1, 'one reservation per Serp call');
  assert.ok(usage1.every((r) => r.scope && r.cycle === cycle1.cycleId), 'reservations bound to cycle 1 scope');
  assert.ok(usage1.every((r) => r.status === 'ok'), 'every reservation settled');
  assert.ok(usage1.reduce((n, r) => n + r.usd, 0) > 0);
  assert.ok(usage1.reduce((n, r) => n + r.usd, 0) <= 2);

  // Qualification + durable allocation.
  const te1 = scout1.triggerEvent;
  assert.ok(te1 && !te1.error && !te1.blocked, JSON.stringify(te1));
  // Procurement is off: no purchasing capacity is spent, so three categories deliver.
  assert.equal(te1.admitted, 3);
  const records1 = await triggerRecords(pool, mission.id);
  const delivered1 = records1.filter(row => row.record_kind === 'delivered');
  assert.equal(delivered1.length, 3);
  assert.equal(te1.allocation.qualifiedTotal, delivered1.length);
  assert.equal(te1.allocation.inventoryPending, 1);
  assert.equal(te1.allocation.hiringShortageShare, 0);
  assert.equal(te1.allocation.deficits.hiring_shortage, 5);
  assert.equal(scout1.triggerEventReporting.deliveredQualifiedOrganizations, 3);
  assert.equal(scout1.triggerEventReporting.pendingAllocation, 1);
  assert.equal(sum(te1.allocation.deficits), 27);
  assert.equal(te1.allocation.deficits.active_purchasing_or_renewal, 8, 'purchasing deficit preserved');
  const pending = records1.find(row => row.record_kind === 'inventory_pending');
  assert.equal(pending.organization_key, 'name:brookside school district',
    'one in five would hit the cap exactly and must remain pending');
  assert.deepEqual(delivered1.map(row => row.organization_key).sort(),
    ['name:elm manufacturing', 'name:granite distribution', 'name:pine office group']);
  assert.ok(delivered1.every(row => row.evidence.facilityLocation === 'Nashua, NH'));
  assert.ok(net.serpCalls.some(row => !row.query.includes('Nashua')), 'event geography is independent of query');
  assert.ok(records1.every(row => !productionFixtures.some(fixture => fixture.link === row.evidence?.evidenceUrl)));
  const expansion = delivered1.find(row => row.organization_key === 'name:granite distribution').evidence;
  assert.match(expansion.observedFacts[0], /opened a new warehouse/);
  assert.deepEqual(expansion.derivedConclusions, ['potential_commercial_cleaning_need']);
  assert.equal(expansion.opportunityStatus, '');

  // Execution semantics.
  const routing1 = cycle1.triggerEventExecution;
  assert.equal(routing1, scout1.triggerEventReporting.executionRouting);
  assert.equal(routing1.requestedWorkflow, 'trigger_event_research');
  assert.equal(routing1.objectiveExecutionStatus, 'partially_fulfilled');
  assert.equal(routing1.objectiveExecutionFailed, false);
  assert.equal(routing1.providerCallsAttempted, serpCycle1);
  assert.ok(routing1.scheduledTriggerWorkloads > 0);
  assert.ok(routing1.sourceInvestigations >= te1.admitted);
  assert.equal(routing1.durableObjectiveFulfillment.admitted, te1.admitted);
  assert.equal(routing1.outstandingObjective, 27);
  assert.equal(routing1.legacyEvidenceProgressWithoutObjective, false);

  // Contact enrichment, preparation and sending disabled.
  assert.equal(scout1.enrichmentConsidered || 0, 0);
  assert.equal(cycle1.preparation?.preparedAdded || 0, 0);
  assert.equal(cycle1.sendingEnabled ?? governedOutboundEnabledForTenant('10'), false);

  // ---------------- Cycle 2 ----------------
  cycle = 2;
  const deficitsAfter1 = { ...te1.allocation.deficits };
  const cycle2 = await runBoundedMaxOutboundControl(controlOptions(pool));
  assert.ok(cycle2.programId && !cycle2.halted);
  assert.notEqual(cycle2.cycleId, cycle1.cycleId);
  const scout2 = cycle2.scout;
  assert.equal(scout2.discovery.delegated, true);

  // Cycle 2 consumes the updated deficits.
  const objectives2 = scout2.discovery.delegation.targetContext.triggerEventResearch.objectives;
  const categoryObjectives2 = objectives2.filter((row) => !row.lane);
  assert.deepEqual(
    Object.fromEntries(categoryObjectives2.map((row) => [row.triggerCategory, row.remainingCount])),
    deficitsAfter1,
    'cycle 2 objective is exactly the remaining category deficits');
  const plan2 = scout2.discovery.result.payload.discoveryPlan;
  for (const [category, remaining] of Object.entries(deficitsAfter1)) {
    assert.equal(Number(plan2.serpScheduling.deficits[category] || 0), remaining, `${category} scheduling deficit`);
  }
  const serpCycle2 = net.serpCalls.slice(serpCycle1);
  assert.ok(serpCycle2.length >= 1 && serpCycle2.length <= SERP_QUERIES_PER_CYCLE);
  const usageAll = await serpUsage(pool, mission.id);
  const usage2 = usageAll.filter((r) => r.cycle === cycle2.cycleId);
  assert.ok(usage2.reduce((n, r) => n + r.usd, 0) > 0);
  assert.ok(usage2.reduce((n, r) => n + r.usd, 0) <= 2);
  assert.equal(usage2.length, serpCycle2.length, 'cycle 2 reservations scoped to cycle 2');
  assert.equal(new Set(usageAll.map((r) => r.cycle)).size, 2);

  // Duplicate prevention: the repeated organization is recorded as a duplicate,
  // never delivered twice.
  const te2 = scout2.triggerEvent;
  assert.ok(te2.duplicates >= 1, 'repeated organization detected');
  const records2 = await triggerRecords(pool, mission.id);
  const deliveredKeys = records2.filter(row => row.record_kind === 'delivered').map(row => row.organization_key);
  assert.equal(new Set(deliveredKeys).size, 6);
  assert.equal(deliveredKeys.length, 6);
  assert.equal(te2.admitted, 3, 'two new deliveries and one durable promotion');
  assert.equal(te2.allocation.inventoryPending, 0);
  assert.equal(te2.allocation.hiringShortageShare, 1 / 6);
  assert.equal(te2.allocation.deficits.hiring_shortage, 4);
  assert.equal(scout2.triggerEventReporting.deliveredQualifiedOrganizations, 6);
  assert.ok(records2.some(row => row.record_kind === 'duplicate'
    && row.organization_key === 'name:granite distribution'
    && row.evidence.evidenceUrl.endsWith('/granite-second-article')));
  const promoted = records2.find(row => row.record_kind === 'delivered' && row.organization_key === pending.organization_key);
  assert.equal(promoted.cycle_id, cycle1.cycleId);
  assert.equal(promoted.provenance.promotionCycleId, cycle2.cycleId);

  const state2 = await loadMissionAllocationState(pool, source);
  assert.equal(sum(state2.allocation.deficits), 24);
  assert.equal(cycle2.triggerEventExecution.outstandingObjective, 24);
  assert.equal(cycle2.triggerEventExecution.objectiveExecutionStatus, 'partially_fulfilled');
  assert.equal(cycle2.triggerEventExecution.providerCallsAttempted, serpCycle2.length);

  const scope = { tenantId: '10', missionId: mission.id, targetingHash: state0.targetingStrategyHash };
  const reconciled1 = await buildAnchorTriggerEventReconciliationReport(pool, { ...scope, cycleId: cycle1.cycleId });
  const reconciled2 = await buildAnchorTriggerEventReconciliationReport(pool, { ...scope, cycleId: cycle2.cycleId });
  assert.equal(reconciled1.cycleScopedRows.find(row => row.organization_key === pending.organization_key).record_kind,
    'inventory_pending', 'the reconciliation preserves the first cycle outcome');
  const promotionReceipt = reconciled2.cycleScopedRows.find(row => row.organization_key === pending.organization_key
    && row.promotion_cycle_id === cycle2.cycleId);
  assert.equal(promotionReceipt?.record_kind, 'delivered');
  assert.equal(reconciled2.fulfillment.deliveredQualifiedOrganizations, 6);
  assert.equal(reconciled2.fulfillment.inventoryPendingNotCountedInDelivered, 0);

  // Guards across both cycles.
  const { rows: enrichmentSpend } = await pool.query(
    `SELECT count(*)::int AS n FROM api_usage_events WHERE provider IN ('hunter','prospeo','bouncer','google_places')`);
  assert.equal(enrichmentSpend[0].n, 0, 'no contact enrichment or Places spend');
  const { rows: outbound } = await pool.query('SELECT count(*)::int AS n FROM acquisition_outbound_items');
  assert.equal(outbound[0].n, 0, 'nothing prepared for outbound');
  assert.equal(governedOutboundEnabledForTenant('10'), false);
  assert.equal(governedOutboundPreparationEnabledForTenant('10'), false);
  assert.equal(require('../services/governedOutboundStageScheduler').durableSchedulingEnabled(), false);
});

test(`${ENTRYPOINT}: research blocked by the cycle budget is a failure, not masked by legacy progress`, { timeout: 240000 }, async (t) => {
  const pool = await startHarness(t);
  const { mission, source } = await installMission(pool, { serpQueries: 0 });
  await seedLegacyBacklog(pool, mission);
  const net = await installNetworkBoundary(t, pool, source, () => assert.fail('no Serp call may be made'));

  const result = await runBoundedMaxOutboundControl(controlOptions(pool));
  assert.ok(result.programId && !result.halted);
  assert.equal(net.serpCalls.length, 0);
  const routing = result.triggerEventExecution;
  assert.equal(routing.requestedWorkflow, 'trigger_event_research');
  assert.equal(routing.objectiveExecutionStatus, 'research_blocked', JSON.stringify(routing));
  assert.equal(routing.objectiveExecutionFailed, true);
  assert.equal(routing.objectiveExecuted, false);
  assert.equal(routing.providerCallsAttempted, 0);
  assert.equal(routing.providerCallsBlocked[0].reason, 'anchor_trigger_research_budget_exhausted');
  // The legacy backlog progressed in the same cycle, yet the objective is a failure.
  assert.ok(routing.legacyEvidenceUnits > 0, 'legacy backlog work happened this cycle');
  assert.equal(routing.legacyEvidenceProgressWithoutObjective, true);
  assert.equal((await serpUsage(pool, mission.id)).length, 0, 'no reservation beyond the zero-query budget');
  assert.equal((await triggerRecords(pool, mission.id)).filter((r) => r.record_kind === 'delivered').length, 0);
});

test(`${ENTRYPOINT}: research executed without qualifying evidence is reported as such`, { timeout: 240000 }, async (t) => {
  const pool = await startHarness(t);
  const { mission, source } = await installMission(pool);
  // Serp returns organizations whose source pages are unavailable: research runs,
  // nothing qualifies, and no snippet is accepted as verified evidence.
  const net = await installNetworkBoundary(t, pool, source, (category) => [{
    title: `Unverifiable ${category} Org Manchester`,
    link: `https://unreachable.test/${category}`,
    snippet: 'new location expansion sanitation compliance renovation staffing shortage RFP',
  }], { servePages: false });
  const result = await runBoundedMaxOutboundControl(controlOptions(pool));
  assert.ok(net.serpCalls.length >= 1);
  const routing = result.triggerEventExecution;
  assert.equal(routing.objectiveExecutionStatus, 'executed_no_qualifying_evidence', JSON.stringify(routing));
  assert.equal(routing.objectiveExecutionFailed, false);
  assert.equal(routing.objectiveExecuted, true);
  assert.equal(routing.providerCallsAttempted, net.serpCalls.length);
  assert.equal(routing.durableObjectiveFulfillment.admitted, 0);
  assert.equal((await triggerRecords(pool, mission.id)).filter((r) => r.record_kind === 'delivered').length, 0);
});
