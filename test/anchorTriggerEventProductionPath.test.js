'use strict';

require('./helpers/denyExternalProviders.cjs');
const test = require('node:test');
const assert = require('node:assert/strict');

const { TRIGGER_CATEGORIES } = require('../config/anchorTriggerEventTargeting');

const { fixtureFetchPage, pageHtmlForCategory } = require('./helpers/triggerEventFixturePages');

const FIXTURE_HITS = [
  {
    triggerCategory: TRIGGER_CATEGORIES.opening_or_expansion,
    city: 'Manchester',
    title: 'Acme Manufacturing - new location expansion in Manchester',
    link: 'https://news.example.test/acme-expansion',
    snippet: 'Acme Manufacturing announced a new location expansion and ribbon cutting.',
  },
  {
    triggerCategory: TRIGGER_CATEGORIES.regulatory_or_compliance,
    city: 'Bedford',
    title: 'Bedford Medical Center sanitation inspection order',
    link: 'https://health.example.test/bedford-inspection',
    snippet: 'State sanitation inspection identified compliance remediation requirements.',
  },
  {
    triggerCategory: TRIGGER_CATEGORIES.construction_turnover_or_occupancy,
    city: 'Nashua',
    title: 'Warehouse tenant improvement permit filed',
    link: 'https://permits.example.test/nashua-ti',
    snippet: 'Commercial renovation permit for occupancy build-out approved.',
  },
  {
    triggerCategory: TRIGGER_CATEGORIES.hiring_shortage,
    city: 'Hooksett',
    title: 'Regional hospital staffing shortage unfilled custodial roles',
    link: 'https://jobs.example.test/hooksett-shortage',
    snippet: 'Hospital reports staffing shortage with unfilled custodial vacancies.',
  },
  {
    triggerCategory: TRIGGER_CATEGORIES.active_purchasing_or_renewal,
    city: 'Londonderry',
    title: 'School district custodial services RFP posted',
    link: 'https://procure.example.test/londonderry-rfp',
    snippet: 'Custodial services solicitation RFP open for bids.',
  },
  {
    triggerCategory: TRIGGER_CATEGORIES.opening_or_expansion,
    city: 'Manchester',
    title: 'Generic commercial cleaning for offices',
    link: 'https://vendor.example.test/cleaning',
    snippet: 'We provide commercial cleaning and janitorial services.',
  },
];

function missionSource() {
  const { triggerEventSuccessorMission } = require('../services/anchorTriggerEventMissionRevision');
  const mission = triggerEventSuccessorMission({
    id: 'mission_anchor_weekend_20261003_approved_market',
    client_id: 10,
    objective: 'Anchor',
    payload: {
      structuredMission: {
        geography: { cities: ['Manchester', 'Bedford', 'Nashua', 'Hooksett', 'Londonderry'] },
        market: { eligibleSubsegments: ['managed_facilities', 'restaurant_foh'] },
      },
    },
  });
  return {
    id: mission.id,
    client_id: 10,
    payload: {
      structuredMission: mission.structuredMission,
      predecessorMissionId: mission.predecessorMissionId,
    },
  };
}

test('Max scout delegation uses trigger category deficits as controlling objective', () => {
  const { _test: { scoutInput } } = require('../services/maxOutboundControlLoop');
  const source = missionSource();
  const plan = {
    deficit: 0,
    scoutWorkBudget: 0,
    shouldRunScoutAcquisition: true,
    triggerEventAllocation: {
      complete: false,
      deficits: { opening_or_expansion: 3, hiring_shortage: 2 },
      qualifiedTotal: 25,
    },
  };
  const input = scoutInput({ tenant_id: '10' }, source, plan, { tenantId: '10' });
  assert.equal(input.workflow, 'trigger_event_research');
  assert.equal(input.inventoryDeficit, 5);
  assert.deepEqual(input.targetContext.triggerEventResearch.objectives.map(row => row.remainingCount), [3, 2]);
  assert.match(input.objective, /category deficits/i);
  assert.match(input.reason, /outbound inventory deficits do not gate/i);
});

test('discovery plan materializes Serp workloads from triggerEventResearch objectives', () => {
  const { resolveMissionResearchObjectives } = require('../services/anchorTriggerEventResearchObjectives');
  const { buildAcquisitionSearchDefinition } = require('../packages/max/scoutAcquisition/SearchDefinition');
  const { buildDiscoveryPlan } = require('../packages/scout/coverage/DiscoveryCoverageEngine');
  const { defaultDiscoveryAdapters } = require('../packages/max/scoutAcquisition/DiscoveryAdapters');
  const source = missionSource();
  const objectives = resolveMissionResearchObjectives(source);
  const sd = buildAcquisitionSearchDefinition({
    tenantId: '10',
    authorizedTenantId: '10',
    businessContext: { serviceGeography: 'Greater Manchester NH', commercialCapability: 'commercial_cleaning' },
    targetContext: {
      geography: 'Greater Manchester NH',
      cities: source.payload.structuredMission.geography.cities,
      segments: ['managed_facilities', 'restaurant_foh'],
      businessType: 'managed_facilities',
      missionBound: true,
      triggerEventResearch: objectives,
    },
  });
  const adapters = defaultDiscoveryAdapters({ searchDefinition: sd, triggerEventResearch: objectives });
  // Procurement lane live: every non-purchasing category is researched; public-web purchasing
  // is deferred regardless (authoritative notice verification is separate work, #1264).
  const live = buildDiscoveryPlan(sd, { adapters, procurementLive: true });
  const liveCategories = new Set(live.workloads.filter((w) => w.source === 'trigger_event_public_web')
    .map((w) => w.triggerCategory));
  for (const cat of Object.values(TRIGGER_CATEGORIES)) {
    if (cat === TRIGGER_CATEGORIES.active_purchasing_or_renewal) assert.ok(!liveCategories.has(cat));
    else assert.ok(liveCategories.has(cat), `missing serp workload for ${cat}`);
  }
  // Procurement lane off: purchasing cannot qualify through public web, so it takes
  // no research capacity, while every other category stays scheduled and the
  // purchasing objective (deficit) is preserved untouched.
  const plan = buildDiscoveryPlan(sd, { adapters, procurementLive: false });
  const serpLoads = plan.workloads.filter((w) => w.source === 'trigger_event_public_web');
  assert.ok(serpLoads.length >= 4, 'expected serp workloads per remaining category');
  const categories = new Set(serpLoads.map((w) => w.triggerCategory));
  for (const cat of Object.values(TRIGGER_CATEGORIES)) {
    if (cat === TRIGGER_CATEGORIES.active_purchasing_or_renewal) assert.ok(!categories.has(cat), 'purchasing deferred');
    else assert.ok(categories.has(cat), `missing serp workload for ${cat}`);
  }
  assert.ok(plan.serpScheduling.purchasingPublicWebDeferred >= 1);
  assert.equal(objectives.objectives.find((o) => o.triggerCategory === TRIGGER_CATEGORIES.active_purchasing_or_renewal).remainingCount, 8);
});

test('provider Serp responses undergo investigation and produce qualified trigger candidates', async () => {
  const { createTriggerEventPublicWebAdapter } = require('../services/anchorTriggerEventPublicWebDiscovery');
  const { qualifyTriggerEventCandidate } = require('../services/anchorTriggerEventQualification');
  const adapter = createTriggerEventPublicWebAdapter({
    mode: 'fixture',
    fixtures: FIXTURE_HITS,
    fetchPage: fixtureFetchPage(FIXTURE_HITS),
  });
  const targeting = missionSource().payload.structuredMission.targetingStrategy;
  const categories = new Set();
  for (const hit of FIXTURE_HITS) {
    const report = await adapter.discover({
      tenantId: '10',
      _coverageWorkload: { triggerCategory: hit.triggerCategory, city: hit.city, queryHint: 'test' },
    });
    for (const c of report.candidates || []) {
      const q = qualifyTriggerEventCandidate(c, { targeting, missionCities: targeting.geography.cities });
      if (q.qualified) categories.add(q.primaryTriggerCategory);
    }
  }
  assert.equal(categories.has(TRIGGER_CATEGORIES.opening_or_expansion), true);
  assert.equal(categories.has(TRIGGER_CATEGORIES.regulatory_or_compliance), true);
  assert.equal(categories.has(TRIGGER_CATEGORIES.construction_turnover_or_occupancy), true);
  assert.equal(categories.has(TRIGGER_CATEGORIES.hiring_shortage), true);
  assert.equal(categories.has(TRIGGER_CATEGORIES.active_purchasing_or_renewal), true,
    'open RFP on source page should qualify when procurement text is on retrieved page');
});

test('mocked Serp boundary drives queries from deficits and feeds allocation buffer', async () => {
  const { buildSerpQuery, discoverTriggerEventSerpWorkload } = require('../services/anchorTriggerEventPublicWebDiscovery');
  const { planCycleAdmissions } = require('../services/anchorTriggerEventAllocationLedger');
  const queries = [];
  const searchFn = async ({ query, operation }) => {
    queries.push({ query, operation });
    if (/new facility|expansion/i.test(query)) {
      return {
        organicResults: [{
          title: 'Plant Co new location expansion Manchester NH',
          link: 'https://news.example.test/plant-expansion',
          snippet: 'Plant Co announced new location expansion with ribbon cutting.',
        }],
      };
    }
    return { organicResults: [] };
  };
  const workload = {
    triggerCategory: TRIGGER_CATEGORIES.opening_or_expansion,
    city: 'Manchester',
    queryHint: 'new facility',
  };
  const serpQueryText = buildSerpQuery(workload, { geography: { state: 'NH' } });
  assert.match(serpQueryText, /new facility Manchester/i);
  const pageHtml = pageHtmlForCategory(workload.triggerCategory, 'Plant Co');
  const fetchPage = async (url) => ({
    ok: true, status: 200, url, text: pageHtml,
  });
  const { candidates } = await discoverTriggerEventSerpWorkload({
    tenantId: '10',
    geography: { state: 'NH' },
    _coverageWorkload: workload,
  }, { searchFn, fetchPage });
  assert.equal(queries.length, 1);
  assert.equal(queries[0].operation, 'trigger_event_serp_query');
  assert.equal(candidates.length, 1);
  const targeting = missionSource().payload.structuredMission.targetingStrategy;
  const { qualifyTriggerEventCandidate } = require('../services/anchorTriggerEventQualification');
  assert.equal(candidates.length, 1, 'expected one investigated candidate from mocked Serp');
  const q = qualifyTriggerEventCandidate(candidates[0], { targeting, missionCities: targeting.geography.cities });
  assert.equal(q.qualified, true, q.reason || 'qualification failed');
  const qualified = [q];
  const plan = planCycleAdmissions({
    deliveredRows: [],
    inventoryRows: [],
    newQualifiedRows: qualified,
    targeting,
  });
  assert.ok(plan.admitted.length >= 1);
});

test('Serp scheduling caps at eight queries and rotates across category deficits', () => {
  const { scheduleTriggerSerpWorkloads } = require('../services/anchorTriggerEventResearchScheduling');
  const workloads = [];
  for (const cat of Object.values(TRIGGER_CATEGORIES)) {
    for (let i = 0; i < 4; i += 1) {
      workloads.push({
        source: 'trigger_event_public_web',
        triggerCategory: cat,
        city: ['Manchester', 'Bedford', 'Nashua', 'Hooksett'][i],
        queryHint: `hint-${i}`,
      });
    }
  }
  const { workloads: scheduled, scheduling } = scheduleTriggerSerpWorkloads(workloads, {
    serpQueryBudget: 8,
    cycleKey: 'cycle-1',
    allocation: {
      deficits: Object.fromEntries(Object.values(TRIGGER_CATEGORIES).map((c) => [c, 5])),
    },
  });
  const serp = scheduled.filter((w) => w.source === 'trigger_event_public_web');
  assert.equal(serp.length, 8);
  assert.equal(scheduling.serpDeferred, workloads.length - 8);
  assert.ok(scheduling.categoriesRepresented.length >= 3, 'anti-starvation: multiple categories in one cycle');
  const noDeficit = scheduleTriggerSerpWorkloads(workloads, {
    serpQueryBudget: 8,
    allocation: { deficits: { [TRIGGER_CATEGORIES.opening_or_expansion]: 0 } },
  });
  const opening = noDeficit.workloads.filter((w) => w.triggerCategory === TRIGGER_CATEGORIES.opening_or_expansion);
  assert.equal(opening.length, 0);
});