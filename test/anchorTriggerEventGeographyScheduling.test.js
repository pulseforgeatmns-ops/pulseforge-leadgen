'use strict';

/**
 * ANCHOR-ACQ-TARGET-002 — authorized eight-city geography in trigger-event
 * discovery: the planner receives every mission city, scheduled Serp workloads
 * stay inside the territory, coverage rotates across cycles from durable
 * search history, and the per-cycle Serp ceiling and deficit priority hold.
 */
const test = require('node:test');
const assert = require('node:assert/strict');
const { SERVICE_CITIES } = require('../config/anchorTriggerEventTargeting');
const { normalizeTargetContext } = require('../packages/max/specialistDelegation/Types');
const { buildBoundedScoutContext } = require('../packages/max/scoutAcquisition/BoundedContext');
const { buildAcquisitionSearchDefinition } = require('../packages/max/scoutAcquisition/SearchDefinition');
const { buildDiscoveryPlan } = require('../packages/scout/coverage/DiscoveryCoverageEngine');
const { scheduleTriggerSerpWorkloads, cityKey } = require('../services/anchorTriggerEventResearchScheduling');
const { SOURCE_TYPES } = require('../packages/max/scoutAcquisition/Types');

const CITIES = ['Manchester', 'Bedford', 'Londonderry', 'Hooksett', 'Auburn', 'Goffstown', 'Nashua', 'Merrimack'];
const SERP = 8;

function objectiveWith(remaining = { opening_or_expansion: 7, hiring_shortage: 5, regulatory_or_compliance: 5 }, searched = []) {
  return {
    specId: 'ANCHOR-ACQ-TARGET-002',
    batchSize: 30,
    budgetLimits: { serpQueries: SERP, cycleUsd: 2 },
    discoveryLanes: { publicBusinessData: true },
    objectives: Object.entries(remaining).map(([triggerCategory, remainingCount]) => ({
      triggerCategory, targetCount: remainingCount, remainingCount,
      discoveryChannels: ['public_business_data'],
      queryHints: [`${triggerCategory} hint a`, `${triggerCategory} hint b`],
    })),
    geographyCoverage: { authorizedCities: CITIES.slice(), searched },
  };
}

// The control loop's real Scout input shape (scoutInput → targetContext).
function triggerTarget(trigger) {
  return {
    geography: CITIES.map((c) => c.toLowerCase()).join(', '),
    geographyScope: null,
    cities: CITIES.slice(),
    missionBound: true,
    segments: ['managed_facilities'],
    businessType: 'commercial_cleaning',
    triggerEventResearch: trigger,
  };
}

function planFor(trigger) {
  const bounded = buildBoundedScoutContext({
    tenantId: '10',
    businessContext: { serviceGeography: triggerTarget(trigger).geography, commercialCapability: 'commercial_cleaning' },
    targetContext: triggerTarget(trigger),
  });
  const delegated = normalizeTargetContext(bounded.targetContext);
  const searchDefinition = buildAcquisitionSearchDefinition({ tenantId: '10', targetContext: delegated, businessContext: bounded.businessContext });
  return { delegated, searchDefinition, plan: buildDiscoveryPlan(searchDefinition, { enabledSources: [] }) };
}

function serpPicks(plan) {
  return plan.workloads.filter((w) => w.source === SOURCE_TYPES.TRIGGER_EVENT_PUBLIC_WEB);
}

test('the configured authorized territory is the eight mission cities', () => {
  assert.deepEqual([...SERVICE_CITIES].sort(), [...CITIES].sort());
});

test('trigger delegation keeps all eight cities through normalization into the discovery planner', () => {
  const { delegated, searchDefinition, plan } = planFor(objectiveWith());
  assert.deepEqual(delegated.cities, CITIES);
  assert.equal(searchDefinition.geography.explicitCities, true);
  assert.deepEqual(searchDefinition.geography.cities, CITIES);
  assert.deepEqual(plan.cities, CITIES.map((c) => `${c} NH`), 'planner receives every authorized city');
  assert.equal(plan.totals.cities, 8);
});

test('scheduled Serp workloads stay within the territory and the eight-query ceiling', () => {
  const { plan } = planFor(objectiveWith());
  const picks = serpPicks(plan);
  assert.equal(plan.serpScheduling.serpBudget, SERP);
  assert.ok(picks.length <= SERP);
  assert.equal(picks.length, SERP, 'the ceiling is used, not raised');
  const authorized = new Set(CITIES.map(cityKey));
  assert.ok(picks.every((w) => authorized.has(cityKey(w.city))));
  assert.equal(plan.serpScheduling.outOfTerritoryDeferred, 0);
  // Highest deficit first, every outstanding category represented.
  assert.equal(picks[0].triggerCategory, 'opening_or_expansion');
  assert.deepEqual(new Set(plan.serpScheduling.categoriesRepresented),
    new Set(['opening_or_expansion', 'hiring_shortage', 'regulatory_or_compliance']));
  // Within a category the picks cover distinct cities before repeating one.
  for (const category of plan.serpScheduling.categoriesRepresented) {
    const cities = picks.filter((w) => w.triggerCategory === category).map((w) => w.city);
    assert.equal(new Set(cities).size, cities.length, `${category} picks distinct cities`);
  }
});

test('an out-of-territory Serp workload is never scheduled', () => {
  const workloads = [
    { id: 'in', city: 'Nashua NH', source: SOURCE_TYPES.TRIGGER_EVENT_PUBLIC_WEB, triggerCategory: 'hiring_shortage', queryHint: 'h' },
    { id: 'out', city: 'Concord NH', source: SOURCE_TYPES.TRIGGER_EVENT_PUBLIC_WEB, triggerCategory: 'hiring_shortage', queryHint: 'h' },
    { id: 'out2', city: 'Boston MA', source: SOURCE_TYPES.TRIGGER_EVENT_PUBLIC_WEB, triggerCategory: 'hiring_shortage', queryHint: 'h' },
  ];
  const { workloads: out, scheduling } = scheduleTriggerSerpWorkloads(workloads, {
    serpQueryBudget: SERP, triggerEventResearch: objectiveWith({ hiring_shortage: 5 }),
  });
  assert.deepEqual(out.map((w) => w.id), ['in']);
  assert.equal(scheduling.outOfTerritoryDeferred, 2);
  assert.equal(scheduling.serpDeferred, 2);
});

test('coverage progresses across cycles from durable search history within the unchanged ceiling', () => {
  const remaining = { opening_or_expansion: 7, hiring_shortage: 5, regulatory_or_compliance: 5, construction_turnover_or_occupancy: 5 };
  const searched = new Map();
  const perCategory = Object.fromEntries(Object.keys(remaining).map((c) => [c, new Set()]));
  const cycleCities = [];
  for (let cycle = 0; cycle < 8; cycle++) {
    const history = [...searched.entries()].map(([key, count]) => {
      const [triggerCategory, city, queryHint] = key.split('|');
      return { triggerCategory, city, queryHint, count };
    });
    const { plan } = planFor(objectiveWith(remaining, history));
    const picks = serpPicks(plan);
    assert.ok(picks.length <= SERP, `cycle ${cycle + 1} within the Serp ceiling`);
    cycleCities.push(new Set(picks.map((w) => w.city)));
    for (const w of picks) {
      const key = `${w.triggerCategory}|${w.city}|${w.queryHint}`;
      searched.set(key, (searched.get(key) || 0) + 1);
      perCategory[w.triggerCategory].add(w.city);
    }
  }
  // Every category reaches all eight cities within eight cycles (2 picks/category/cycle).
  for (const [category, cities] of Object.entries(perCategory)) {
    assert.equal(cities.size, 8, `${category} covered ${cities.size}/8 cities`);
  }
  // Cycle 2 searches cities cycle 1 did not.
  assert.ok([...cycleCities[1]].some((c) => !cycleCities[0].has(c)), 'cycle 2 advances coverage');
  // Not every city is required in every cycle.
  assert.ok(cycleCities.some((set) => set.size < 8));
});

test('deficit-driven priority is preserved: a completed category gets no workload in any city', () => {
  const { plan } = planFor(objectiveWith({ opening_or_expansion: 7, hiring_shortage: 0 }));
  const picks = serpPicks(plan);
  assert.ok(picks.length >= 1);
  assert.ok(picks.every((w) => w.triggerCategory === 'opening_or_expansion'));
});

test('legacy replenishment context is unchanged: cities are not carried without the trigger objective', () => {
  const legacyInput = { geography: 'manchester, bedford', cities: CITIES.slice(), geographyScope: 'mission', missionBound: true,
    segments: ['managed_facilities'], businessType: 'commercial_cleaning', discoveryGeneration: 2 };
  const out = normalizeTargetContext(legacyInput);
  assert.deepEqual(Object.keys(out).sort(), ['businessType', 'desiredSignals', 'entities', 'geography', 'notes',
    'priorDelegationId', 'priorResultId', 'seedCompanyId', 'segments'].sort(),
  'legacy delegation keys are exactly the pre-existing whitelist');
  assert.equal('cities' in out, false);
  assert.equal('geographyScope' in out, false);
  const searchDefinition = buildAcquisitionSearchDefinition({ tenantId: '10', targetContext: out,
    businessContext: { serviceGeography: legacyInput.geography } });
  const plan = buildDiscoveryPlan(searchDefinition, { enabledSources: [] });
  assert.deepEqual(plan.cities, ['Manchester NH'], 'legacy plan geography unchanged');
});

test('without a geography coverage block the scheduler applies no territory filter (other callers unchanged)', () => {
  const workloads = [
    { id: 'a', city: 'Concord NH', source: SOURCE_TYPES.TRIGGER_EVENT_PUBLIC_WEB, triggerCategory: 'x', queryHint: 'h' },
  ];
  const { workloads: out, scheduling } = scheduleTriggerSerpWorkloads(workloads, { serpQueryBudget: SERP });
  assert.deepEqual(out.map((w) => w.id), ['a']);
  assert.equal(scheduling.authorizedCities, null);
  assert.equal(scheduling.outOfTerritoryDeferred, 0);
});
