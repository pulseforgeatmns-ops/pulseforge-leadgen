'use strict';

require('./helpers/denyExternalProviders.cjs');
const test = require('node:test');
const assert = require('node:assert/strict');
const { TRIGGER_CATEGORIES } = require('../config/anchorTriggerEventTargeting');
const { pageHtmlForCategory } = require('./helpers/triggerEventFixturePages');

function missionSource() {
  const { triggerEventSuccessorMission } = require('../services/anchorTriggerEventMissionRevision');
  const mission = triggerEventSuccessorMission({
    id: 'mission_predecessor_routing_unit',
    client_id: 10,
    objective: 'Anchor',
    payload: {
      structuredMission: {
        geography: { cities: ['Manchester', 'Bedford', 'Hooksett'] },
        market: { eligibleSubsegments: ['managed_facilities'] },
      },
    },
  });
  return { id: mission.id, payload: mission };
}

test('runAcquisitionIntelligenceLoop delegates trigger_event_research to Serp discovery', async () => {
  const { _test: { scoutInput } } = require('../services/maxOutboundControlLoop');
  const { runAcquisitionIntelligenceLoop } = require('../services/scoutAcquisitionIntelligence');
  const { defaultDiscoveryAdapters } = require('../packages/max/scoutAcquisition/DiscoveryAdapters');
  const { resolveMissionResearchObjectives } = require('../services/anchorTriggerEventResearchObjectives');
  const source = missionSource();
  const plan = {
    deficit: 0,
    scoutWorkBudget: 5,
    shouldRunScoutAcquisition: true,
    triggerEventAllocation: {
      complete: false,
      deficits: Object.fromEntries(Object.values(TRIGGER_CATEGORIES).map((c) => [c, 6])),
    },
  };
  const input = scoutInput({ tenant_id: '10' }, source, plan, { tenantId: '10' });
  const objectives = resolveMissionResearchObjectives(source, plan.triggerEventAllocation);
  const serpCalls = [];
  const searchFn = async ({ query, operation }) => {
    serpCalls.push({ query, operation });
    assert.equal(operation, 'trigger_event_serp_query');
    const category = TRIGGER_CATEGORIES.opening_or_expansion;
    return {
      organicResults: [{
        title: 'Plant expansion Manchester NH',
        link: 'https://routing-unit.test/expansion',
        snippet: 'new location expansion ribbon cutting',
      }],
      _pageHtml: pageHtmlForCategory(category),
    };
  };
  const fetchPage = async (url) => ({
    ok: true,
    status: 200,
    url,
    text: pageHtmlForCategory(TRIGGER_CATEGORIES.opening_or_expansion),
  });
  const discoveryAdapters = defaultDiscoveryAdapters({
    searchFn,
    fetchPage,
    mode: 'live',
    triggerEventResearch: objectives,
  });
  let persistCalls = 0;
  const result = await runAcquisitionIntelligenceLoop(input, {
    tenantId: '10',
    loadCompanies: async () => [],
    discoveryAdapters,
    persistCompanies: async () => {
      persistCalls += 1;
      return { inserted: 0, admission: {} };
    },
    acknowledgeDiscovery: async () => {},
    enablePlaces: false,
  });
  assert.equal(result.delegated, true);
  assert.notEqual(result.kind, 'unrelated');
  assert.equal(result.need?.kind, 'investigate');
  assert.equal(result.need?.needed, true);
});