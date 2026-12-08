'use strict';

require('./helpers/denyExternalProviders.cjs');
const test = require('node:test');
const assert = require('node:assert/strict');

const LEGACY_SOURCE = {
  id: 'mission_anchor_weekend_20261003_approved_market',
  client_id: 10,
  objective: 'Anchor acquisition',
  payload: {
    structuredMission: {
      market: { eligibleSubsegments: ['managed_facilities', 'restaurant_foh'] },
      geography: {
        cities: ['Manchester', 'Bedford', 'Londonderry', 'Hooksett', 'Auburn', 'Goffstown', 'Nashua', 'Merrimack'],
      },
    },
  },
};

function triggerMissionSource() {
  const { triggerEventSuccessorMission } = require('../services/anchorTriggerEventMissionRevision');
  const mission = triggerEventSuccessorMission(LEGACY_SOURCE);
  return { id: mission.id, payload: mission };
}

test('A: mission integrity — predecessor unchanged, lineage, idempotency shape', () => {
  const before = JSON.stringify(LEGACY_SOURCE);
  const { triggerEventSuccessorMission, buildTargetingStrategy } = require('../services/anchorTriggerEventMissionRevision');
  const mission = triggerEventSuccessorMission(LEGACY_SOURCE);
  assert.equal(JSON.stringify(LEGACY_SOURCE), before);
  assert.equal(mission.predecessorMissionId, LEGACY_SOURCE.id);
  assert.equal(mission.structuredMission.immutable, true);
  assert.equal(mission.structuredMission.targetingStrategy.specId, 'ANCHOR-ACQ-TARGET-002');
  assert.equal(triggerEventSuccessorMission(LEGACY_SOURCE).id, mission.id);
  const strategy = buildTargetingStrategy();
  assert.deepEqual(Object.values(strategy.triggerCategoryAllocation).reduce((a, b) => a + b, 0), 30);
  assert.equal(mission.outboundEligible, undefined);
  assert.notEqual(String(mission.tenantId), '13');
});

test('B: executable targeting — research objectives and discovery plan', () => {
  const source = triggerMissionSource();
  const { resolveMissionResearchObjectives } = require('../services/anchorTriggerEventResearchObjectives');
  const { buildAcquisitionSearchDefinition } = require('../packages/max/scoutAcquisition/SearchDefinition');
  const { createGovernmentProcurementAdapter } = require('../services/anchorGovernmentProcurementDiscovery');
  const triggerEventResearch = resolveMissionResearchObjectives(source);
  assert.ok(triggerEventResearch?.objectives?.length >= 5);
  const hasProcurement = triggerEventResearch.objectives
    .some(o => (o.discoveryChannels || []).includes('government_procurement'));
  assert.equal(hasProcurement, true);
  const definition = buildAcquisitionSearchDefinition({
    authorizedTenantId: '10',
    tenantId: '10',
    businessContext: { serviceGeography: 'Greater Manchester NH', commercialCapability: 'commercial_cleaning' },
    targetContext: {
      geography: 'Greater Manchester NH',
      cities: source.payload.structuredMission.geography.cities,
      segments: source.payload.structuredMission.market.eligibleSubsegments,
      missionBound: true,
      triggerEventResearch,
    },
  });
  assert.ok(definition.triggerEventResearch);
  assert.equal(createGovernmentProcurementAdapter().sourceType, 'government_procurement');
  const { classifyExcludedSegment } = require('../services/anchorTriggerEventQualification');
  assert.equal(classifyExcludedSegment('realtor'), true);
  const { qualifyTriggerEventCandidate } = require('../services/anchorTriggerEventQualification');
  const targeting = source.payload.structuredMission.targetingStrategy;
  const oot = qualifyTriggerEventCandidate({
    name: 'Far Away Co',
    location: 'Boston, MA',
    vertical: 'manufacturer',
    primaryTriggerCategory: 'opening_or_expansion',
    evidenceUrl: 'https://example.test',
    evidenceSummary: 'Expansion',
  }, { targeting, missionCities: targeting.geography.cities });
  assert.equal(oot.qualified, false);
});

test('C: allocation integrity — 30 unique, caps, shortfalls', () => {
  const targeting = triggerMissionSource().payload.structuredMission.targetingStrategy;
  const { reconcileQualifiedBatch } = require('../services/anchorTriggerEventAllocation');
  const base = (id, cat) => ({
    organizationKey: `org-${id}`,
    primaryTriggerCategory: cat,
  });
  const rows = [];
  for (let i = 0; i < 8; i++) rows.push(base(`p${i}`, 'active_purchasing_or_renewal'));
  for (let i = 0; i < 7; i++) rows.push(base(`o${i}`, 'opening_or_expansion'));
  for (let i = 0; i < 5; i++) rows.push(base(`r${i}`, 'regulatory_or_compliance'));
  for (let i = 0; i < 5; i++) rows.push(base(`c${i}`, 'construction_turnover_or_occupancy'));
  for (let i = 0; i < 5; i++) rows.push(base(`h${i}`, 'hiring_shortage'));
  const full = reconcileQualifiedBatch(rows, targeting);
  assert.equal(full.accepted.length, 30);
  assert.equal(full.allocation.complete, true);
  assert.ok(full.allocation.hiringShortageShare < 0.2 + 1e-9);
  const dup = reconcileQualifiedBatch([...rows, base('p0', 'active_purchasing_or_renewal')], targeting);
  assert.ok(dup.rejected.some(r => r.reason === 'duplicate'));
  const partial = reconcileQualifiedBatch(rows.slice(0, 10), targeting);
  assert.equal(partial.allocation.complete, false);
  assert.ok(Object.keys(partial.allocation.deficits).length > 0);
});

test('D: evidence integrity', () => {
  const { qualifiesActivePurchasing, evidenceRecord } = require('../services/anchorTriggerEventQualification');
  assert.equal(qualifiesActivePurchasing({ opportunityStatus: 'expired', evidenceSummary: 'RFP' }).qualified, false);
  const { observeTriggerEvent } = require('../services/anchorTriggerEventObservation');
  assert.equal(observeTriggerEvent('job posting only', 'hiring_shortage'), null);
  const rec = evidenceRecord({ name: 'Acme', eventDate: null, evidenceSummary: 'observed fact', derivedConclusions: ['inferred need'] });
  assert.equal(rec.eventDate, null);
  assert.ok(rec.observedFacts.length || rec.evidenceSummary);
});

test('E: execution safety flags in revision payload', () => {
  const mission = triggerMissionSource().payload;
  assert.notEqual(mission.researchOnly, true);
  assert.equal(mission.structuredMission.targetingStrategy.relationshipPipelinePreserved, true);
});

test('G: production cycle facade and objectives from persisted allocation shape', () => {
  const source = triggerMissionSource();
  const cycle = require('../services/anchorTriggerEventCycle');
  assert.equal(typeof cycle.processTriggerEventResearchCycle, 'function');
  assert.equal(typeof cycle.buildMaxTriggerEventReporting, 'function');
  assert.equal(typeof cycle.loadMissionAllocationState, 'function');
  const partial = {
    qualifiedByCategory: {
      active_purchasing_or_renewal: 3,
      opening_or_expansion: 2,
      regulatory_or_compliance: 2,
      construction_turnover_or_occupancy: 2,
      hiring_shortage: 1,
    },
    deficits: {
      active_purchasing_or_renewal: 5,
      opening_or_expansion: 5,
      regulatory_or_compliance: 3,
      construction_turnover_or_occupancy: 3,
      hiring_shortage: 4,
    },
  };
  const { resolveMissionResearchObjectives } = require('../services/anchorTriggerEventResearchObjectives');
  const mid = resolveMissionResearchObjectives(source, partial);
  const remainingSum = mid.objectives
    .filter(o => o.remainingCount != null)
    .reduce((a, o) => a + o.remainingCount, 0);
  assert.equal(remainingSum, 20);
  assert.ok(mid.objectives.some(o => o.triggerCategory === 'hiring_shortage' && o.remainingCount === 4));
});

test('H: execution boundaries — tenant 13, shadow, activate envelope', () => {
  const { TENANT_ID } = require('../services/anchorTriggerEventMissionRevision');
  assert.equal(TENANT_ID, '10');
  const mission = triggerMissionSource().payload;
  assert.equal(mission.outboundEligible, undefined);
  const activate = require('../scripts/activateAnchorTriggerEventTargetingMission.js');
  assert.match(String(activate.activateProgram), /capacityApply/);
  const fs = require('node:fs');
  const loopSrc = fs.readFileSync(require.resolve('../services/maxOutboundControlLoop.js'), 'utf8');
  assert.doesNotMatch(loopSrc, /ANCHOR_GOVERNED_OUTBOUND_ENABLED\s*=\s*['']?true/);
  assert.ok(loopSrc.includes('processTriggerEventResearchCycle'));
  const storeSrc = fs.readFileSync(require.resolve('../services/anchorTriggerEventAllocationStore.js'), 'utf8');
  assert.ok(storeSrc.includes('outboundDisabled: true'));
  const capacitySrc = fs.readFileSync(require.resolve('../scripts/activateAnchorInventoryCapacityMission.js'), 'utf8');
  assert.ok(/envelope|drain/i.test(capacitySrc));
});

test('I: live procurement path is opt-in; production default emits no fixtures', async () => {
  const { createGovernmentProcurementAdapter } = require('../services/anchorGovernmentProcurementDiscovery');
  const adapter = createGovernmentProcurementAdapter({ mode: 'fixture' });
  assert.equal(adapter.sourceType, 'government_procurement');
  const prev = process.env.ANCHOR_PROCUREMENT_LIVE_SEARCH;
  process.env.ANCHOR_PROCUREMENT_LIVE_SEARCH = 'false';
  const productionDefault = createGovernmentProcurementAdapter();
  const emptyLane = await productionDefault.discover({ tenantId: '10', geography: { cities: ['Manchester'] } });
  assert.equal(emptyLane.candidates.length, 0);
  if (prev === undefined) delete process.env.ANCHOR_PROCUREMENT_LIVE_SEARCH;
  else process.env.ANCHOR_PROCUREMENT_LIVE_SEARCH = prev;
});

test('F: end-to-end fixture reconciliation and read-back', () => {
  const source = triggerMissionSource();
  const { fixtureDiscover } = require('../services/anchorGovernmentProcurementDiscovery');
  const { buildTargetingOperationalReadModel } = require('../services/anchorTriggerEventReconciliation');
  const { qualifyTriggerEventCandidate } = require('../services/anchorTriggerEventQualification');
  const targeting = source.payload.structuredMission.targetingStrategy;
  const { fixtureEventDate } = require('./helpers/triggerEventFixturePages');
  const procurement = fixtureDiscover({ tenantId: '10', geography: { cities: targeting.geography.cities } }, {
    fixtures: [{
      solicitationId: 'NH-JAN-ACCEPTANCE',
      issuingOrganization: 'Manchester School District',
      title: 'Custodial services RFP',
      placeOfPerformance: 'Manchester, NH',
      submissionDeadline: fixtureEventDate('active_purchasing_or_renewal'),
      status: 'open',
      statusAuthority: 'verified',
      officialUrl: 'https://example.test/manchester-custodial-rfp',
    }],
  });
  const qualified = procurement
    .filter(c => c.triggerEvidence?.opportunityStatus === 'open')
    .map(c => {
      const q = qualifyTriggerEventCandidate(c, { targeting, missionRevisionId: source.id });
      return q.qualified ? q : null;
    })
    .filter(Boolean);
  const report = buildTargetingOperationalReadModel(source, procurement, { researchOnly: true });
  assert.equal(report.outboundDisabled, true);
  assert.equal(report.targetingStrategyVersion, targeting.version);
  assert.ok(report.governmentProcurementDiscovered >= 1);
  assert.ok(qualified.length >= 1);
});