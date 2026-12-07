'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const { buildTargetingStrategy } = require('../services/anchorTriggerEventMissionRevision');
const { planCycleAdmissions } = require('../services/anchorTriggerEventAllocationLedger');
const { qualifyTriggerEventCandidate } = require('../services/anchorTriggerEventQualification');

const CYCLES = [
  { active_purchasing_or_renewal: 3, opening_or_expansion: 2, regulatory_or_compliance: 2, construction_turnover_or_occupancy: 2, hiring_shortage: 1 },
  { active_purchasing_or_renewal: 3, opening_or_expansion: 3, regulatory_or_compliance: 2, construction_turnover_or_occupancy: 2, hiring_shortage: 2 },
  { active_purchasing_or_renewal: 2, opening_or_expansion: 2, regulatory_or_compliance: 1, construction_turnover_or_occupancy: 1, hiring_shortage: 2 },
];
const TOTALS = [10, 22, 30];

function mk(id, category) {
  const base = {
    name: `Org ${id}`,
    organizationKey: `org-${id}`,
    location: 'Manchester, NH',
    vertical: category === 'hiring_shortage' ? 'school' : 'manufacturer',
    primaryTriggerCategory: category,
    evidenceUrl: `https://example.test/${id}`,
  };
  if (category === 'active_purchasing_or_renewal') {
    return {
      ...base,
      evidenceSummary: 'Janitorial RFP solicitation open for vendor proposals',
      opportunityStatus: 'open',
    };
  }
  if (category === 'hiring_shortage') {
    return {
      ...base,
      evidenceSummary: 'Custodial staffing vacancy with unfilled janitorial roles',
      observedFacts: ['staffing gap', 'vacancy'],
    };
  }
  return { ...base, evidenceSummary: `Verified ${category} facility signal` };
}

function cycleCandidates(plan, startId, targeting) {
  const rows = [];
  let id = startId;
  for (const [category, count] of Object.entries(plan)) {
    for (let i = 0; i < count; i += 1) {
      const c = mk(id++, category);
      const q = qualifyTriggerEventCandidate(c, { targeting, missionCities: targeting.geography.cities });
      assert.equal(q.qualified, true);
      rows.push(q);
    }
  }
  return rows;
}

test('mission allocation ledger matches three-cycle acceptance table', () => {
  const targeting = buildTargetingStrategy();
  let delivered = [];
  let inventory = [];
  let nextId = 1;
  const summaries = [];
  for (let i = 0; i < CYCLES.length; i += 1) {
    const plan = planCycleAdmissions({
      deliveredRows: delivered,
      inventoryRows: inventory,
      newQualifiedRows: cycleCandidates(CYCLES[i], nextId, targeting),
      targeting,
    });
    nextId += TOTALS[i] - (i ? TOTALS[i - 1] : 0);
    delivered = plan.delivered;
    inventory = plan.inventoryPending;
    summaries.push(plan.snapshot);
    assert.equal(plan.snapshot.qualifiedTotal, TOTALS[i]);
  }
  assert.equal(summaries[2].qualifiedByCategory.active_purchasing_or_renewal, 8);
  assert.equal(summaries[2].qualifiedByCategory.opening_or_expansion, 7);
  assert.equal(summaries[2].qualifiedByCategory.regulatory_or_compliance, 5);
  assert.equal(summaries[2].qualifiedByCategory.construction_turnover_or_occupancy, 5);
  assert.equal(summaries[2].qualifiedByCategory.hiring_shortage, 5);
  assert.equal(summaries[2].complete, true);
  assert.ok(summaries[2].hiringShortageShare < 0.2 + 1e-9);
});

test('duplicate candidates in a cycle are not double-delivered', () => {
  const targeting = buildTargetingStrategy();
  const row = qualifyTriggerEventCandidate(mk(1, 'opening_or_expansion'), {
    targeting,
    missionCities: targeting.geography.cities,
  });
  const plan = planCycleAdmissions({
    deliveredRows: [],
    inventoryRows: [],
    newQualifiedRows: [row, row],
    targeting,
  });
  assert.equal(plan.admitted.length, 1);
  assert.equal(plan.duplicates.length, 1);
});