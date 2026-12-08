'use strict';

/** SPEC-SCOUT-P0-PROCUREMENT-001 — the procurement sub-cap inside the shared Serp slots (offline). */
const test = require('node:test');
const assert = require('node:assert/strict');
const { scheduleTriggerSerpWorkloads } = require('../services/anchorTriggerEventResearchScheduling');
const { normalizeLimits } = require('../services/anchorTriggerEventResearchBudget');
const { TRIGGER_CATEGORIES: C } = require('../config/anchorTriggerEventTargeting');
const { PROCUREMENT_SERP_SUBCAP } = require('../config/anchorProcurementAuthority');

const web = (category, hint) => ({ id: `${category}|${hint}`, city: 'Manchester NH', source: 'trigger_event_public_web', triggerCategory: category, queryHint: hint });
const procurement = { id: 'p', city: 'Manchester NH', source: 'government_procurement', triggerCategory: C.active_purchasing_or_renewal };
const workloads = [
  web(C.active_purchasing_or_renewal, 'bid'), web(C.active_purchasing_or_renewal, 'rfp'),
  web(C.opening_or_expansion, 'opened'), web(C.opening_or_expansion, 'expansion'),
  web(C.regulatory_or_compliance, 'cited'), web(C.construction_turnover_or_occupancy, 'occupancy'),
  web(C.hiring_shortage, 'vacancies'), web(C.hiring_shortage, 'shortage'),
  procurement,
];

test('the procurement sub-cap defaults to two inside the shared eight and never exceeds it', () => {
  assert.equal(PROCUREMENT_SERP_SUBCAP, 2);
  assert.equal(normalizeLimits({ serpQueries: 8 }).procurementSerpQueries, 2);
  assert.equal(normalizeLimits({ serpQueries: 8, procurementSerpQueries: 1 }).procurementSerpQueries, 1);
  assert.equal(normalizeLimits({}).serpQueries, 8);
});

test('a live procurement workload occupies its sub-cap slots; total slots never exceed the shared budget', () => {
  const out = scheduleTriggerSerpWorkloads(workloads, { serpQueryBudget: 8, procurementLive: true, procurementQueryWeight: 2 });
  const procurementScheduled = out.workloads.filter(w => w.source === 'government_procurement');
  assert.equal(procurementScheduled.length, 1, 'the only path to active purchasing is scheduled');
  assert.equal(out.scheduling.serpSlotsUsed, 8);
  assert.equal(out.scheduling.serpScheduled, 7);
  assert.equal(out.scheduling.publicWebPurchasingDeferred, 2, 'public-web purchasing can never qualify, so it takes no slot');
  assert.ok(!out.workloads.some(w => w.source === 'trigger_event_public_web' && w.triggerCategory === C.active_purchasing_or_renewal));
});

test('a procurement workload that does not fit the remaining slots is deferred, not run over budget', () => {
  const out = scheduleTriggerSerpWorkloads([procurement, ...workloads.slice(2, 4)], { serpQueryBudget: 2, procurementLive: true, procurementQueryWeight: 2 });
  assert.equal(out.scheduling.serpSlotsUsed <= 2, true);
});

test('public-web purchasing is deferred whether the lane is off, unstated or live; only the procurement lane is lane-gated', () => {
  const off = scheduleTriggerSerpWorkloads(workloads, { serpQueryBudget: 8, procurementLive: false });
  assert.equal(off.scheduling.publicWebPurchasingDeferred, 2, 'public-web purchasing never qualifies, so never takes a slot');
  assert.equal(off.workloads.filter(w => w.source === 'government_procurement').length, 0);
  const unstated = scheduleTriggerSerpWorkloads(workloads, { serpQueryBudget: 8 });
  assert.equal(unstated.scheduling.publicWebPurchasingDeferred, 2);
  assert.ok(!unstated.workloads.some(w => w.source === 'trigger_event_public_web' && w.triggerCategory === C.active_purchasing_or_renewal));
});
