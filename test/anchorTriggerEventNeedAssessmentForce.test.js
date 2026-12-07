'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const {
  assessScoutNeed,
  isTriggerEventResearchRequired,
  isOutboundInventoryReplenishment,
} = require('../packages/max/scoutAcquisition/NeedAssessment');

test('force:true does not delegate unrelated operator chat to Scout', () => {
  const need = assessScoutNeed({
    question: 'Draft a LinkedIn post about customer reviews.',
    force: true,
    existingIntelligence: { sufficient: false },
  });
  assert.equal(need.needed, false);
  assert.equal(need.kind, 'unrelated');
});

test('force:true does not delegate without an authorized mandatory workflow', () => {
  const need = assessScoutNeed({
    question: 'Post a tweet about office plants.',
    workflow: 'ad_hoc_research',
    inventoryDeficit: 12,
    force: true,
    existingIntelligence: { sufficient: false },
  });
  assert.equal(need.needed, false);
  assert.equal(need.kind, 'unrelated');
});

test('trigger_event_research with zero deficit is not mandatory even with force', () => {
  assert.equal(isTriggerEventResearchRequired({
    workflow: 'trigger_event_research',
    inventoryDeficit: 0,
    force: true,
  }), false);
  const need = assessScoutNeed({
    question: 'Max needs Scout to discover trigger events.',
    workflow: 'trigger_event_research',
    inventoryDeficit: 0,
    force: true,
    existingIntelligence: { sufficient: false },
  });
  assert.equal(need.needed, false);
});

test('authorized trigger_event_research deficits mandate discovery without acquisition-shaped chat', () => {
  assert.equal(isTriggerEventResearchRequired({
    workflow: 'trigger_event_research',
    inventoryDeficit: 30,
  }), true);
  const need = assessScoutNeed({
    question: 'Max needs Scout to discover evidence-backed trigger events for remaining category deficits.',
    workflow: 'trigger_event_research',
    inventoryDeficit: 30,
    force: true,
    existingIntelligence: { sufficient: false },
  });
  assert.equal(need.needed, true);
  assert.equal(need.kind, 'investigate');
});

test('outbound_inventory_replenishment remains the only other mandatory workflow', () => {
  assert.equal(isOutboundInventoryReplenishment({
    workflow: 'outbound_inventory_replenishment',
    inventoryDeficit: 3,
  }), true);
  assert.equal(isOutboundInventoryReplenishment({
    workflow: 'trigger_event_research',
    inventoryDeficit: 3,
  }), false);
});