'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');

test('cycle budget estimate exceeds single Places page', () => {
  const { estimateCanonicalMaxOutboundControlCycle } = require('../services/anchorTriggerEventCycleBudgetEstimate');
  const off = estimateCanonicalMaxOutboundControlCycle({ liveProcurementEnabled: false });
  assert.ok(off.upperBoundCounts.placesPlaceDetailsCalls > 0);
  assert.ok(off.upperBoundCounts.enrichmentProspectsConsidered > 5);
  assert.equal(off.upperBoundCounts.procurementSerpQueries, 0);
  const on = estimateCanonicalMaxOutboundControlCycle({ liveProcurementEnabled: true });
  assert.ok(on.upperBoundCounts.procurementSerpQueries > 0);
  assert.ok(on.upperBoundUsdEstimate.totalKnownCeilingUsd > on.upperBoundUsdEstimate.places);
});