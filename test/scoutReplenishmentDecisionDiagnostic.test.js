'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const { buildControlPlan } = require('../services/maxOutboundControlLoop');
const { buildScoutReplenishmentDecisionDiagnostic } = require('../services/outboundControlDiagnostics');

const ASSESSED = {
  capacity: { recommended: 16 },
  governor: { outcome: 'proceed', halt: false },
  health: { score: 82 },
};

test('inactive outbound grant: zero deficit closes discovery gate while acquisition budget remains', () => {
  const midnightEt = new Date('2026-12-05T14:45:00.000Z');
  const operating = {
    recommendedSafeDailyCapacity: 16,
    authorizationLimitedCapacity: 0,
    planningDailyCapacity: 0,
    dispatchCapacityNow: 0,
    governor: { outcome: 'proceed', halt: false },
  };
  const plan = buildControlPlan({
    operatingCapacity: operating,
    assessed: ASSESSED,
    cleanInventory: 1,
    targetDays: 3,
    policy: { expiresAt: '2026-12-05T04:59:59.000Z' },
    now: midnightEt,
  });
  assert.equal(plan.deficit, 0);
  assert.equal(plan.scoutWorkBudget, 5);
  assert.equal(plan.shouldRunScoutAcquisition, true);

  const decision = buildScoutReplenishmentDecisionDiagnostic({
    plan,
    scoutInvoked: true,
    promoted: 0,
    recoveredExistingCount: 0,
    discoveryPathEntered: false,
    discoveryAttempted: false,
    providerBudgetEligible: true,
    preCycleCleanInventory: 1,
    queueSnapshot: { available: true, total: 2, byBucket: { eligible_now: 0, retry_cooldown: 2, terminal_excluded: 0, attempt_limit_hold: 0, unsupported_vertical: 0, unknown: 0 } },
  });
  assert.equal(decision.inventoryDeficit, 0);
  assert.equal(decision.enrichmentWorkBudget, 5);
  assert.equal(decision.discoveryNeeded, true);
  assert.equal(decision.discoveryRequested, false);
  assert.equal(decision.discoverySkippedReason, 'inventory_deficit_gate_closed');
  assert.equal(decision.deficitGateOpen, false);
});

test('positive deficit opens discovery request when ramp enters discovery path', () => {
  const plan = buildControlPlan({
    operatingCapacity: { planningDailyCapacity: 8, dispatchCapacityNow: 8, authorizationLimitedCapacity: 8, recommendedSafeDailyCapacity: 16, governor: { outcome: 'proceed' } },
    assessed: ASSESSED,
    cleanInventory: 1,
    targetDays: 3,
  });
  const decision = buildScoutReplenishmentDecisionDiagnostic({
    plan,
    scoutInvoked: true,
    promoted: 0,
    discoveryPathEntered: true,
    discoveryAttempted: true,
    discovery: { kind: 'investigated', result: { status: 'completed' } },
    preCycleCleanInventory: 1,
  });
  assert.equal(decision.discoveryRequested, true);
  assert.equal(decision.discoverySkippedReason, 'none');
  assert.equal(decision.selectedWorkKind, 'discovery');
});

test('pre-ramp provider pause is surfaced without implying measured zero inventory', () => {
  const plan = buildControlPlan({
    operatingCapacity: { planningDailyCapacity: 8, dispatchCapacityNow: 8, authorizationLimitedCapacity: 8, recommendedSafeDailyCapacity: 16, governor: { outcome: 'proceed' } },
    assessed: ASSESSED,
    cleanInventory: 1,
    targetDays: 3,
  });
  const decision = buildScoutReplenishmentDecisionDiagnostic({
    plan,
    discoveryBlockedReason: 'anchor_research_provider_paused',
    scoutInvoked: false,
    providerBudgetEligible: false,
    preCycleCleanInventory: 1,
  });
  assert.equal(decision.discoverySkippedReason, 'anchor_research_provider_paused');
  assert.equal(decision.scoutInvoked, undefined);
  assert.equal(decision.discoveryRequested, false);
});