'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const { buildControlPlan, resolveScoutAcquisitionTarget } = require('../services/maxOutboundControlLoop');
const { buildScoutReplenishmentDecisionDiagnostic } = require('../services/outboundControlDiagnostics');

const ASSESSED = {
  capacity: { recommended: 16 },
  governor: { outcome: 'proceed', halt: false },
  health: { score: 82 },
};

test('zero outbound deficit with scoutWorkBudget opens acquisition gate for discovery', () => {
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
  const target = resolveScoutAcquisitionTarget(plan);
  assert.equal(target, 5);

  const decision = buildScoutReplenishmentDecisionDiagnostic({
    plan,
    scoutAcquisitionTarget: target,
    scoutInvoked: true,
    promoted: 0,
    recoveredExistingCount: 0,
    discoveryPathEntered: true,
    discoveryAttempted: true,
    discovery: { kind: 'investigated', result: { status: 'completed' } },
    providerBudgetEligible: true,
    preCycleCleanInventory: 1,
    queueSnapshot: { available: true, total: 0, byBucket: { eligible_now: 0, retry_cooldown: 0, terminal_excluded: 0, attempt_limit_hold: 0, unsupported_vertical: 0, unknown: 0 } },
  });
  assert.equal(decision.inventoryDeficit, 0);
  assert.equal(decision.enrichmentWorkBudget, 5);
  assert.equal(decision.scoutAcquisitionTarget, 5);
  assert.equal(decision.shouldRunScoutAcquisition, true);
  assert.equal(decision.deficitGateOpen, true);
  assert.equal(decision.discoveryNeeded, true);
  assert.equal(decision.discoveryRequested, true);
  assert.equal(decision.discoverySkippedReason, 'none');
  assert.notEqual(decision.discoverySkippedReason, 'inventory_deficit_gate_closed');
});

test('positive deficit opens discovery request when ramp enters discovery path', () => {
  const plan = buildControlPlan({
    operatingCapacity: { planningDailyCapacity: 8, dispatchCapacityNow: 8, authorizationLimitedCapacity: 8, recommendedSafeDailyCapacity: 16, governor: { outcome: 'proceed' } },
    assessed: ASSESSED,
    cleanInventory: 1,
    targetDays: 3,
  });
  const target = resolveScoutAcquisitionTarget(plan);
  const decision = buildScoutReplenishmentDecisionDiagnostic({
    plan,
    scoutAcquisitionTarget: target,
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
    scoutAcquisitionTarget: resolveScoutAcquisitionTarget(plan),
    discoveryBlockedReason: 'anchor_research_provider_paused',
    scoutInvoked: false,
    providerBudgetEligible: false,
    preCycleCleanInventory: 1,
  });
  assert.equal(decision.discoverySkippedReason, 'anchor_research_provider_paused');
  assert.equal(decision.discoveryRequested, false);
});

test('scout work budget zero does not authorize discovery', () => {
  const plan = {
    deficit: 0,
    scoutWorkBudget: 0,
    shouldRunScoutAcquisition: false,
    targetInventory: 0,
    cleanInventory: 1,
  };
  const decision = buildScoutReplenishmentDecisionDiagnostic({
    plan,
    scoutAcquisitionTarget: 0,
    scoutInvoked: false,
    preCycleCleanInventory: 1,
  });
  assert.equal(decision.discoverySkippedReason, 'scout_acquisition_not_requested');
});

test('discovery backoff active is reported when ramp skips provider discovery', () => {
  const plan = {
    deficit: 0,
    scoutWorkBudget: 5,
    shouldRunScoutAcquisition: true,
    targetInventory: 0,
  };
  const decision = buildScoutReplenishmentDecisionDiagnostic({
    plan,
    scoutAcquisitionTarget: 5,
    scoutInvoked: true,
    promoted: 0,
    discoveryPathEntered: true,
    discoveryAttempted: false,
    discovery: { kind: 'backoff' },
    discoveryBackoff: { retryAt: '2026-12-06T12:00:00.000Z' },
    preCycleCleanInventory: 1,
  });
  assert.equal(decision.discoverySkippedReason, 'discovery_backoff_active');
});