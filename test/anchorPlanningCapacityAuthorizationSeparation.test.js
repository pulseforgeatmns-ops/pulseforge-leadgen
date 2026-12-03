'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');

const { assessOperatingCapacity } = require('../packages/emmett-outbound/OperatingCapacity');
const { buildControlPlan } = require('../services/maxOutboundControlLoop');

const POLICY = {
  dailyCap: 1,
  totalCap: 100,
  spacingMinutes: 60,
  startHour: 9,
  endHour: 17,
  timeZone: 'America/New_York',
  weekdays: [1, 2, 3, 4, 5],
  startsAt: '2026-01-01T00:00:00.000Z',
  expiresAt: '2026-12-31T23:59:59.000Z',
};

const ASSESSED = {
  capacity: { recommended: 16, statement: 'Based on today\'s reputation, I recommend 16.' },
  governor: { outcome: 'proceed', halt: false },
  health: { score: 82 },
};

test('production auth cap 1 with Emmett 16 and schedule 8 plans inventory at 8 not 1', () => {
  const preWindow = new Date('2026-09-28T12:51:00.000Z');
  const operating = assessOperatingCapacity({
    assessed: ASSESSED,
    policy: POLICY,
    now: preWindow,
  });
  assert.equal(operating.recommendedSafeDailyCapacity, 16);
  assert.equal(operating.authorizationLimitedCapacity, 1);
  assert.equal(operating.nextEligibleScheduleCapacity, 8);
  assert.equal(operating.dispatchCapacityNow, 0);
  assert.equal(operating.planningDailyCapacity, 8);

  const plan = buildControlPlan({
    operatingCapacity: operating,
    cleanInventory: 1,
    targetDays: 3,
    now: preWindow,
  });
  assert.equal(plan.planningDailyCapacity, 8);
  assert.equal(plan.authorizationLimitedCapacity, 1);
  assert.equal(plan.dispatchCapacityNow, 0);
  assert.equal(plan.targetInventory, 24);
  assert.equal(plan.deficit, 23);
  assert.equal(plan.shouldReplenish, true);
});

test('remaining total send grant does not collapse inventory buffer target', () => {
  const preWindow = new Date('2026-09-28T12:51:00.000Z');
  const plan = buildControlPlan({
    operatingCapacity: {
      recommendedSafeDailyCapacity: 16,
      authorizationLimitedCapacity: 1,
      scheduleLimitedCapacity: 8,
      nextEligibleScheduleCapacity: 8,
      dispatchCapacityNow: 0,
      planningDailyCapacity: 8,
      dispatchableDailyCapacity: 0,
      effectiveDailyCapacity: 1,
      governor: 'proceed',
      healthScore: 82,
    },
    cleanInventory: 1,
    targetDays: 3,
    totalAttempted: 0,
    policy: { dailyCap: 1, totalCap: 1 },
    now: preWindow,
  });
  assert.equal(plan.planningDailyCapacity, 8);
  assert.equal(plan.targetInventory, 24);
  assert.equal(plan.remainingTotalSendAuthorization, 1);
  assert.equal(plan.sendBoundedInventoryTarget, 1);
  assert.equal(plan.deficit, 23);
  assert.equal(plan.shouldReplenish, true);
});

test('legacy planning snapshot collapsed to authorization is upgraded for replenishment', () => {
  const preWindow = new Date('2026-09-28T12:51:00.000Z');
  const plan = buildControlPlan({
    operatingCapacity: {
      recommendedSafeDailyCapacity: 16,
      authorizationLimitedCapacity: 1,
      scheduleLimitedCapacity: 8,
      nextEligibleScheduleCapacity: 8,
      dispatchCapacityNow: 0,
      planningDailyCapacity: 1,
      dispatchableDailyCapacity: 0,
      effectiveDailyCapacity: 1,
      governor: 'proceed',
      healthScore: 82,
    },
    cleanInventory: 1,
    targetDays: 3,
    now: preWindow,
  });
  assert.equal(plan.planningDailyCapacity, 8);
  assert.equal(plan.authorizationLimitedCapacity, 1);
  assert.equal(plan.targetInventory, 24);
  assert.equal(plan.deficit, 23);
  assert.equal(plan.shouldReplenish, true);
  assert.equal(plan.dispatchCapacityNow, 0);
});

test('buildControlPlan matches production path after Emmett + infrastructure operating snapshot', () => {
  const preWindow = new Date('2026-09-28T12:51:00.000Z');
  const operating = assessOperatingCapacity({
    assessed: ASSESSED,
    policy: POLICY,
    now: preWindow,
  });
  const plan = buildControlPlan({
    dailyCap: POLICY.dailyCap,
    emmettCapacity: ASSESSED.capacity.recommended,
    operatingCapacity: operating,
    assessed: ASSESSED,
    sentToday: 0,
    totalAttempted: 99,
    cleanInventory: 1,
    targetDays: 3,
    policy: POLICY,
    now: preWindow,
  });
  assert.equal(plan.planningDailyCapacity, 8);
  assert.equal(plan.targetInventory, 24);
  assert.equal(plan.remainingTotalSendAuthorization, 1);
  assert.equal(plan.deficit, 23);
  assert.equal(plan.shouldReplenish, true);
});