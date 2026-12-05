'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const { assessOperatingCapacity } = require('../packages/emmett-outbound/OperatingCapacity');
const {
  buildControlPlan,
  runMaxOutboundControlLoop,
} = require('../services/maxOutboundControlLoop');
const { evaluatePreparationRefill } = require('../services/governedOutboundRefill');
const { adapters } = require('../services/governedOutboundAdapters');

const quiet = { log() {}, warn() {}, error() {} };

const ASSESSED = {
  capacity: { recommended: 16 },
  governor: { outcome: 'proceed', halt: false },
  health: { score: 82 },
};

function anchorPolicy(overrides = {}) {
  return {
    dailyCap: 1,
    totalCap: 1,
    spacingMinutes: 60,
    startHour: 9,
    endHour: 17,
    timeZone: 'America/New_York',
    weekdays: [1, 2, 3, 4, 5],
    startsAt: '2026-01-01T00:00:00.000Z',
    expiresAt: '2026-12-31T23:59:59.000Z',
  ...overrides,
  };
}

function withEnv(t, values) {
  for (const [key, value] of Object.entries(values)) {
    const prior = process.env[key];
    if (value == null) delete process.env[key];
    else process.env[key] = value;
    t.after(() => {
      if (prior == null) delete process.env[key];
      else process.env[key] = prior;
    });
  }
}

function recordingPool() {
  return {
    query: async (sql) => {
      if (/to_regclass\('public.anchor_email_recovery_control'\)/.test(sql)) {
        return { rows: [{ control_table: null }] };
      }
      if (/FROM anchor_email_recovery_control/.test(sql)) return { rows: [] };
      return { rows: [] };
    },
  };
}

test('expired outbound grant zeros planning but governed acquisition may continue', () => {
  const midnightEt = new Date('2026-12-05T05:00:00.000Z');
  const operating = assessOperatingCapacity({
    assessed: ASSESSED,
    policy: anchorPolicy({ expiresAt: '2026-12-05T04:59:59.000Z' }),
    now: midnightEt,
    totalAttempted: 0,
  });
  assert.equal(operating.planningDailyCapacity, 0);
  assert.equal(operating.dispatchCapacityNow, 0);
  assert.equal(operating.grantActiveNow, false);

  const plan = buildControlPlan({
    operatingCapacity: operating,
    assessed: ASSESSED,
    cleanInventory: 3,
    targetDays: 3,
    policy: anchorPolicy({ expiresAt: '2026-12-05T04:59:59.000Z' }),
    now: midnightEt,
  });
  assert.equal(plan.shouldReplenish, false);
  assert.equal(plan.planningDailyCapacity, 0);
  assert.equal(plan.shouldRunScoutAcquisition, true);
  assert.equal(plan.scoutWorkBudget, 5);
});

test('Sunday outside send window keeps planning capacity and does not force acquisition-only scout', () => {
  const sunday = new Date('2026-09-27T15:00:00.000Z');
  const operating = assessOperatingCapacity({
    assessed: ASSESSED,
    policy: anchorPolicy(),
    now: sunday,
  });
  const plan = buildControlPlan({
    operatingCapacity: operating,
    assessed: ASSESSED,
    cleanInventory: 1,
    targetDays: 3,
    policy: anchorPolicy(),
    now: sunday,
  });
  assert.equal(plan.dispatchCapacityNow, 0);
  assert.equal(plan.planningDailyCapacity, 8);
  assert.equal(plan.shouldReplenish, true);
  assert.equal(plan.shouldRunScoutAcquisition, true);
});

test('zero outbound planning capacity does not block Max control when infrastructure uses acquisition_control', async (t) => {
  withEnv(t, {
    ANCHOR_RESEARCH_PROVIDERS_PAUSED: null,
    ANCHOR_EMAIL_RECOVERY_MAINTENANCE: null,
    ANCHOR_EMAIL_RECOVERY_MANIFEST_ID: null,
    ANCHOR_EMAIL_SCOPED_RESUME_ID: null,
    SCOUT_RESEARCH_ONLY_GRANTS_ENABLED: null,
  });
  let scoutRan = false;
  let infrastructurePurpose = null;
  const inventory = { clean: [{ id: '1' }], excluded: [], scope: {}, exclusionCounts: {} };
  const midnightEt = new Date('2026-12-05T05:00:00.000Z');
  const result = await runMaxOutboundControlLoop({
    pool: recordingPool(),
    tenantId: '10',
    logger: quiet,
    now: midnightEt,
    program: {
      id: 'local-10',
      tenant_id: '10',
      mode: 'shadow',
      source_mission_id: 'source-10',
      policy: {
        preparationOnly: true,
        dailyCap: 1,
        totalCap: 1,
        spacingMinutes: 60,
        startHour: 9,
        endHour: 17,
        timeZone: 'America/New_York',
        weekdays: [1, 2, 3, 4, 5],
        startsAt: '2026-01-01T00:00:00.000Z',
        expiresAt: '2026-12-05T04:59:59.000Z',
      },
    },
    source: {
      id: 'source-10',
      payload: { structuredMission: { market: { segment: 'facility_buyer' }, geography: { cities: ['Manchester'] } } },
    },
    store: {
      tenantId: '10',
      clientId: 10,
      event: async () => {},
      envelope: async () => null,
    },
    inventory,
    inventoryAfter: inventory,
    timestamps: {},
    funnel: { available: true },
    governedAdapters: {
      infrastructure: async (_program, _now, _ignore, opts) => {
        infrastructurePurpose = opts?.purpose;
        if (opts?.purpose !== 'acquisition_control') {
          throw Object.assign(new Error('emmett_capacity_exhausted'), { code: 'emmett_capacity_exhausted' });
        }
        return {
          cap: 0,
          totalAttempted: 1,
          snapshot: { sentToday: 0 },
          assessed: ASSESSED,
          operating: {
            recommendedSafeDailyCapacity: 16,
            authorizationLimitedCapacity: 0,
            scheduleLimitedCapacity: 0,
            nextEligibleScheduleCapacity: 0,
            planningDailyCapacity: 0,
            dispatchCapacityNow: 0,
            governor: 'proceed',
            healthScore: 82,
            remainingTotalAuthorization: 0,
          },
        };
      },
    },
    scoutRamp: async () => {
      scoutRan = true;
      return { promoted: 0, recoveredExisting: 0, discoveredQueued: 0, admission: {} };
    },
    refillAoBooks: async () => ({ assigned: [] }),
  });
  assert.equal(infrastructurePurpose, 'acquisition_control');
  assert.equal(scoutRan, true);
  assert.equal(result.plan?.shouldReplenish, false);
  assert.equal(result.plan?.shouldRunScoutAcquisition, true);
  assert.equal(result.plan?.planningDailyCapacity, 0);
  assert.equal(result.prepareRequested, 0);
  assert.ok(result.scout);
});

test('preparation refill remains blocked when planning capacity is zero', () => {
  const refill = evaluatePreparationRefill({
    pendingPreparedCount: 0,
    remainingDispatchCapacity: 0,
    remainingScheduleSlots: 8,
    cleanInventory: 12,
    governor: 'proceed',
    grantActive: true,
    dailyAuthorizationRemaining: 0,
    totalAuthorizationRemaining: 0,
    planningDailyCapacity: 0,
  });
  assert.equal(refill.shouldPrepare, false);
  assert.equal(refill.prepareSkippedReason, 'daily_authorization_exhausted');
});

test('governed adapter still fails preparation planning on zero outbound capacity', async () => {
  const fail = (code) => {
    throw Object.assign(new Error(code), { code });
  };
  const adapter = adapters({
    query: async () => ({ rows: [] }),
  }, {
    tenantId: '10',
    infrastructure: async (_program, _now, _ignore, opts) => {
      if (opts?.purpose === 'acquisition_control') {
        return {
          assessed: ASSESSED,
          operating: {
            planningDailyCapacity: 0,
            dispatchCapacityNow: 0,
            authorizationLimitedCapacity: 0,
            governor: 'proceed',
          },
          snapshot: { sentToday: 0 },
          cap: 0,
        };
      }
      fail('emmett_capacity_exhausted');
    },
  });
  await assert.rejects(
    adapter.infrastructure({ policy: anchorPolicy() }, new Date(), null, { mode: 'planning' }),
    { code: 'emmett_capacity_exhausted' },
  );
});

test('positive planning capacity behavior unchanged for replenishment target', () => {
  const preWindow = new Date('2026-09-28T12:51:00.000Z');
  const operating = assessOperatingCapacity({
    assessed: ASSESSED,
    policy: anchorPolicy(),
    now: preWindow,
  });
  const plan = buildControlPlan({
    operatingCapacity: operating,
    assessed: ASSESSED,
    cleanInventory: 1,
    targetDays: 3,
    policy: anchorPolicy(),
    now: preWindow,
  });
  assert.equal(plan.planningDailyCapacity, 8);
  assert.equal(plan.shouldReplenish, true);
  assert.equal(plan.targetInventory, 24);
});