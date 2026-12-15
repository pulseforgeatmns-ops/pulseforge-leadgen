'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const { runMaxOutboundControlLoop } = require('../services/maxOutboundControlLoop');

const quiet = { log() {}, warn() {}, error() {} };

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

test('tenant 10 preparationOnly does not block Scout when shouldReplenish', async (t) => {
  withEnv(t, {
    ANCHOR_MAX_OUTBOUND_CONTROL_ENABLED: 'true',
    ANCHOR_RESEARCH_PROVIDERS_PAUSED: null,
    ANCHOR_EMAIL_RECOVERY_MAINTENANCE: null,
    ANCHOR_EMAIL_RECOVERY_MANIFEST_ID: null,
    ANCHOR_EMAIL_SCOPED_RESUME_ID: null,
    SCOUT_RESEARCH_ONLY_GRANTS_ENABLED: null,
  });
  const pool = recordingPool();
  let scoutRan = false;
  const inventory = { clean: [{ id: '1' }], excluded: [], scope: {}, exclusionCounts: {} };
  const result = await runMaxOutboundControlLoop({
    pool,
    tenantId: '10',
    logger: quiet,
    now: new Date('2026-10-19T16:00:00Z'),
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
        expiresAt: '2026-12-31T23:59:59.000Z',
      },
    },
    source: {
      id: 'source-10',
      payload: {
        structuredMission: {
          market: { segment: 'facility_buyer' },
          geography: { cities: ['Manchester'] },
        },
      },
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
    infrastructure: {
      cap: 16,
      totalAttempted: 0,
      snapshot: { sentToday: 0 },
      assessed: {
        capacity: { recommended: 16 },
        governor: { outcome: 'proceed', halt: false },
        health: { score: 74 },
      },
      operating: {
        recommendedSafeDailyCapacity: 16,
        authorizationLimitedCapacity: 1,
        scheduleLimitedCapacity: 8,
        nextEligibleScheduleCapacity: 8,
        planningDailyCapacity: 8,
        dispatchCapacityNow: 0,
        governor: 'proceed',
        healthScore: 74,
      },
    },
    refillAoBooks: async () => ({ assigned: [] }),
    scoutRamp: async () => {
      scoutRan = true;
      return { promoted: 0, recoveredExisting: 0, discoveredQueued: 0, admission: {} };
    },
  });
  assert.equal(result.discoveryBlockedReason, null);
  assert.equal(result.plan?.shouldReplenish, true);
  assert.equal(result.plan?.targetInventory, 24);
  assert.equal(scoutRan, true);
  assert.ok(result.scout);
});
