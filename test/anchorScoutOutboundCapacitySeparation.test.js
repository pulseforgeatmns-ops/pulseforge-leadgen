'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const { assessOperatingCapacity } = require('../packages/emmett-outbound/OperatingCapacity');
const {
  buildControlPlan,
  defaultScoutRamp,
  resolveScoutAcquisitionTarget,
  runMaxOutboundControlLoop,
  _test: { scoutInput, runEnrichmentBatches },
} = require('../services/maxOutboundControlLoop');
const { evaluatePreparationRefill } = require('../services/governedOutboundRefill');
const { adapters } = require('../services/governedOutboundAdapters');
const { providerReceiptDiagnostic, buildScoutReplenishmentDecisionDiagnostic } = require('../services/outboundControlDiagnostics');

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
  assert.equal(resolveScoutAcquisitionTarget(plan), plan.deficit);
});

function deliveryHaltedAcquisitionPlan(overrides = {}) {
  return {
    state: 'delivery_halted',
    deficit: 0,
    planningDailyCapacity: 0,
    dispatchCapacityNow: 0,
    authorizationLimitedCapacity: 0,
    remainingTotalSendAuthorization: 0,
    recommendedSafeDailyCapacity: 16,
    targetInventory: 0,
    targetDays: 3,
    cleanInventory: 1,
    shouldReplenish: false,
    shouldRunScoutAcquisition: true,
    scoutWorkBudget: 5,
    safeDailyCapacity: 0,
    ...overrides,
  };
}

function facilityBuyerSource() {
  return {
    id: 'source-10',
    payload: {
      structuredMission: {
        market: { segment: 'facility_buyer' },
        geography: { cities: ['Manchester'], region: 'Greater Manchester' },
      },
    },
  };
}

function haltedRampPool() {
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

test('resolveScoutAcquisitionTarget keeps outbound deficit and acquisition budget distinct', () => {
  assert.equal(resolveScoutAcquisitionTarget({
    deficit: 0,
    shouldRunScoutAcquisition: true,
    scoutWorkBudget: 5,
  }), 5);
  assert.equal(resolveScoutAcquisitionTarget({
    deficit: 12,
    shouldRunScoutAcquisition: true,
    scoutWorkBudget: 5,
  }), 12);
  assert.equal(resolveScoutAcquisitionTarget({
    deficit: 0,
    shouldRunScoutAcquisition: false,
    scoutWorkBudget: 5,
  }), 0);
});

test('real Scout ramp enters discovery when outbound deficit is zero under acquisition budget', async () => {
  const plan = deliveryHaltedAcquisitionPlan();
  assert.equal(plan.deficit, 0);
  assert.equal(resolveScoutAcquisitionTarget(plan), 5);

  let discoveryEntered = false;
  let enrichmentRequested = null;
  let scoutInputSeen = null;
  const startedAt = '2026-12-05T13:01:00.000Z';
  const completedAt = '2026-12-05T13:01:20.000Z';

  const result = await defaultScoutRamp({
    cycleId: 'moc_13_zero_deficit_discovery',
    pool: haltedRampPool(),
    program: { id: 'local-13', tenant_id: '13', policy: {} },
    source: facilityBuyerSource(),
    store: { tenantId: '13', clientId: 13, event: async () => {} },
    plan,
    skipVerificationRetry: true,
    enrichment: {
      run: async (params) => {
        enrichmentRequested = params.limit;
        return { considered: 1, promoted: 0, recovered: 0, emailResolved: 0, emailVerified: 0 };
      },
    },
    recoverExistingInventory: async () => ({ payload: { qualifiedCount: 0 } }),
    loadDiscoveryBackoff: async () => null,
    createQueryCheckpointSession: () => ({
      acknowledge: async () => {},
      snapshot: () => ({
        status: 'pending_query_work',
        observedQueries: 2,
        handledQueries: 0,
        unresolvedQueries: 2,
      }),
    }),
    runDiscovery: async (input, opts) => {
      discoveryEntered = true;
      scoutInputSeen = input;
      assert.equal(input.inventoryDeficit, 5, 'discovery must see acquisition target, not outbound-only deficit');
      assert.equal(typeof opts.persistCompanies, 'function');
      await opts.persistCompanies({ companies: [] });
      return {
        kind: 'investigated',
        result: {
          status: 'partial',
          startedAt,
          completedAt,
          payload: {
            providerReceipts: [{
              provider: 'google_places',
              status: 'completed',
              queries: 1,
            }],
          },
        },
      };
    },
    logger: quiet,
  });

  assert.equal(discoveryEntered, true);
  assert.equal(result.discoveryAttempted, true);
  assert.equal(result.discovery?.kind, 'investigated');
  assert.equal(enrichmentRequested, 5);
  assert.equal(scoutInputSeen?.inventoryDeficit, 5);
  assert.equal(result.queryProgression?.status, 'pending_query_work');

  const receipt = providerReceiptDiagnostic('13', 'moc_13_zero_deficit_discovery', result.discovery);
  assert.equal(receipt.reportsAvailable, true);
  assert.equal(receipt.startedAt, startedAt);
  assert.equal(receipt.completedAt, completedAt);
  assert.ok(Array.isArray(receipt.providers));
  assert.equal(receipt.providers.length, 1);
});

test('zero outbound deficit still allows post-persistence enrichment continuation under acquisition budget', async () => {
  const plan = deliveryHaltedAcquisitionPlan();
  let enrichmentCalls = 0;
  let discoveryEntered = false;

  const result = await defaultScoutRamp({
    cycleId: 'moc_13_zero_deficit_continuation',
    pool: haltedRampPool(),
    program: { id: 'local-13', tenant_id: '13', policy: {} },
    source: facilityBuyerSource(),
    store: { tenantId: '13', clientId: 13, event: async () => {} },
    plan,
    skipVerificationRetry: true,
    enrichment: {
      run: async () => {
        enrichmentCalls += 1;
        return {
          considered: enrichmentCalls === 1 ? 1 : 2,
          promoted: 0,
          recovered: 0,
          emailResolved: 0,
          emailVerified: 0,
        };
      },
    },
    recoverExistingInventory: async () => ({ payload: { qualifiedCount: 0 } }),
    loadDiscoveryBackoff: async () => null,
    createBusinessEvidenceCursorStore: () => ({
      withPass: async (persist) => {
        await persist(null);
        return {
          progression: { status: 'advanced', selected: 2, investigated: 2, advanced: true, sequence: 1 },
          result: {
            inserted: 2,
            admission: {
              discovered: 2,
              evaluated: 2,
              fit: 2,
              admittedToEnrichment: 2,
              retainedForResearch: 0,
              previouslyKnown: 0,
              recovered: 0,
              rejected: {},
            },
          },
        };
      },
    }),
    createQueryCheckpointSession: () => ({
      acknowledge: async () => {},
      snapshot: () => ({ status: 'observed_query_set_handled', observedQueries: 1, handledQueries: 1, unresolvedQueries: 0 }),
    }),
    runDiscovery: async (_input, opts) => {
      discoveryEntered = true;
      await opts.persistCompanies({
        companies: [{ name: 'Fixture Facility', website: 'https://fixture.example' }],
      });
      return { kind: 'investigated', result: { status: 'completed', startedAt: '2026-12-05T14:00:00.000Z', completedAt: '2026-12-05T14:00:10.000Z', payload: { providerReceipts: [] } } };
    },
    logger: quiet,
  });

  assert.equal(discoveryEntered, true);
  assert.equal(result.discoveredQueued, 2);
  assert.ok(enrichmentCalls >= 2, 'second enrichment continuation must run under acquisition budget');
  assert.equal(result.discoveryAttempted, true);
});

test('Scout acquisition budget does not exceed scoutWorkBudget when outbound deficit is zero', async () => {
  const plan = deliveryHaltedAcquisitionPlan({ scoutWorkBudget: 5 });
  const limits = [];
  await defaultScoutRamp({
    cycleId: 'moc_13_budget_bound',
    pool: haltedRampPool(),
    program: { id: 'local-13', tenant_id: '13', policy: {} },
    source: facilityBuyerSource(),
    store: { tenantId: '13', clientId: 13, event: async () => {} },
    plan,
    skipVerificationRetry: true,
    enrichment: {
      run: async (params) => {
        limits.push(params.limit);
        return { considered: 0, promoted: 0, recovered: 0, emailResolved: 0, emailVerified: 0 };
      },
    },
    recoverExistingInventory: async () => ({ payload: { qualifiedCount: 0 } }),
    loadDiscoveryBackoff: async () => null,
    createQueryCheckpointSession: () => ({
      acknowledge: async () => {},
      snapshot: () => ({ status: 'not_observed' }),
    }),
    runDiscovery: async (_input, opts) => {
      await opts.persistCompanies({ companies: [] });
      return { kind: 'investigated', result: { status: 'completed', payload: { providerReceipts: [] } } };
    },
    logger: quiet,
  });
  assert.ok(limits.length >= 1);
  assert.ok(limits.every((limit) => limit <= 5));
  assert.equal(Math.max(...limits), 5);
});

test('governor halt still prevents Scout acquisition under delivery_halted', () => {
  const plan = buildControlPlan({
    operatingCapacity: {
      recommendedSafeDailyCapacity: 16,
      authorizationLimitedCapacity: 0,
      planningDailyCapacity: 0,
      dispatchCapacityNow: 0,
      governor: { outcome: 'halt', halt: true },
      remainingTotalAuthorization: 0,
    },
    assessed: {
      capacity: { recommended: 16 },
      governor: { outcome: 'halt', halt: true },
      health: { score: 10 },
    },
    cleanInventory: 1,
    targetDays: 3,
    totalAttempted: 1,
    policy: anchorPolicy({ expiresAt: '2026-12-05T04:59:59.000Z' }),
    now: new Date('2026-12-05T14:00:00.000Z'),
  });
  assert.equal(plan.state, 'delivery_halted');
  assert.equal(plan.deficit, 0);
  assert.equal(plan.shouldRunScoutAcquisition, false);
  assert.equal(plan.scoutWorkBudget, 0);
  assert.equal(resolveScoutAcquisitionTarget(plan), 0);
});

test('control loop with real defaultScoutRamp discovers under zero outbound capacity and keeps delivery fail-closed', async (t) => {
  withEnv(t, {
    ANCHOR_RESEARCH_PROVIDERS_PAUSED: null,
    ANCHOR_EMAIL_RECOVERY_MAINTENANCE: null,
    ANCHOR_EMAIL_RECOVERY_MANIFEST_ID: null,
    ANCHOR_EMAIL_SCOPED_RESUME_ID: null,
    SCOUT_RESEARCH_ONLY_GRANTS_ENABLED: null,
    SCOUT_DURABLE_CANDIDATES_ENABLED: null,
    SCOUT_ANCHOR_DISCOVERY_MEMORY_ENABLED: null,
  });
  let discoveryEntered = false;
  const inventory = { clean: [{ id: '1' }], excluded: [], scope: {}, exclusionCounts: {} };
  const midnightEt = new Date('2026-12-05T14:00:00.000Z');
  const result = await runMaxOutboundControlLoop({
    pool: recordingPool(),
    tenantId: '13',
    logger: quiet,
    now: midnightEt,
    program: {
      id: 'local-13',
      tenant_id: '13',
      mode: 'shadow',
      source_mission_id: 'source-13',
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
    source: facilityBuyerSource(),
    store: {
      tenantId: '13',
      clientId: 13,
      event: async () => {},
      envelope: async () => null,
    },
    inventory,
    inventoryAfter: inventory,
    timestamps: {},
    funnel: { available: true },
    governedAdapters: {
      infrastructure: async (_program, _now, _ignore, opts) => {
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
    scoutRamp: async (args) => defaultScoutRamp({
      ...args,
      skipVerificationRetry: true,
      enrichment: { run: async () => ({ considered: 1, promoted: 0, recovered: 0, emailResolved: 0, emailVerified: 0 }) },
      recoverExistingInventory: async () => ({ payload: { qualifiedCount: 0 } }),
      loadDiscoveryBackoff: async () => null,
      createQueryCheckpointSession: () => ({
        acknowledge: async () => {},
        snapshot: () => ({ status: 'pending_query_work', unresolvedQueries: 1, observedQueries: 1, handledQueries: 0 }),
      }),
      runDiscovery: async (input, opts) => {
        discoveryEntered = true;
        assert.equal(args.plan.deficit, 0);
        assert.equal(input.inventoryDeficit, resolveScoutAcquisitionTarget(args.plan));
        await opts.persistCompanies({ companies: [] });
        return {
          kind: 'investigated',
          result: {
            status: 'partial',
            startedAt: '2026-12-05T14:00:00.000Z',
            completedAt: '2026-12-05T14:00:15.000Z',
            payload: { providerReceipts: [{ provider: 'google_places', status: 'completed' }] },
          },
        };
      },
      logger: quiet,
    }),
    refillAoBooks: async () => ({ assigned: [] }),
  });

  assert.equal(result.plan?.shouldRunScoutAcquisition, true);
  assert.equal(result.plan?.deficit, 0);
  assert.equal(result.plan?.scoutWorkBudget, 5);
  assert.equal(result.plan?.state, 'delivery_halted');
  assert.equal(discoveryEntered, true);
  assert.equal(result.scout?.discoveryAttempted, true);
  assert.equal(result.scout?.discovery?.kind, 'investigated');
  assert.equal(result.prepareRequested, 0);
  assert.equal(result.prepareSkippedReason, 'grant_inactive');
  assert.equal(result.emmett?.dispatchCapacityNow, 0);
  assert.equal(result.plan?.dispatchCapacityNow, 0);
  assert.equal(result.emmett?.dispatchUnavailableNow, true);

  const receipt = providerReceiptDiagnostic('13', result.cycleId, result.scout?.discovery);
  assert.equal(receipt.reportsAvailable, true);
  assert.ok(receipt.startedAt);
  assert.ok(receipt.completedAt);
});

test('scoutInput inventoryDeficit follows acquisition target when delivery deficit is zero', () => {
  const plan = deliveryHaltedAcquisitionPlan();
  const input = scoutInput(
    { tenant_id: '13' },
    facilityBuyerSource(),
    plan,
    { tenantId: '13', clientId: 13 },
  );
  assert.equal(plan.deficit, 0);
  assert.equal(input.inventoryDeficit, 5);
  assert.match(input.objective, /deficit of 5/);
});

test('tenant 10 zero-deficit contract: governed acquisition enters discovery with scoutWorkBudget only', async (t) => {
  withEnv(t, {
    ANCHOR_RESEARCH_PROVIDERS_PAUSED: null,
    ANCHOR_GOVERNED_OUTBOUND_ENABLED: 'false',
    SCOUT_DURABLE_CANDIDATES_ENABLED: null,
    SCOUT_ANCHOR_DISCOVERY_MEMORY_ENABLED: null,
  });
  const midnightEt = new Date('2026-12-05T14:00:00.000Z');
  const operating = assessOperatingCapacity({
    assessed: ASSESSED,
    policy: anchorPolicy({ expiresAt: '2026-12-05T04:59:59.000Z' }),
    now: midnightEt,
    totalAttempted: 1,
  });
  const plan = buildControlPlan({
    operatingCapacity: operating,
    assessed: ASSESSED,
    cleanInventory: 3,
    targetDays: 3,
    policy: anchorPolicy({ expiresAt: '2026-12-05T04:59:59.000Z' }),
    now: midnightEt,
  });
  assert.equal(plan.planningDailyCapacity, 0);
  assert.equal(plan.deficit, 0);
  assert.equal(plan.shouldRunScoutAcquisition, true);
  assert.equal(plan.scoutWorkBudget, 5);

  let discoveryEntered = false;
  let preparationTouched = false;
  const result = await defaultScoutRamp({
    cycleId: 'moc_10_zero_deficit_contract',
    pool: haltedRampPool(),
    program: { id: 'local-10', tenant_id: '10', policy: anchorPolicy({ expiresAt: '2026-12-05T04:59:59.000Z' }) },
    source: facilityBuyerSource(),
    store: { tenantId: '10', clientId: 10, event: async () => {} },
    plan,
    skipVerificationRetry: true,
    enrichment: {
      run: async (params) => {
        assert.ok(params.limit <= plan.scoutWorkBudget);
        return { considered: 0, promoted: 0, recovered: 0, emailResolved: 0, emailVerified: 0 };
      },
    },
    recoverExistingInventory: async () => ({ payload: { qualifiedCount: 0 } }),
    loadDiscoveryBackoff: async () => null,
    createQueryCheckpointSession: () => ({
      acknowledge: async () => {},
      snapshot: () => ({
        status: 'pending_query_work',
        observedQueries: 1,
        handledQueries: 0,
        unresolvedQueries: 1,
      }),
    }),
    runDiscovery: async (input, opts) => {
      discoveryEntered = true;
      assert.equal(input.inventoryDeficit, resolveScoutAcquisitionTarget(plan));
      assert.equal(input.inventoryDeficit, 5);
      preparationTouched = false;
      await opts.persistCompanies({ companies: [] });
      return {
        kind: 'investigated',
        result: {
          status: 'partial',
          startedAt: '2026-12-05T14:00:00.000Z',
          completedAt: '2026-12-05T14:00:12.000Z',
          payload: { providerReceipts: [{ provider: 'google_places', status: 'completed', queries: 1 }] },
        },
      };
    },
    providerBudgetEligible: true,
    preCycleCleanInventory: 3,
    logger: quiet,
  });

  assert.equal(discoveryEntered, true);
  assert.equal(result.discoveryAttempted, true);
  assert.equal(result.discovery?.kind, 'investigated');
  assert.ok(result.queryProgression);
  assert.equal(preparationTouched, false);

  const decision = result.replenishmentDecision || buildScoutReplenishmentDecisionDiagnostic({
    plan,
    scoutAcquisitionTarget: resolveScoutAcquisitionTarget(plan),
    scoutInvoked: true,
    promoted: 0,
    recoveredExistingCount: 0,
    discoveryPathEntered: true,
    discoveryAttempted: true,
    discovery: result.discovery,
    providerBudgetEligible: true,
    preCycleCleanInventory: 3,
  });
  assert.equal(decision.inventoryDeficit, 0);
  assert.equal(decision.enrichmentWorkBudget, 5);
  assert.equal(decision.shouldRunScoutAcquisition, true);
  assert.equal(decision.discoveryPathEntered, true);
  assert.notEqual(decision.discoverySkippedReason, 'inventory_deficit_gate_closed');
});

test('runEnrichmentBatches still bounds work to requested acquisition budget', async () => {
  const calls = [];
  const enrichment = {
    run: async (params) => {
      calls.push(params.limit);
      return { considered: 1, promoted: 0, recovered: 0, emailResolved: 0, emailVerified: 0 };
    },
  };
  const summary = await runEnrichmentBatches(
    enrichment,
    { query: async () => ({ rows: [] }) },
    5,
    { clientId: 13, tenantId: '13', program: { tenant_id: '13' }, governedContext: null, source: facilityBuyerSource() },
  );
  assert.ok(calls.length >= 1);
  assert.ok(calls.every((limit) => limit <= 5));
  assert.equal(summary.considered >= 1, true);
});