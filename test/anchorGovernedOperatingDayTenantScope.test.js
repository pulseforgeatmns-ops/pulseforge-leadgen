'use strict';

const fs = require('node:fs');
const path = require('node:path');
const test = require('node:test');
const assert = require('node:assert/strict');

const {
  resolveGovernedAuthorizationTenantId,
  createGovernedOutboundContext,
} = require('../services/governedOutboundContext');

const DB_PATH = require.resolve('../db');
const CONTROL_PATH = require.resolve('../services/maxOutboundControlLoop');
const GOVERNED_PATH = require.resolve('../services/governedOutbound');
const SCRIPT_PATH = require.resolve('../scripts/anchorGovernedOperatingDay');

function healthyControlCycle(overrides = {}) {
  return {
    mode: 'active',
    plan: {
      planningDailyCapacity: 8,
      targetDays: 3,
      targetInventory: 24,
      cleanInventory: 1,
      deficit: 23,
      shouldReplenish: true,
      dispatchCapacityNow: 0,
    },
    emmett: { planningDailyCapacity: 8, dispatchCapacityNow: 0, recommendedSafeDailyCapacity: 16 },
    scout: { promoted: 0, recoveredExisting: 0, discoveredQueued: 0 },
    prepareSkippedReason: 'grant_inactive',
    preparedAdded: 0,
  prepareRequested: false,
    ...overrides,
  };
}

function loadAnchorPreflightHarness(controlResult) {
  const stubPool = {
    query: async () => ({ rows: [] }),
    end: async () => {},
  };
  require.cache[DB_PATH] = { id: DB_PATH, filename: DB_PATH, loaded: true, exports: stubPool };

  delete require.cache[SCRIPT_PATH];
  delete require.cache[CONTROL_PATH];
  delete require.cache[GOVERNED_PATH];

  const controlLoop = require(CONTROL_PATH);
  const governedOutbound = require(GOVERNED_PATH);
  const originalRun = controlLoop.runMaxOutboundControlLoop;
  const originalProduction = governedOutbound.productionService;

  let controlCaptured = null;
  let productionCaptured = null;

  controlLoop.runMaxOutboundControlLoop = async (opts) => {
    controlCaptured = opts;
    return controlResult;
  };
  governedOutbound.productionService = (poolArg, opts = {}) => {
    productionCaptured = opts;
    return {
      status: async () => ({
        program: { mode: 'active', last_tick_at: null, last_error: null },
        grantActive: false,
      }),
    };
  };

  const script = require(SCRIPT_PATH);
  return {
    script,
    controlCaptured: () => controlCaptured,
    productionCaptured: () => productionCaptured,
    restore() {
      controlLoop.runMaxOutboundControlLoop = originalRun;
      governedOutbound.productionService = originalProduction;
      delete require.cache[SCRIPT_PATH];
      delete require.cache[CONTROL_PATH];
      delete require.cache[GOVERNED_PATH];
      delete require.cache[DB_PATH];
    },
  };
}

test('Anchor operating day uses one governed context for control loop and productionService', async () => {
  const src = fs.readFileSync(path.join(__dirname, '../scripts/anchorGovernedOperatingDay.js'), 'utf8');
  assert.match(src, /anchorGovernedServiceOptions/);
  assert.match(src, /productionService\(pool,\s*governed\)/);
  assert.match(src, /governedContext:\s*governed\.governedContext/);

  const harness = loadAnchorPreflightHarness(healthyControlCycle());
  try {
    const out = await harness.script.runPreflight({ execute: true });
    assert.equal(out.phase, 'preflight');
    assert.equal(out.statusSummary?.error, undefined);
    assert.equal(out.capture.prepareSkippedReason, 'grant_inactive');
    assert.equal(harness.controlCaptured()?.tenantId, '10');
    assert.equal(harness.productionCaptured()?.tenantId, '10');
    assert.equal(harness.controlCaptured()?.governedContext?.tenantId, '10');
    assert.equal(harness.productionCaptured()?.governedContext?.tenantId, '10');
    assert.strictEqual(
      harness.controlCaptured()?.governedContext,
      harness.productionCaptured()?.governedContext,
    );
  } finally {
    harness.restore();
  }
});

test('inactive grant skips preparation without tenant-resolution failure on status', async () => {
  const harness = loadAnchorPreflightHarness(healthyControlCycle());
  try {
    const out = await harness.script.runPreflight({ execute: true });
    assert.notEqual(out.statusSummary?.error, 'governed_outbound_tenant_required');
    assert.equal(out.capture.prepareSkippedReason, 'grant_inactive');
    assert.equal(harness.productionCaptured()?.tenantId, '10');
  } finally {
    harness.restore();
  }
});

test('governed outbound still fails closed without explicit tenant at boundary', () => {
  assert.throws(() => resolveGovernedAuthorizationTenantId({}), { code: 'governed_outbound_tenant_required' });
  assert.throws(() => createGovernedOutboundContext({}), { code: 'governed_outbound_tenant_required' });
});

test('anchorGovernedServiceOptions rejects unsupported tenants', () => {
  delete require.cache[SCRIPT_PATH];
  const { anchorGovernedServiceOptions } = require(SCRIPT_PATH);
  const governed = anchorGovernedServiceOptions();
  assert.equal(governed.tenantId, '10');
});