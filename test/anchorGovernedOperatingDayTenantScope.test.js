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
const SCRIPT_PATH = require.resolve('../scripts/anchorGovernedOperatingDay');

function loadAnchorPreflightWithMocks() {
  const stubPool = {
    query: async () => ({ rows: [] }),
    end: async () => {},
  };
  require.cache[DB_PATH] = { id: DB_PATH, filename: DB_PATH, loaded: true, exports: stubPool };
  delete require.cache[SCRIPT_PATH];
  delete require.cache[CONTROL_PATH];

  let captured = null;
  const controlLoop = require(CONTROL_PATH);
  const original = controlLoop.runMaxOutboundControlLoop;
  controlLoop.runMaxOutboundControlLoop = async (opts) => {
    captured = opts;
    return { halted: 'no_enabled_program' };
  };
  const script = require(SCRIPT_PATH);
  return {
    captured: () => captured,
    runPreflight: script.runPreflight,
    ANCHOR_GOVERNED_TENANT_ID: script.ANCHOR_GOVERNED_TENANT_ID,
    restore() {
      controlLoop.runMaxOutboundControlLoop = original;
      delete require.cache[SCRIPT_PATH];
      delete require.cache[CONTROL_PATH];
      delete require.cache[DB_PATH];
    },
  };
}

test('Anchor operating day pins governed tenant 10 on preflight control loop', async () => {
  const src = fs.readFileSync(path.join(__dirname, '../scripts/anchorGovernedOperatingDay.js'), 'utf8');
  assert.match(src, /ANCHOR_GOVERNED_TENANT_ID\s*=\s*'10'/);
  assert.match(src, /tenantId:\s*ANCHOR_GOVERNED_TENANT_ID/);
  assert.doesNotMatch(src, /tenantId:\s*['"]10['"][\s\S]*runMaxOutboundControlLoop/);

  const harness = loadAnchorPreflightWithMocks();
  try {
    assert.equal(harness.ANCHOR_GOVERNED_TENANT_ID, '10');
    await harness.runPreflight({ execute: false });
    assert.equal(harness.captured()?.tenantId, '10');
    assert.equal(harness.captured()?.execute, false);
  } finally {
    harness.restore();
  }
});

test('governed outbound still fails closed without explicit tenant at boundary', () => {
  assert.throws(() => resolveGovernedAuthorizationTenantId({}), { code: 'governed_outbound_tenant_required' });
  assert.throws(() => createGovernedOutboundContext({}), { code: 'governed_outbound_tenant_required' });
});