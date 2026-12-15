'use strict';
const { describe, test } = require('node:test');
const assert = require('node:assert/strict');
const dispatch = require('../services/governedOutboundControlDispatch');
const { runMaxOutboundControlLoop } = require('../services/maxOutboundControlLoop');
const { fillActiveAoAccounts } = require('../utils/aoAccountFill');
const { maxControlExecutionEnabledForTenant } = require('../services/governedOutboundTenant');

function env(t, values) {
  const old = Object.fromEntries(Object.keys(values).map(key => [key, process.env[key]]));
  for (const [key, value] of Object.entries(values)) value == null ? delete process.env[key] : process.env[key] = value;
  t.after(() => { for (const [key, value] of Object.entries(old)) value == null ? delete process.env[key] : process.env[key] = value; });
}
function pool() {
  const calls = [];
  return { calls, async connect() { calls.push('lock'); return {
    async query(sql) { return { rows: [{ locked: true }] }; }, release() {},
  }; } };
}
const logger = { log() {}, error() {}, warn() {} };

describe('SCOUT-P0-050 direct Max guard', { concurrency: 1 }, () => {
  test('existing clock contract denies Tenant 10 without changing other tenants', t => {
    env(t, { ANCHOR_MAX_OUTBOUND_CONTROL_ENABLED: 'false' });
    assert.equal(maxControlExecutionEnabledForTenant('10'), false);
    assert.equal(maxControlExecutionEnabledForTenant('13'), true);
    process.env.ANCHOR_MAX_OUTBOUND_CONTROL_ENABLED = 'true';
    assert.equal(maxControlExecutionEnabledForTenant('10'), true);
  });

  test('authenticated direct cron with explicit Tenant 10 is blocked before admission', async t => {
    env(t, { ANCHOR_MAX_OUTBOUND_CONTROL_ENABLED: 'false', SCOUT_RESEARCH_ONLY_GRANTS_ENABLED: 'false',
      ANCHOR_EMAIL_RECOVERY_MAINTENANCE: 'false', PF_DISABLE_BACKGROUND_WORKERS: '1',
      CRON_SECRET: 'synthetic-cron-secret' });
    const p = pool(), dbPath = require.resolve('../db'), routePath = require.resolve('../routes/cron');
    const priorDb = require.cache[dbPath], priorRoute = require.cache[routePath];
    require.cache[dbPath] = { id: dbPath, filename: dbPath, loaded: true, exports: p };
    delete require.cache[routePath];
    t.after(() => { if (priorDb) require.cache[dbPath] = priorDb; else delete require.cache[dbPath];
      if (priorRoute) require.cache[routePath] = priorRoute; else delete require.cache[routePath]; });
    const router = require('../routes/cron');
    const handler = router.stack.find(x => x.route?.path === '/cron/anchor-max-outbound-control').route.stack[0].handle;
    let body, status = 200;
    await handler({ query: { tenant_id: '10', execute: 'true' }, get: () => 'Bearer synthetic-cron-secret' },
      { set() { return this; }, status(code) { status = code; return this; }, json(value) { body = value; return this; } });
    assert.equal(status, 200);
    assert.equal(body.tenants['10'].status, 'blocked');
    assert.equal(body.tenants['10'].reason, 'max_control_execution_disabled');
    assert.deepEqual(p.calls, [], 'no lock, claim or handler started');
  });

  test('internal Max loop blocks before AO, provider or downstream work', async t => {
    env(t, { ANCHOR_MAX_OUTBOUND_CONTROL_ENABLED: 'false', SCOUT_RESEARCH_ONLY_GRANTS_ENABLED: 'false', ANCHOR_EMAIL_RECOVERY_MAINTENANCE: 'false' });
    const p = { query() { assert.fail('provider or database work'); } };
    const result = await runMaxOutboundControlLoop({ pool: p, tenantId: '10',
      program: { id: 'synthetic-program', tenant_id: '10', mode: 'shadow' },
      store: { tenantId: '10', clientId: 10 }, logger,
      refillAoBooks: () => assert.fail('AO refill'), scoutRamp: () => assert.fail('Scout provider') });
    assert.equal(result.halted, 'max_control_execution_disabled');
    assert.equal(result.sent, 0);
    const bounded = await dispatch.runBoundedMaxOutboundControl({ pool: p, tenantId: '10' });
    assert.equal(bounded.status, 'blocked');
    assert.equal(bounded.reason, 'max_control_execution_disabled');
  });

  test('AO mutation boundary rejects without a query; dry run and enabled path remain usable', async t => {
    env(t, { ANCHOR_MAX_OUTBOUND_CONTROL_ENABLED: 'false' });
    const db = { async query(sql) { if (sql.includes('FROM users')) return { rows: [] }; return { rows: [] }; } };
    await assert.rejects(fillActiveAoAccounts({ clientId: 10, db, dryRun: false, _schemaReady: true }),
      { code: 'max_control_execution_disabled' });
    const dry = await fillActiveAoAccounts({ clientId: 10, db, dryRun: true, _schemaReady: true });
    assert.equal(dry.dryRun, true);
    process.env.ANCHOR_MAX_OUTBOUND_CONTROL_ENABLED = 'true';
    const permitted = await fillActiveAoAccounts({ clientId: 10, db, dryRun: false, _schemaReady: true });
    assert.equal(permitted.dryRun, false);
    assert.deepEqual(permitted.assigned, []);
  });

  test('other tenants retain dispatch and Tenant 10 dry-run remains observable', async t => {
    env(t, { ANCHOR_MAX_OUTBOUND_CONTROL_ENABLED: 'false', SCOUT_RESEARCH_ONLY_GRANTS_ENABLED: 'false' });
    dispatch.resetControlDispatchForTests();
    const p = pool(), seen = [];
    const result = await dispatch.dispatchGovernedOutboundControl({ pool: p, tenantIds: ['10', '13'], logger,
      runControl: async x => { seen.push(x.tenantId); return { halted: 'no_enabled_program' }; } });
    await dispatch.whenControlDispatchSettled();
    assert.equal(result.tenants['10'].status, 'blocked');
    assert.equal(result.tenants['13'].status, 'started');
    assert.deepEqual(seen, ['13']);
    const dry = await dispatch.dispatchGovernedOutboundControl({ pool: p, tenantId: '10', execute: false, logger,
      runControl: async x => { assert.equal(x.execute, false); return { halted: 'no_enabled_program' }; } });
    await dispatch.whenControlDispatchSettled();
    assert.equal(dry.tenants['10'].status, 'started');
  });
});
