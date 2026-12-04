'use strict';
const { test, before, beforeEach, after } = require('node:test');
const assert = require('node:assert/strict');
const { meteredHunterDomainSearch } = require('../utils/hunterSpend');
const { reserveApiCall, settleApiCall, updateApiPolicy, ensureApiUsageSchema } = require('../utils/apiSpendControl');

// Unit: ordering and settle outcomes with an injected ledger and transport.
function fakeSpend({ reserve } = {}) {
  const log = [];
  return { log, reserveApiCall: async m => { log.push(['reserve', m]); if (reserve) throw reserve; return 'id1'; },
    settleApiCall: async (id, o) => { log.push(['settle', o]); } };
}
test('reserve happens before HTTP; a refused reservation makes no HTTP call', async () => {
  let http = 0;
  const spend = fakeSpend({ reserve: Object.assign(new Error('hunter_spend_policy_required'), { code: 'hunter_spend_policy_required' }) });
  await assert.rejects(meteredHunterDomainSearch({ params: {}, spend, axiosImpl: { get: async () => { http++; return {}; } } }), /hunter_spend_policy_required/);
  assert.equal(http, 0);
});
test('success settles ok; reservation requires request limits', async () => {
  const spend = fakeSpend();
  await meteredHunterDomainSearch({ params: {}, spend, tenantId: 10, axiosImpl: { get: async () => ({ status: 200, data: {} }) } });
  assert.equal(spend.log[0][1].provider, 'hunter');
  assert.equal(spend.log[0][1].requireRequestLimits, true);
  assert.deepEqual(spend.log[1], ['settle', { status: 'ok', httpStatus: 200 }]);
});
test('HTTP error response settles error; no response settles uncertain', async () => {
  const a = fakeSpend();
  await assert.rejects(meteredHunterDomainSearch({ params: {}, spend: a, axiosImpl: { get: async () => { throw Object.assign(new Error('x'), { response: { status: 429 } }); } } }));
  assert.equal(a.log[1][1].status, 'error');
  const b = fakeSpend();
  await assert.rejects(meteredHunterDomainSearch({ params: {}, spend: b, axiosImpl: { get: async () => { throw new Error('timeout'); } } }));
  assert.equal(b.log[1][1].status, 'uncertain');
});

// Postgres: real ledger (disposable api_usage_test database only).
const connection = process.env.API_USAGE_TEST_DATABASE_URL, enabled = Boolean(connection);
let db;
before(async () => {
  if (!enabled) return;
  const url = new URL(connection);
  assert.ok(['localhost', '127.0.0.1'].includes(url.hostname) && url.pathname === '/api_usage_test');
  db = new (require('pg').Pool)({ connectionString: connection, max: 25 });
  await ensureApiUsageSchema(db);
});
beforeEach(async () => { if (enabled) await db.query('TRUNCATE api_usage_events, api_spend_policies, api_spend_policy_changes'); });
after(async () => { if (db) await db.end(); });
const spend = () => ({ reserveApiCall: (m) => reserveApiCall(m, { db }), settleApiCall: (id, o) => settleApiCall(id, o, { db }) });
let http;
const transport = (fail) => ({ get: async () => { http++; if (fail) throw Object.assign(new Error('boom'), { response: { status: 500 } }); return { status: 200, data: { data: {} } }; } });
const call = (t = transport()) => meteredHunterDomainSearch({ params: {}, tenantId: 10, spend: spend(), axiosImpl: t });
beforeEach(() => { http = 0; });

test('Postgres: no policy -> no HTTP call', { skip: !enabled }, async () => {
  await assert.rejects(call(), /hunter_spend_policy_required/); assert.equal(http, 0);
});
test('Postgres: policy with only one request limit -> no HTTP call', { skip: !enabled }, async () => {
  await updateApiPolicy('hunter', { daily_request_limit: 5 }, { db });
  await assert.rejects(call(), /hunter_spend_policy_required/); assert.equal(http, 0);
});
test('Postgres: paused -> no HTTP call', { skip: !enabled }, async () => {
  await updateApiPolicy('hunter', { daily_request_limit: 5, monthly_request_limit: 50, paused: true }, { db });
  await assert.rejects(call(), /api_provider_paused/); assert.equal(http, 0);
});
test('Postgres: daily limit reached -> no further HTTP call', { skip: !enabled }, async () => {
  await updateApiPolicy('hunter', { daily_request_limit: 2, monthly_request_limit: 50 }, { db });
  await call(); await call();
  await assert.rejects(call(), /api_daily_request_limit/);
  assert.equal(http, 2);
});
test('Postgres: success settles ok, HTTP error settles error, both count toward the limit', { skip: !enabled }, async () => {
  await updateApiPolicy('hunter', { daily_request_limit: 5, monthly_request_limit: 50 }, { db });
  await call(); await assert.rejects(call(transport(true)));
  const rows = (await db.query("SELECT status FROM api_usage_events WHERE provider='hunter' ORDER BY created_at")).rows.map(r => r.status);
  assert.deepEqual(rows, ['ok', 'error']);
});
test('Postgres: concurrent calls cannot exceed the limit (provider lock)', { skip: !enabled }, async () => {
  await updateApiPolicy('hunter', { daily_request_limit: 5, monthly_request_limit: 50 }, { db });
  const results = await Promise.allSettled(Array.from({ length: 20 }, () => call()));
  assert.equal(results.filter(r => r.status === 'fulfilled').length, 5);
  assert.equal(http, 5);
});
