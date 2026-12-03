'use strict';
const { test, before, beforeEach, after } = require('node:test');
const assert = require('node:assert/strict');
const { meteredBouncerEmailVerify } = require('../utils/bouncerSpend');
const { reserveApiCall, settleApiCall, updateApiPolicy, ensureApiUsageSchema, ApiSpendError } = require('../utils/apiSpendControl');

function fakeSpend({ reserve } = {}) {
  const log = [];
  return {
    log,
    reserveApiCall: async (m) => {
      log.push(['reserve', m]);
      if (reserve) throw reserve;
      return 'id1';
    },
    settleApiCall: async (id, o) => { log.push(['settle', o]); },
  };
}

test('reserve happens before HTTP; refused reservation makes no HTTP call', async () => {
  let http = 0;
  const spend = fakeSpend({ reserve: Object.assign(new Error('bouncer_spend_policy_required'), { code: 'bouncer_spend_policy_required' }) });
  await assert.rejects(meteredBouncerEmailVerify({
    email: 'a@example.com',
    tenantId: 10,
    apiKey: 'k',
    spend,
    fetchImpl: async () => { http++; return { ok: true, status: 200, json: async () => ({ status: 'deliverable' }) }; },
  }), /bouncer_spend_policy_required/);
  assert.equal(http, 0);
});

test('success settles ok; reservation requires tenant id', async () => {
  const spend = fakeSpend();
  await meteredBouncerEmailVerify({
    email: 'a@example.com',
    tenantId: 10,
    apiKey: 'k',
    spend,
    fetchImpl: async () => ({ ok: true, status: 200, json: async () => ({ status: 'deliverable' }) }),
  });
  assert.equal(spend.log[0][1].provider, 'bouncer');
  assert.equal(spend.log[0][1].tenantId, 10);
  assert.equal(spend.log[0][1].requireRequestLimits, true);
  assert.deepEqual(spend.log[1], ['settle', { status: 'ok', httpStatus: 200, usage: { email: 'a@example.com' } }]);
});

const connection = process.env.API_USAGE_TEST_DATABASE_URL;
const enabled = Boolean(connection);
let db;
before(async () => {
  if (!enabled) return;
  const url = new URL(connection);
  assert.ok(['localhost', '127.0.0.1'].includes(url.hostname) && url.pathname === '/api_usage_test');
  db = new (require('pg').Pool)({ connectionString: connection, max: 25 });
  await ensureApiUsageSchema(db);
});
beforeEach(async () => {
  if (enabled) await db.query('TRUNCATE api_usage_events, api_spend_policies, api_spend_policy_changes');
});
after(async () => { if (db) await db.end(); });

const spend = () => ({ reserveApiCall: (m) => reserveApiCall(m, { db }), settleApiCall: (id, o) => settleApiCall(id, o, { db }), db });
let http;
const transport = () => ({
  fetchImpl: async () => {
    http++;
    return { ok: true, status: 200, json: async () => ({ status: 'deliverable' }) };
  },
});
const call = (tenantId = 10) => meteredBouncerEmailVerify({
  email: `user${http}@example.com`,
  tenantId,
  apiKey: 'k',
  spend: spend(),
  ...transport(),
});

beforeEach(() => { http = 0; });

test('Postgres: no policy -> no HTTP call', { skip: !enabled }, async () => {
  await assert.rejects(call(), /bouncer_spend_policy_required/);
  assert.equal(http, 0);
});

test('Postgres: daily limit enforced under concurrent load', { skip: !enabled }, async () => {
  await updateApiPolicy('bouncer', { daily_request_limit: 5, monthly_request_limit: 200 }, { db });
  const results = await Promise.allSettled(Array.from({ length: 20 }, () => call(10)));
  assert.equal(results.filter((r) => r.status === 'fulfilled').length, 5);
  assert.equal(http, 5);
});

test('Postgres: tenant 10 usage does not consume tenant 13 headroom', { skip: !enabled }, async () => {
  await updateApiPolicy('bouncer', { daily_request_limit: 2, monthly_request_limit: 200 }, { db });
  await call(10);
  await call(10);
  await assert.rejects(call(10), /api_daily_request_limit/);
  await call(13);
  assert.equal(http, 3);
});

test('Postgres: missing tenant id is rejected before HTTP', { skip: !enabled }, async () => {
  await updateApiPolicy('bouncer', { daily_request_limit: 5, monthly_request_limit: 200 }, { db });
  await assert.rejects(meteredBouncerEmailVerify({
    email: 'x@example.com',
    apiKey: 'k',
    spend: spend(),
    fetchImpl: async () => { http++; return { ok: true, status: 200, json: async () => ({}) }; },
  }), (err) => err instanceof ApiSpendError && err.code === 'bouncer_tenant_required');
  assert.equal(http, 0);
});