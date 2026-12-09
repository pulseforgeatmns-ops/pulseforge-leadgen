'use strict';

const assert = require('node:assert/strict');
const { test } = require('node:test');
const { createPaigeOpenAIClient } = require('../utils/paigeOpenAIWriter');
const { reserveApiCall, settleApiCall, updateApiPolicy } = require('../utils/apiSpendControl');
const llm = require('../utils/llmMessages');
const { buildReport } = require('../services/apiUsageService');

const approved = { PAIGE_OPENAI_PRICING_APPROVED_MODELS: 'gpt-6.2-sol' };
const params = { model: 'gpt-6.2-sol', max_tokens: 100, system: 'Write clearly.',
  messages: [{ role: 'user', content: 'A grounded draft.' }] };
const body = { id: 'response-1', model: 'gpt-6.2-sol', status: 'completed',
  usage: { input_tokens: 20, output_tokens: 10 },
  output: [{ content: [{ type: 'output_text', text: 'Draft' }] }] };

function ledger({ policy = { daily_usd_limit: 0.01, monthly_usd_limit: 0.1,
  updated_by: 'operator', paused: false }, tenants = [10, 11] } = {}) {
  const rows = [];
  const db = {
    connect: async () => ({ query: db.query, release() {} }),
    async query(sql, args = []) {
      if (/^SELECT id,provider/.test(sql) || /^SELECT provider,paused/.test(sql) ||
          /^(BEGIN|COMMIT|ROLLBACK|SET LOCAL|SELECT pg_advisory)/.test(sql)) return { rows: [] };
      if (sql.startsWith('--')) return { rows: [] };
      if (sql.startsWith('SELECT * FROM api_spend_policies')) return { rows: policy ? [policy] : [] };
      if (sql.startsWith('SELECT id FROM clients')) return { rows: tenants.includes(args[0]) ? [{ id: args[0] }] : [] };
      if (sql.includes('AS daily_calls')) {
        const own = rows.filter(r => r.provider === args[0] && r.tenantId === args[1]);
        const sum = own.reduce((total, r) => total + (r.actual ?? r.reserved), 0);
        return { rows: [{ daily_calls: own.length, monthly_calls: own.length,
          daily_usd: sum, monthly_usd: sum, daily_unknown: 0, monthly_unknown: 0 }] };
      }
      if (sql.startsWith('INSERT INTO api_usage_events')) {
        rows.push({ id: args[0], provider: args[1], agent: args[2], tenantId: args[3],
          model: args[6], status: 'reserved', reserved: args[7] });
        return { rowCount: 1, rows: [] };
      }
      if (sql.startsWith('UPDATE api_usage_events')) {
        const row = rows.find(r => r.id === args[0] && r.status === 'reserved');
        if (!row) return { rowCount: 0 };
        row.status = args[1]; row.actual = args[2]; row.usage = JSON.parse(args[3]);
        return { rowCount: 1 };
      }
      throw Error(`unexpected SQL: ${sql.slice(0, 80)}`);
    },
  };
  return { db, rows };
}

function client({ db, fetchImpl = async () => ({ ok: true, status: 200, json: async () => body }),
  tenantId = 10, env = approved, reserve = reserveApiCall, settle = settleApiCall } = {}) {
  return createPaigeOpenAIClient({ apiKey: 'synthetic', tenantId, env, db, reserve: (m, o) => reserve(m, { ...o, existingSchemaOnly: true }),
    settle, fetchImpl });
}

test('Paige reserves under its tenant and settles provider usage at approved Sol rates', async () => {
  const { db, rows } = ledger(); let calls = 0;
  const result = await client({ db, fetchImpl: async () => { calls++; assert.equal(rows[0].status, 'reserved');
    return { ok: true, status: 200, json: async () => body }; } }).messages.create(params);
  assert.equal(calls, 1); assert.equal(result.content[0].text, 'Draft');
  assert.deepEqual({ provider: rows[0].provider, agent: rows[0].agent, tenantId: rows[0].tenantId,
    model: rows[0].model, status: rows[0].status, actual: rows[0].actual, usage: rows[0].usage },
  { provider: 'openai', agent: 'paige', tenantId: 10, model: 'gpt-6.2-sol', status: 'ok',
    actual: 0.00014, usage: { input_tokens: 20, output_tokens: 10 } });
  assert.equal(await settleApiCall(rows[0].id, { status: 'ok', estimatedUsd: 0 }, { db }), false);
  assert.equal(rows[0].actual, 0.00014);
});

test('budget ceiling and missing policy reject before the provider call', async () => {
  for (const policy of [{ daily_usd_limit: 0.00001, monthly_usd_limit: 0.1, updated_by: 'operator' }, null,
    { daily_usd_limit: null, monthly_usd_limit: 0.1, updated_by: 'operator' }]) {
    const { db, rows } = ledger({ policy }); let calls = 0;
    await assert.rejects(client({ db, fetchImpl: async () => { calls++; } }).messages.create(params));
    assert.equal(calls, 0); assert.equal(rows.length, 0);
  }
});

test('Max cannot create the initial OpenAI spending authority', async () => {
  const { db } = ledger({ policy: null });
  await assert.rejects(updateApiPolicy('openai', { daily_usd_limit: 1, monthly_usd_limit: 10 },
    { actor: 'max', db }), { code: 'openai_operator_policy_required' });
});

test('unapproved pricing, unknown tenant, and mismatched tenant context fail closed', async () => {
  const { db, rows } = ledger(); let calls = 0;
  const fetchImpl = async () => { calls++; };
  await assert.rejects(client({ db, env: {}, fetchImpl }).messages.create(params),
    { code: 'paige_openai_pricing_unapproved' });
  await assert.rejects(client({ db, tenantId: 12, fetchImpl }).messages.create(params),
    { code: 'openai_tenant_unknown' });
  await assert.rejects(client({ db, fetchImpl }).messages.create(params, { apiUsageContext: { tenantId: 11 } }),
    { code: 'paige_openai_tenant_unverified' });
  assert.equal(calls, 0); assert.equal(rows.length, 0);
});

test('different tenants have separate reserved totals under the existing policy', async () => {
  const { db, rows } = ledger({ policy: { daily_usd_limit: 0.012,
    monthly_usd_limit: 0.012, updated_by: 'operator' } });
  const timeout = async () => { throw Error('timeout'); };
  await assert.rejects(client({ db, fetchImpl: timeout }).messages.create(params), /timeout/);
  await assert.rejects(client({ db, fetchImpl: timeout }).messages.create(params), { code: 'api_daily_usd_limit' });
  await assert.rejects(client({ db, tenantId: 11, fetchImpl: timeout }).messages.create(params), /timeout/);
  assert.deepEqual(rows.map(r => [r.tenantId, r.status]), [[10, 'reserved'], [11, 'reserved']]);
});

test('timeout, missing usage, and mismatched model leave reservations unresolved without retry', async () => {
  for (const fetchImpl of [async () => { throw Error('timeout'); },
    async () => ({ ok: true, json: async () => ({ ...body, usage: null }) }),
    async () => ({ ok: true, json: async () => ({ ...body, model: 'gpt-6.1-terra' }) })]) {
    const { db, rows } = ledger(); let calls = 0;
    await assert.rejects(client({ db, fetchImpl: async (...args) => { calls++; return fetchImpl(...args); } }).messages.create(params));
    assert.equal(calls, 1); assert.equal(rows[0].status, 'reserved');
  }
});

test('disabled flag, no fallback, and other specialists keep their existing routing', async () => {
  let constructed = 0;
  const paige = llm.forAgent('paige', { env: { OPENAI_API_KEY: 'synthetic' },
    deps: { createPaigeOpenAIClient: () => { constructed++; throw Error('unexpected'); } } });
  await assert.rejects(paige.messages.create(params), { code: 'paige_sol_writer_not_activated' });
  assert.equal(constructed, 0);
  const other = llm.forAgent('riley', { env: { LLM_PROVIDER_RILEY: 'openai', PAIGE_SOL_WRITER_ENABLED: 'true' } });
  await assert.rejects(other.messages.create(params), { code: 'llm_provider_invalid' });
  const { db, rows } = ledger();
  await assert.rejects(client({ db, fetchImpl: async () => ({ ok: true, json: async () => ({ ...body, model: 'gpt-6.1-terra' }) }) }).messages.create(params),
    { code: 'paige_openai_response_unverified' });
  assert.equal(rows[0].model, 'gpt-6.2-sol');
});

test('the canonical usage report exposes OpenAI policy and tenant-attributed spend', () => {
  const now = new Date('2026-12-09T18:00:00Z');
  const report = buildReport({ rows: [{ day: '2026-12-09', in_requested: true, provider: 'openai',
    agent_name: 'paige', tenant_id: 10, model: 'gpt-6.2-sol', status: 'ok', requests: 1,
    known_gross_usd: 0.00014, unknown_cost_requests: 0 }],
  policies: [{ provider: 'openai', daily_usd_limit: 1, monthly_usd_limit: 10 }],
  availability: { events: true, policies: true }, earliest: { openai: now.toISOString() },
  requestedSince: '2026-12-08T18:00:00.000Z', until: now.toISOString(), now });
  assert.equal(report.providers.find(p => p.provider === 'openai').requested.estimatedGrossUsd, 0.00014);
  assert.equal(report.byTenant.find(t => t.name === 10).knownGrossUsd, 0.00014);
});
