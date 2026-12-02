'use strict';

const assert = require('node:assert/strict');
const { test, describe } = require('node:test');
const llm = require('../utils/llmMessages');
const { createGeminiClient } = require('../utils/meteredGemini');

function geminiFetch(text, calls) {
  return async (url, init) => {
    calls.push({ url, body: JSON.parse(init.body), headers: init.headers });
    return { ok: true, status: 200, headers: { get: () => null },
      json: async () => ({ candidates: [{ content: { parts: [{ text }] }, finishReason: 'STOP' }],
        usageMetadata: { promptTokenCount: 12, candidatesTokenCount: 5 } }) };
  };
}

function seam({ text = '{"classification":"interested"}', env = {}, calls = [], ledger = [] } = {}) {
  const reserve = async (r) => { ledger.push(['reserve', r]); return 'res-1'; };
  const settle = async (id, s) => { ledger.push(['settle', id, s]); };
  let anthropicBuilt = 0;
  const client = llm.forAgent('riley', {
    env: { GEMINI_API_KEY: 'test-key', ...env },
    anthropicFactory: () => { anthropicBuilt += 1; return class { constructor() { this.messages = { create: async () => ({ content: [{ type: 'text', text: 'anthropic' }] }) }; } }; },
    deps: { createGeminiClient: (o) => createGeminiClient({ ...o, fetchImpl: geminiFetch(text, calls), reserve, settle }) },
  });
  return { client, calls, ledger, anthropicBuilt: () => anthropicBuilt };
}

describe('llmMessages provider seam', () => {
  test('defaults to Gemini, maps request and returns Anthropic-shaped response', async () => {
    const t = seam();
    const res = await t.client.messages.create({ model: 'claude-sonnet-4-6', max_tokens: 500, system: 'sys', messages: [{ role: 'user', content: 'hi' }] });
    assert.equal(res.content[0].type, 'text');
    assert.equal(res.content[0].text, '{"classification":"interested"}');
    assert.deepEqual(res.usage, { input_tokens: 12, output_tokens: 5 });
    assert.equal(t.calls[0].body.generationConfig.maxOutputTokens, 500);
    assert.equal(t.calls[0].body.systemInstruction.parts[0].text, 'sys');
    assert.match(t.calls[0].url, /gemini-3\.1-flash-lite/);
    assert.ok(!/claude/.test(t.calls[0].url));
  });

  test('never builds Anthropic when provider is gemini', async () => {
    const t = seam();
    await t.client.messages.create({ max_tokens: 10, messages: [{ role: 'user', content: 'x' }] });
    assert.equal(t.anthropicBuilt(), 0);
  });

  test('reserves before and settles after each Gemini call', async () => {
    const t = seam();
    await t.client.messages.create({ max_tokens: 10, messages: [{ role: 'user', content: 'x' }] });
    assert.deepEqual(t.ledger.map(e => e[0]), ['reserve', 'settle']);
    assert.equal(t.ledger[0][1].provider, 'google_gemini');
    assert.equal(t.ledger[0][1].agentName, 'riley');
  });

  test('empty or malformed model output yields empty content, not a throw', async () => {
    const t = seam({ text: '' });
    const res = await t.client.messages.create({ max_tokens: 10, messages: [{ role: 'user', content: 'x' }] });
    assert.deepEqual(res.content, []);
    const t2 = seam({ text: 'not json at all' });
    const r2 = await t2.client.messages.create({ max_tokens: 10, messages: [{ role: 'user', content: 'x' }] });
    assert.equal(r2.content[0].text, 'not json at all');
  });

  test('missing GEMINI_API_KEY fails closed', async () => {
    const client = llm.forAgent('riley', { env: {} });
    await assert.rejects(client.messages.create({ max_tokens: 1, messages: [] }), { code: 'llm_provider_unavailable' });
  });

  test('invalid provider is rejected', async () => {
    const client = llm.forAgent('riley', { env: { LLM_PROVIDER_RILEY: 'openai' } });
    await assert.rejects(client.messages.create({ max_tokens: 1, messages: [] }), { code: 'llm_provider_invalid' });
  });

  test('anthropic is used only when explicitly selected', async () => {
    const t = seam({ env: { LLM_PROVIDER_RILEY: 'anthropic' } });
    const res = await t.client.messages.create({ max_tokens: 1, messages: [] });
    assert.equal(res.content[0].text, 'anthropic');
    assert.equal(t.anthropicBuilt(), 1);
    assert.equal(t.calls.length, 0);
  });
});
