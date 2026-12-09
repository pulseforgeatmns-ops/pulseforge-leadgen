'use strict';

const assert = require('node:assert/strict');
const { test } = require('node:test');
const llm = require('../utils/llmMessages');
const { createPaigeOpenAIClient } = require('../utils/paigeOpenAIWriter');
const { EDITORIAL_INTELLIGENCE_V2, withPaigeEditorialIntelligence } = require('../utils/paigeWriting');
const { composeGovernedOutreach } = require('../services/paigeGovernedOutreachComposer');

test('editorial layer preserves purpose, evidence, recipient value, relationship, and output format', () => {
  const prompt = withPaigeEditorialIntelligence('Return JSON only.');
  assert.ok(prompt.startsWith('Return JSON only.\n\n'));
  for (const point of ['Preserve intent', 'Understand the recipient', 'Contribute value',
    'Judge context', 'Write naturally', 'Respect the relationship', 'Exercise restraint',
    'never facts', 'generic congratulations', 'urgency', 'meeting request is not the default',
    'not a template', 'requested output format']) {
    assert.ok(EDITORIAL_INTELLIGENCE_V2.includes(point), point);
  }
  assert.ok(!/mandatory opening|fixed paragraph|three-part rhetorical/i.test(EDITORIAL_INTELLIGENCE_V2));
  assert.match(EDITORIAL_INTELLIGENCE_V2, /paired can\/cannot claims.*manufacture emphasis/);
  assert.match(EDITORIAL_INTELLIGENCE_V2, /concrete context and varied sentences/);
  assert.match(EDITORIAL_INTELLIGENCE_V2, /keep contrasts that genuinely clarify/);
  assert.match(EDITORIAL_INTELLIGENCE_V2, /Do not replace one fixed structure with another/);
});

test('Paige Sol activation fails before any provider construction when disabled', async () => {
  let constructed = false;
  const client = llm.forAgent('paige', { env: { OPENAI_API_KEY: 'synthetic' },
    deps: { createPaigeOpenAIClient: () => { constructed = true; throw Error('unexpected'); } } });
  await assert.rejects(client.messages.create({ model: 'gpt-6.2-sol', max_tokens: 10, messages: [] }),
    { code: 'paige_sol_writer_not_activated' });
  assert.equal(constructed, false);
});

test('only Paige routes approved GPT writer models to OpenAI', async () => {
  const calls = [];
  const fake = { messages: { create: async params => {
    calls.push(params); return { model: params.model, content: [{ type: 'text', text: 'draft' }] };
  } } };
  const client = llm.forAgent('paige', { env: { PAIGE_SOL_WRITER_ENABLED: 'true', OPENAI_API_KEY: 'synthetic' },
    deps: { createPaigeOpenAIClient: () => fake } });
  assert.equal((await client.messages.create({ model: 'gpt-6.2-sol', max_tokens: 10, messages: [] })).content[0].text, 'draft');
  assert.equal((await client.messages.create({ model: 'gpt-6.1-terra', max_tokens: 10, messages: [] })).content[0].text, 'draft');
  assert.deepEqual(calls.map(call => call.model), ['gpt-6.2-sol', 'gpt-6.1-terra']);
  const other = llm.forAgent('riley', { env: { LLM_PROVIDER_RILEY: 'openai', PAIGE_SOL_WRITER_ENABLED: 'true' } });
  await assert.rejects(other.messages.create({ model: 'gpt-6.2-sol', max_tokens: 10, messages: [] }),
    { code: 'llm_provider_invalid' });
});

test('OpenAI adapter sends a bounded, stored-off response request and rejects unverified output', async () => {
  const requests = [];
  const client = createPaigeOpenAIClient({ apiKey: 'synthetic', tenantId: 10,
    env: { PAIGE_OPENAI_PRICING_APPROVED_MODELS: 'gpt-6.2-sol' },
    reserve: async () => 'reservation-1', settle: async () => true,
    fetchImpl: async (url, init) => {
    requests.push({ url, init });
    return { ok: true, json: async () => ({ id: 'res-1', model: 'gpt-6.2-sol', status: 'completed',
      output: [{ type: 'message', content: [{ type: 'output_text', text: 'A useful draft' }] }],
      usage: { input_tokens: 21, output_tokens: 8 } }) };
  } });
  const result = await client.messages.create({ model: 'gpt-6.2-sol', max_tokens: 900,
    system: 'Ground in evidence.', messages: [{ role: 'user', content: 'Write the email.' }] });
  const body = JSON.parse(requests[0].init.body);
  assert.equal(requests[0].url, 'https://api.openai.com/v1/responses');
  assert.deepEqual({ model: body.model, instructions: body.instructions, input: body.input,
    max_output_tokens: body.max_output_tokens, store: body.store, tools: body.tools },
  { model: 'gpt-6.2-sol', instructions: 'Ground in evidence.',
    input: [{ role: 'user', content: 'Write the email.' }], max_output_tokens: 900, store: false, tools: [] });
  assert.equal(result.content[0].text, 'A useful draft');
  assert.deepEqual(result.usage, { input_tokens: 21, output_tokens: 8 });
  const mismatch = createPaigeOpenAIClient({ apiKey: 'synthetic', tenantId: 10,
    env: { PAIGE_OPENAI_PRICING_APPROVED_MODELS: 'gpt-6.2-sol' },
    reserve: async () => 'reservation-2', settle: async () => true,
    fetchImpl: async () => ({ ok: true,
    json: async () => ({ model: 'gpt-6.1-terra', status: 'completed', output: [] }) }) });
  await assert.rejects(mismatch.messages.create({ model: 'gpt-6.2-sol', max_tokens: 10, messages: [] }),
    { code: 'paige_openai_response_unverified' });
});

test('governed outreach uses the same editorial layer and explicit Sol writer without sending', async () => {
  let request;
  const result = await composeGovernedOutreach({ tenantId: '10', company: { name: 'Synthetic Company' },
    commercialObjective: 'start_quote_conversation' }, { env: {
      PAIGE_WRITER_MODEL: 'gpt-6.2-sol', PAIGE_SOL_WRITER_ENABLED: 'true', OPENAI_API_KEY: 'synthetic',
    }, deps: { createPaigeOpenAIClient: () => ({ messages: { create: async params => {
      request = params;
      return { model: params.model, content: [{ type: 'text', text: JSON.stringify({
        subject: 'Written scope', body: 'Could a written cleaning scope help your next vendor review?',
      }) }] };
    } } }) } });
  assert.equal(result.ok, true);
  assert.equal(request.model, 'gpt-6.2-sol');
  assert.ok(request.system.includes(EDITORIAL_INTELLIGENCE_V2));
  assert.match(request.system, /Return JSON only/);
  assert.equal(result.model, 'gpt-6.2-sol');
});
