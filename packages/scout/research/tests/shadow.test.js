'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const { createEvidenceReader } = require('../EvidenceReader');
const { createAnthropicReaderProvider } = require('../providers');
const { createShadowReader, resolveShadowConfig, compare } = require('../ShadowEvidenceReader');
const { investigateSerpHit } = require('../../../../services/anchorTriggerEventSourceInvestigation');
const { fakeClient, memoryBudget, MODEL } = require('../eval/runEvaluation');
const { CASES, NOW } = require('../eval/corpusIndex');

// The page fetch stamps a real-clock observedAt; everything else must be identical.
const stable = (v) => JSON.parse(JSON.stringify(v, (k, x) => (k === 'observedAt' ? 'T' : x)));
const byId = (id) => CASES.find((x) => x.id === id);
const response = (body) => ({ stop_reason: 'end_turn', model: MODEL, usage: { input_tokens: 2000, output_tokens: 500 }, content: [{ type: 'text', text: JSON.stringify(body) }] });
const shadowFor = (c, { sink } = {}) => createShadowReader({
  reader: createEvidenceReader({ provider: createAnthropicReaderProvider({ client: fakeClient(async () => response(c.honest)) }), model: MODEL, budget: memoryBudget() }),
  sink, now: () => NOW,
});

test('shadow record is observational: never admitted, no page text, deterministic vs intelligence compared', async () => {
  const c = byId('g02_dateline_multi_paragraph');
  const seen = [];
  const rec = await shadowFor(c, { sink: async (r) => { seen.push(r); } })({ page: { pageText: c.pageText, finalUrl: 'https://example.test/a' }, category: c.category });
  assert.equal(rec.shadow, true);
  assert.equal(rec.admitted, false);
  assert.equal(rec.deterministic.found, false);
  assert.equal(rec.intelligence.status, 'read');
  assert.equal(rec.agreement, 'intelligence_only');
  assert.equal(seen.length, 1);
  assert.ok(!JSON.stringify(rec).includes('Northeast Cold Storage, a regional'), 'record carries no page text or quotes');
  assert.match(rec.pageKey, /^[0-9a-f]{16}$/);
});

test('agreement classes', async () => {
  const g1 = byId('g01_single_sentence');
  const rec = await shadowFor(g1)({ page: { pageText: g1.pageText, finalUrl: 'u' }, category: g1.category });
  assert.equal(rec.agreement, 'agree');
  const neg = byId('n05_contractor_is_not_buyer');
  const rec2 = await shadowFor(neg)({ page: { pageText: neg.pageText, finalUrl: 'u' }, category: neg.category });
  assert.equal(rec2.agreement, 'deterministic_only', 'the regex reader admits a contractor the intelligence pipeline refuses');
  assert.equal(compare({ found: false }, { status: 'degraded', events: [] }), 'intelligence_degraded');
});

test('a failing sink or reader never throws into research', async () => {
  const c = byId('g01_single_sentence');
  const boom = createShadowReader({ reader: { read: async () => { throw Object.assign(new Error('x'), { code: 'kaput' }); } }, sink: async () => { throw new Error('sink'); }, now: () => NOW });
  const rec = await boom({ page: { pageText: c.pageText, finalUrl: 'u' }, category: c.category });
  assert.equal(rec.intelligence.status, 'degraded');
  assert.equal(rec.intelligence.reason, 'reader_exception:kaput');
  assert.equal(rec.admitted, false);
});

test('shadow is default-off and needs both an explicit flag and an explicit model', () => {
  assert.deepEqual(resolveShadowConfig({}), { enabled: false, model: null, flag: false });
  assert.equal(resolveShadowConfig({ SCOUT_EVIDENCE_READER_SHADOW: 'true' }).enabled, false);
  assert.equal(resolveShadowConfig({ SCOUT_EVIDENCE_READER_MODEL: 'claude-sonnet-5-5' }).enabled, false);
  assert.equal(resolveShadowConfig({ SCOUT_EVIDENCE_READER_SHADOW: 'true', SCOUT_EVIDENCE_READER_MODEL: 'claude-sonnet-5-5' }).enabled, true);
});

test('production seam: with or without a shadow reader, extraction, candidates and rejections are identical', async () => {
  const cases = ['g01_single_sentence', 'g02_dateline_multi_paragraph', 'n05_contractor_is_not_buyer'];
  for (const id of cases) {
    const c = byId(id);
    const hit = { link: 'https://example.test/page', title: 'News', snippet: 'opened a new warehouse inspection occupancy' };
    const fetchPage = async () => ({ ok: true, status: 200, url: 'https://example.test/page', text: c.pageText });
    const base = await investigateSerpHit(hit, { triggerCategory: c.category, fetchPage, freshness: { now: NOW } });
    let calls = 0;
    const withShadow = await investigateSerpHit(hit, { triggerCategory: c.category, fetchPage, freshness: { now: NOW },
      shadowReader: async () => { calls += 1; return { shadow: true, admitted: false }; } });
    const { shadowReading, ...rest } = withShadow;
    assert.equal(calls, 1, id);
    assert.deepEqual(stable(rest), stable(base), id);
    assert.equal(shadowReading ? shadowReading.admitted : undefined, false);
    const throwing = await investigateSerpHit(hit, { triggerCategory: c.category, fetchPage, freshness: { now: NOW }, shadowReader: async () => { throw new Error('boom'); } });
    assert.deepEqual(stable(throwing), stable(base), `${id}: a failing shadow reader changes nothing`);
  }
});
