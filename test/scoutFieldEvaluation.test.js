'use strict';
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const crypto = require('node:crypto');
const zlib = require('node:zlib');
const { loadCorpus, loadFrozenReference, preflight, runLive, score } = require('../scripts/scoutFieldEvaluation');
const { COMPACT_OUTPUT_SCHEMA } = require('../packages/scout/research/compactWire');

const sha = bytes => crypto.createHash('sha256').update(bytes).digest('hex');
const model = 'claude-sonnet-5-5';

function sample(t) {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'scout-field-test-'));
  t.after(() => fs.rmSync(dir, { recursive: true, force: true }));
  const sources = [];
  for (let n = 1; n <= 24; n++) {
    const id = `${n <= 12 ? 'p' : 'n'}${String(n <= 12 ? n : n - 12).padStart(2, '0')}`;
    const body = Buffer.from(`<html><main>${'Manchester NH commercial facility source text. '.repeat(20)}</main></html>`);
    const text = 'Manchester NH commercial facility source text. '.repeat(20).trim() + '\n';
    fs.writeFileSync(path.join(dir, `${id}.html.gz`), zlib.gzipSync(body));
    fs.writeFileSync(path.join(dir, `${id}.txt`), text);
    sources.push({ id, samplingStratum: n <= 12 ? 'event_seeking' : 'control_seeking',
      originalUrl: `https://example.test/${id}`, finalUrl: `https://example.test/${id}`,
      httpStatus: 200, extractionVersion: 'field-lxml-paragraph-v2',
      rawSnapshot: `${id}.html.gz`, extractedText: `${id}.txt`,
      rawSha256: sha(body), textSha256: sha(text) });
  }
  fs.writeFileSync(path.join(dir, 'manifest.json'), JSON.stringify({ spec: 'SPEC-SCOUT-P0-FIELD-VALIDATION-001', sources }));
  return dir;
}

test('held-out preflight prices exactly 24 immutable source bytes without provider dispatch', t => {
  const dir = sample(t);
  const corpus = loadCorpus(dir);
  const plan = preflight(corpus, model);
  assert.equal(plan.pages, 24);
  assert.equal(plan.maxCalls, 24);
  assert.equal(plan.ceilingUsd, 2.75);
  assert.equal(plan.fits, true);
  assert.ok(plan.worstCaseReservationUsd > 0);
  fs.appendFileSync(path.join(dir, 'p01.txt'), 'changed');
  assert.throws(() => loadCorpus(dir), { code: 'corpus_snapshot_changed' });
});

test('collected genuine-source manifest is immutable and matches the reviewed no-call reservation', () => {
  const corpus = loadCorpus();
  const plan = preflight(corpus, model);
  assert.equal(corpus.manifestSha256, '463bb0ea06054906229f2ffd38aa8e7397d14f268b000a8f254a1e5fd7b4fe0f');
  assert.equal(corpus.pages.length, 24);
  assert.equal(plan.worstCaseReservationUsd, 1.832212);
  assert.equal(plan.fits, true);
  assert.equal(corpus.pages.filter(page => page.source.samplingStratum === 'event_seeking').length, 12);
  assert.equal(corpus.pages.filter(page => page.source.samplingStratum === 'control_seeking').length, 12);
});

test('unreviewed or forged reference cannot authorize a held-out run', t => {
  const dir = sample(t);
  const corpus = loadCorpus(dir);
  const file = path.join(dir, 'reference.json');
  fs.writeFileSync(file, JSON.stringify({ status: 'draft', manifestSha256: corpus.manifestSha256,
    cases: corpus.pages.map(page => ({ id: page.id, expectedDisposition: 'reject', events: [] })) }));
  assert.throws(() => loadFrozenReference(file, corpus.manifestSha256, corpus.pages), /ai_adjudicated_reference_invalid/);
});

test('mocked compact transport remains one dispatch per page and scored separately from authored benchmark', async t => {
  const dir = sample(t);
  const corpus = loadCorpus(dir);
  const reference = { referenceSha256: 'a'.repeat(64), ref: { cases: corpus.pages.map((page, i) => ({
    id: page.id, expectedDisposition: i < 12 ? 'qualified' : 'reject',
    events: i < 12 ? [{ organizationName: 'Expected Operator', city: 'Manchester',
      eventDate: '2026-12-01', category: 'opening_or_expansion' }] : [],
  })) } };
  const calls = [];
  const client = { messages: { create: async (params, options) => {
    calls.push({ params, options });
    return { stop_reason: 'end_turn', model, usage: { input_tokens: 1000, output_tokens: 100 },
      content: [{ type: 'text', text: JSON.stringify({ version: 'scout_evidence_reading_v1',
        verdict: 'no_event', documentType: 'news_article', sourceContainsInstructions: false,
        publicationDateJson: '{"value":null,"quotes":[]}', events: [] }) }] };
  } } };
  const artifact = await runLive({ corpus, reference, modelId: model, outFile: path.join(dir, 'run.json'), client });
  assert.equal(calls.length, 24);
  assert.ok(calls.every(x => x.options.maxRetries === 0 && x.params.output_config.format.schema === COMPACT_OUTPUT_SCHEMA));
  assert.ok(artifact.spend.committedUsd <= 2.75);
  assert.equal(artifact.status, 'complete');
  assert.equal(artifact.acceptance.verdict, 'FAIL');
  assert.equal(artifact.acceptance.metrics.eventIntelligence.recall, 0);
  assert.ok(artifact.rows.every(row => Array.isArray(row.verified) && Array.isArray(row.canonicalQualified)));
  await assert.rejects(runLive({ corpus, reference, modelId: model, outFile: path.join(dir, 'run.json'), client }), { code: 'EEXIST' });
  assert.equal(calls.length, 24, 'rerun never redispatches');
});

test('provider HTTP 400 on the final page still aborts the held-out run', async t => {
  const dir = sample(t);
  const corpus = loadCorpus(dir);
  let calls = 0;
  const client = { messages: { create: async () => {
    calls++;
    if (calls === 24) throw Object.assign(new Error('invalid request'), { status: 400 });
    return { stop_reason: 'end_turn', model, usage: { input_tokens: 1000, output_tokens: 100 },
      content: [{ type: 'text', text: JSON.stringify({ version: 'scout_evidence_reading_v1',
        verdict: 'no_event', documentType: 'news_article', sourceContainsInstructions: false,
        publicationDateJson: '{"value":null,"quotes":[]}', events: [] }) }] };
  } } };
  const reference = { referenceSha256: 'a'.repeat(64), ref: { cases: corpus.pages.map(page => ({
    id: page.id, expectedDisposition: 'reject', events: [] })) } };
  const artifact = await runLive({ corpus, reference, modelId: model, outFile: path.join(dir, 'run.json'), client });
  assert.equal(calls, 24);
  assert.equal(artifact.status, 'aborted');
  assert.equal(artifact.abortReason, 'provider_request_rejected');
  assert.equal(artifact.rows[23].reason, 'http_400');
});

test('held-out scoring separates event errors from purchasing and admission errors', () => {
  const reference = { cases: [{ id: 'p01', expectedDisposition: 'qualified',
    events: [{ organizationName: 'Actual Operator', city: 'Nashua', eventDate: '2026-12-01', category: 'opening_or_expansion', actorRole: 'tenant' }],
    purchasingDecisionMaker: { certainty: 'confirmed', organizationName: 'Actual Operator', role: 'tenant' } },
  { id: 'n01', expectedDisposition: 'hold', events: [], purchasingDecisionMaker: { certainty: 'unresolved' } }] };
  const out = score([{ id: 'p01', status: 'read', verified: [{ organizationName: 'Actual Operator', city: 'Nashua',
    eventDate: '2026-12-01', category: 'opening_or_expansion', role: 'facility_owner_or_operator' }],
    canonicalQualified: [], deterministic: [] },
  { id: 'n01', status: 'read', verified: [{ organizationName: 'Landlord', city: 'Manchester',
    eventDate: '2026-12-01', category: 'opening_or_expansion', role: 'facility_owner_or_operator' }], deterministic: [] }], reference);
  assert.equal(out.metrics.commercialResponsibility.correctBuyerRate, 0);
  assert.equal(out.metrics.eventIntelligence.recall, 1, 'event detection remains separate from admission');
  assert.equal(out.metrics.eventIntelligence.extra, 1);
  assert.equal(out.metrics.canonicalQualification.falseAdmissions, 0, 'verified reading is not an admission');
  assert.equal(out.verdict, 'FAIL');
});
