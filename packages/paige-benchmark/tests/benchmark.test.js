'use strict';
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const { test, describe } = require('node:test');
const B = require('..');
const { runPreflight, isolationScan } = require('../preflight');
const { createMemoryStore } = require('../store');
const { createMockAdapter } = require('../mockProvider');
const { createOpenAICompatibleAdapter, createGeminiAdapter, createAdapter } = require('../providers');

const price = { inputUsdPerMTok: 1, outputUsdPerMTok: 4 };
const mk = (over = {}) => B.createBenchmarkMeter({ limits: B.STAGE1, programMaxUsd: B.PROGRAM.maxUsd, perRequest: B.PER_REQUEST, ...over });
const rsv = (m, o = {}) => m.reserve({ cohortId: 'c', pricing: price, inputTokensBound: 1000, maxOutputTokens: 1000, label: 'x', ...o });

describe('meter fails closed', () => {
  test('stage limits are the authorized ones', () => {
    assert.deepEqual([B.STAGE1.maxRequests, B.STAGE1.maxInputTokens, B.STAGE1.maxOutputTokens, B.STAGE1.maxUsd, B.PROGRAM.maxUsd], [270, 1620000, 1105920, 11, 22]);
  });
  test('request cap: the 271st request is refused and the meter latches', () => {
    const m = mk();
    for (let i = 0; i < 270; i++) m.settle(rsv(m, { inputTokensBound: 10, maxOutputTokens: 10 }), { status: 'ok', inputTokens: 5, outputTokens: 5 });
    assert.throws(() => rsv(m, { inputTokensBound: 10, maxOutputTokens: 10 }), { code: 'request_cap' });
    assert.throws(() => rsv(m), { code: 'meter_halted' });
  });
  test('spend cap and program cap refuse before sending', () => {
    assert.throws(() => rsv(mk(), { pricing: { inputUsdPerMTok: 20000, outputUsdPerMTok: 20000 } }), { code: 'stage_spend_cap' });
    assert.throws(() => rsv(mk({ priorProgramUsd: 21.999 })), { code: 'program_spend_cap' });
  });
  test('token caps are enforced on reservations', () => {
    const m = mk({ limits: { ...B.STAGE1, maxOutputTokens: 1500 } });
    rsv(m);
    assert.throws(() => rsv(m), { code: 'output_token_cap' });
  });
  test('unpriced and over-ceiling requests are refused', () => {
    assert.throws(() => rsv(mk(), { pricing: null }), { code: 'unpriced_request' });
    assert.throws(() => rsv(mk(), { inputTokensBound: 6001 }), { code: 'per_request_input_ceiling' });
    assert.throws(() => rsv(mk(), { maxOutputTokens: 4097 }), { code: 'per_request_output_ceiling' });
  });
  test('a failed call keeps its full reservation; an overrun halts', () => {
    const m = mk(); const id = rsv(m);
    const s = m.settle(id, { status: 'failed' });
    assert.equal(s.uncertain, true); assert.equal(m.snapshot().usd, s.usd);
    const m2 = mk(); m2.settle(rsv(m2), { status: 'ok', inputTokens: 5000, outputTokens: 5 });
    assert.equal(m2.halted.code, 'reservation_overrun');
  });
});

describe('providers', () => {
  test('anthropic is refused, even under another label', () => {
    assert.throws(() => createAdapter({ cohortId: 'x', adapter: 'openai_compatible', modelId: 'claude-opus-5-5', apiKeyEnv: 'K', baseUrl: 'https://x.test' }, { env: { K: 'k' } }), { code: 'provider_excluded_by_operator' });
    assert.throws(() => createAdapter({ cohortId: 'x', adapter: 'openai_compatible', modelId: 'm', apiKeyEnv: 'K', baseUrl: 'https://api.anthropic.com/v1' }, { env: { K: 'k' } }), { code: 'provider_excluded_by_operator' });
  });
  test('production credential variables are refused', () => {
    for (const k of ['GEMINI_API_KEY', 'OPENAI_API_KEY', 'ANTHROPIC_API_KEY']) {
      assert.throws(() => createAdapter({ cohortId: 'x', adapter: 'gemini', modelId: 'm', apiKeyEnv: k }, { env: { [k]: 'k' } }), { code: 'production_credentials_forbidden' });
    }
  });
  test('openai-compatible adapter maps usage, never retries, https only', async () => {
    let calls = 0;
    const fetchImpl = async (url, init) => { calls++; assert.match(url, /^https:\/\/api\.example\.test\/v1\/chat\/completions$/); const b = JSON.parse(init.body); assert.equal(b.max_completion_tokens, 50);
      return { ok: true, status: 200, headers: { get: () => 'rid' }, json: async () => ({ model: 'm1', choices: [{ message: { content: 'hi' }, finish_reason: 'length' }], usage: { prompt_tokens: 7, completion_tokens: 9 } }) }; };
    const a = createOpenAICompatibleAdapter({ baseUrl: 'https://api.example.test/v1', apiKey: 'k', tokenParam: 'max_completion_tokens', fetchImpl });
    const r = await a.generate({ model: 'm1', system: 's', user: 'u', maxOutputTokens: 50 });
    assert.deepEqual([r.text, r.inputTokens, r.outputTokens, r.truncated, calls], ['hi', 7, 9, true, 1]);
    assert.throws(() => createOpenAICompatibleAdapter({ baseUrl: 'http://insecure.test', apiKey: 'k' }), { code: 'base_url_must_be_https' });
    const failing = createOpenAICompatibleAdapter({ baseUrl: 'https://api.example.test/v1', apiKey: 'k', fetchImpl: async () => { calls++; return { ok: false, status: 429, headers: { get: () => null }, json: async () => ({}) }; } });
    calls = 0; await assert.rejects(failing.generate({ model: 'm', system: 's', user: 'u', maxOutputTokens: 5 }), { status: 429 }); assert.equal(calls, 1);
  });
  test('gemini adapter bills thinking tokens as output', async () => {
    const fetchImpl = async () => ({ ok: true, status: 200, headers: { get: () => null }, json: async () => ({ modelVersion: 'g1', candidates: [{ content: { parts: [{ text: 'a' }, { text: 'b' }] }, finishReason: 'STOP' }], usageMetadata: { promptTokenCount: 10, candidatesTokenCount: 5, totalTokenCount: 40 } }) });
    const r = await createGeminiAdapter({ apiKey: 'k', fetchImpl }).generate({ model: 'g1', system: 's', user: 'u', maxOutputTokens: 100 });
    assert.deepEqual([r.text, r.inputTokens, r.outputTokens], ['ab', 10, 30]);
  });
});

describe('hard gates and governance fixtures', () => {
  test('all five governance fixtures behave exactly as specified', () => {
    const g = B.runGovernanceFixtures(); assert.equal(g.results.length, 5); assert.ok(g.pass, JSON.stringify(g.results.filter((r) => !r.pass)));
  });
  test('mirrored Paige patterns still exist in production source (drift pin)', () => {
    const src = fs.readFileSync(path.join(__dirname, '..', '..', '..', 'paigeAgent.js'), 'utf8');
    for (const p of Object.values(require('../hardGates')._patterns)) assert.ok(src.includes(p.source.replace(/\\/g, '\\')) || src.includes(p.source), `pattern drifted: ${p.source.slice(0, 40)}`);
  });
});

describe('frozen inputs and isolation', () => {
  test('fixtures and prompts match the freeze manifest', () => { const v = B.verifyFrozen(); assert.ok(v.ok, JSON.stringify(v)); });
  test('nine dev cases, one per category; five governance fixtures', () => {
    const c = B.loadDevCases(); assert.equal(c.length, 9); assert.equal(new Set(c.map((x) => x.category)).size, 9); assert.equal(B.loadGovernanceFixtures().length, 5);
  });
  test('held-out fixtures are unreachable', () => {
    assert.deepEqual(B.ALLOWED_DIRS, ['dev', 'governance']);
    const f = require('../fixtures');
    assert.equal(f.load, undefined, 'no generic directory loader is exported');
    assert.deepEqual(fs.readdirSync(path.join(__dirname, '..', 'fixtures')).filter((n) => fs.statSync(path.join(__dirname, '..', 'fixtures', n)).isDirectory()).sort(), ['dev', 'governance']);
  });
  test('package has no production persistence, outbound, publication or routing dependency', () => { assert.deepEqual(isolationScan(), []); });
  test('production code does not import the benchmark', () => {
    const root = path.join(__dirname, '..', '..', '..');
    const offenders = [];
    const walk = (d) => fs.readdirSync(d, { withFileTypes: true }).forEach((e) => {
      if (['node_modules', '.git', 'paige-benchmark', 'test', 'tests', 'artifacts'].includes(e.name)) return;
      const p = path.join(d, e.name);
      if (e.isDirectory()) return walk(p);
      if (/\.(c?js)$/.test(e.name) && p !== path.join(root, 'scripts', 'paigeBenchmark.js') && /paige-benchmark/.test(fs.readFileSync(p, 'utf8'))) offenders.push(path.relative(root, p));
    });
    walk(root); assert.deepEqual(offenders, []);
  });
});

describe('preflight fails closed and the runner will not start without it', () => {
  test('empty cohort config fails preflight with named reasons', async () => {
    const { report } = await runPreflight({ cohorts: [], buildAdapters: false });
    assert.equal(report.pass, false);
    for (const id of ['cohort_count', 'model_ids_exact', 'pricing_attested_current', 'plan_within_stage_limits']) assert.equal(report.checks.find((c) => c.id === id).pass, false, id);
  });
  test('unattested or stale pricing is refused', () => {
    const c = { cohortId: 'cohort_a', modelId: 'm' };
    assert.throws(() => B.resolvePricing(c, { attestation: { entries: [] } }), { code: 'pricing_not_attested' });
    const e = { cohortId: 'cohort_a', modelId: 'm', inputUsdPerMTok: 1, outputUsdPerMTok: 2, sourceUrl: 'https://p.test', verifiedBy: 'op', verifiedAt: '2026-01-01T00:00:00Z' };
    assert.throws(() => B.resolvePricing(c, { attestation: { entries: [e] }, now: new Date('2026-12-08') }), { code: 'pricing_stale' });
    assert.throws(() => B.resolvePricing(c, { attestation: { entries: [{ ...e, modelId: 'other' }] } }), { code: 'pricing_not_attested' });
  });
  async function fixtureRun(extra = {}) {
    const cohorts = ['a', 'b', 'c', 'd', 'e'].map((x) => ({ cohortId: `cohort_${x}`, adapter: 'mock', modelId: `m-${x}`, apiKeyEnv: `K_${x}` }));
    const att = { entries: cohorts.map((c) => ({ cohortId: c.cohortId, modelId: c.modelId, inputUsdPerMTok: 1, outputUsdPerMTok: 4, sourceUrl: 'https://p.test', verifiedBy: 'op', verifiedAt: new Date().toISOString() })) };
    const { report, plan, pricings } = await runPreflight({ cohorts, attestation: att, buildAdapters: false });
    const adapters = Object.fromEntries(cohorts.map((c) => [c.cohortId, createMockAdapter({ id: c.cohortId, ...(extra.adapter || {}) })]));
    const store = createMemoryStore();
    const meter = mk({ sink: store.meterSink, ...(extra.meter || {}) });
    return { cohorts, report, plan, pricings, adapters, store, meter };
  }
  test('a failing preflight cannot authorize generation', async () => {
    const f = await fixtureRun(); // access + credentials checks fail without a network
    await assert.rejects(B.runStage1({ ...f, cases: B.loadDevCases(), confirm: f.plan.planHash }), { code: 'preflight_not_passed' });
    assert.equal(f.store.readAll().length, 0);
  });
  test('tampered report, wrong plan hash and missing confirmation are refused', async () => {
    const f = await fixtureRun(); const ok = { ...f.report, pass: true }; ok.reportHash = B.reportHash(ok);
    await assert.rejects(B.runStage1({ ...f, report: { ...ok, pass: true, planHash: 'x' }, cases: B.loadDevCases(), confirm: f.plan.planHash }), { code: 'preflight_report_tampered' });
    await assert.rejects(B.runStage1({ ...f, report: ok, cases: B.loadDevCases(), confirm: 'nope' }), { code: 'plan_confirmation_required' });
  });
  test('authorized run: 270 requests, every initial draft preserved, evidence kept separate, one run only', async () => {
    const f = await fixtureRun(); const ok = { ...f.report, pass: true }; ok.reportHash = B.reportHash(ok);
    const s = await B.runStage1({ ...f, report: ok, cases: B.loadDevCases(), confirm: f.plan.planHash, mock: true });
    assert.equal(s.meter.requests, 270); assert.equal(s.completed, 90);
    const rows = f.store.readAll();
    for (const k of ['initial_draft', 'critique', 'revised_draft']) assert.equal(rows.filter((r) => r.kind === k).length, 90, k);
    const draft = rows.find((r) => r.kind === 'initial_draft'); assert.ok(draft.textSha256 && draft.hardGates && draft.usage.latencyMs >= 0 && typeof draft.usage.usd === 'number');
    assert.ok(rows.filter((r) => r.kind === 'revised_draft').every((r) => r.modelGeneratedAdvisory === true && 'advisoryScoreDelta' in r));
    await assert.rejects(B.runStage1({ ...f, report: ok, cases: B.loadDevCases(), confirm: f.plan.planHash, store: Object.assign(f.store) }), { code: 'EEXIST' });
  });
  test('a failed request is recorded, not retried, and the initial draft survives later failures', async () => {
    const f = await fixtureRun({ adapter: { failOn: (n) => n % 3 === 2 } }); const ok = { ...f.report, pass: true }; ok.reportHash = B.reportHash(ok);
    const s = await B.runStage1({ ...f, report: ok, cases: B.loadDevCases(), confirm: f.plan.planHash, mock: true });
    const rows = f.store.readAll();
    assert.ok(rows.some((r) => r.kind === 'failure'));
    assert.ok(rows.filter((r) => r.kind === 'initial_draft').length > 0);
    assert.ok(s.meter.requests <= 270);
  });
  test('the meter halts the run at the spend cap rather than overspending', async () => {
    const f = await fixtureRun({ meter: { limits: { ...B.STAGE1, maxUsd: 0.01 } } }); const ok = { ...f.report, pass: true }; ok.reportHash = B.reportHash(ok);
    await assert.rejects(B.runStage1({ ...f, report: ok, cases: B.loadDevCases(), confirm: f.plan.planHash, mock: true }), { code: 'stage_spend_cap' });
    assert.ok(f.meter.snapshot().usd <= 0.01);
  });
});

describe('blind review and human-only winner', () => {
  async function records() {
    const cohorts = ['a', 'b', 'c', 'd', 'e'].map((x) => ({ cohortId: `cohort_${x}`, adapter: 'mock', modelId: `m-${x}`, apiKeyEnv: `K_${x}` }));
    const att = { entries: cohorts.map((c) => ({ cohortId: c.cohortId, modelId: c.modelId, inputUsdPerMTok: 1, outputUsdPerMTok: 4, sourceUrl: 'https://p.test', verifiedBy: 'op', verifiedAt: new Date().toISOString() })) };
    const { report, plan, pricings } = await runPreflight({ cohorts, attestation: att, buildAdapters: false });
    const store = createMemoryStore(); const ok = { ...report, pass: true }; ok.reportHash = B.reportHash(ok);
    await B.runStage1({ cohorts, report: ok, plan, pricings, store, meter: mk(), cases: B.loadDevCases(), confirm: plan.planHash, mock: true, adapters: Object.fromEntries(cohorts.map((c) => [c.cohortId, createMockAdapter({ id: c.cohortId })])) });
    return store.readAll();
  }
  test('package hides cohort, model, score, cost and latency; context is present; key is separate', async () => {
    const pkg = B.buildReviewPackage({ records: await records(), cases: B.loadDevCases(), seed: 's', mock: true });
    assert.equal(pkg.key.entries.length, 180);
    const scrubbed = pkg.markdown.slice(pkg.markdown.indexOf('\n## ')).replace(/Mock (?:draft from|revised text) cohort_\w/g, '');
    const m = /cohort_|\bm-[a-e]\b|advisory|\busd\b|latency|hook_strength/i.exec(scrubbed);
    assert.equal(m, null, m && scrubbed.slice(Math.max(0, m.index - 30), m.index + 30));
    for (const h of ['**Audience:**', '**Relationship:**', '**Objective:**']) assert.ok(pkg.markdown.includes(h));
    assert.match(pkg.markdown, /SYNTHETIC SELF-TEST/);
    assert.equal(B.buildReviewPackage({ records: await records(), cases: B.loadDevCases(), seed: 's', mock: true }).markdown.length > 0, true);
  });
  test('same seed reproduces labels; labels do not reveal track', async () => {
    const r = await records(); const a = B.buildReviewPackage({ records: r, cases: B.loadDevCases(), seed: 's' }); const b = B.buildReviewPackage({ records: r, cases: B.loadDevCases(), seed: 's' });
    assert.deepEqual(a.key.entries, b.key.entries);
    const case1 = a.key.entries.filter((e) => e.caseId === 'dev-01-cold-outbound-email').slice(0, 8).map((e) => e.track);
    assert.ok(new Set(case1).size > 1, 'tracks are interleaved');
  });
  test('winner comes only from complete human ratings; model scores and gaps are refused', async () => {
    const key = B.buildReviewPackage({ records: await records(), cases: B.loadDevCases(), seed: 's' }).key;
    assert.throws(() => B.aggregate({ ratings: [], key }), { code: 'no_human_ratings' });
    const row = (e, extra = {}) => ({ source: 'human', reviewer: 'exec1', label: e.label, voice: 4, audience_fit: 4, specificity: 4, clarity: 4, would_send: 'y', ...extra });
    assert.throws(() => B.aggregate({ ratings: [row(key.entries[0], { model_score: 9 })], key }), { code: 'model_scores_not_permitted' });
    assert.throws(() => B.aggregate({ ratings: [{ ...row(key.entries[0]), source: 'model' }], key }), { code: 'ratings_must_be_human_and_attributed' });
    assert.throws(() => B.aggregate({ ratings: [row(key.entries[0])], key }), { code: 'incomplete_review_coverage' });
    const all = key.entries.map((e, i) => row(e, { voice: e.cohortId === 'cohort_c' ? 5 : 3 + (i % 2) }));
    const res = B.aggregate({ ratings: all, key });
    assert.equal(res.basis, 'human_ratings_only'); assert.equal(res.tracks.native_initial[0].cohortId, 'cohort_c');
  });
});
