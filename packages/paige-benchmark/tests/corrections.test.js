'use strict';
const assert = require('node:assert/strict');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const { execFileSync } = require('node:child_process');
const { test, describe } = require('node:test');
const B = require('..');
const A = require('../archive');
const { buildPlan } = require('../plan');
const { renderEditorialContext, loadOperatorFeedback } = require('../editorialContext');
const { runPreflight, loadCohorts } = require('../preflight');
const { createMemoryStore } = require('../store');
const { createMockAdapter } = require('../mockProvider');
const synthetic = require('./syntheticFeedback');

const ORIGINAL_NINE = ['cold_acquisition', 'trigger_event_outreach', 'relationship_development', 'follow_up', 'executive_linkedin', 'organic_social', 'paid_advertising', 'customer_communication', 'long_form_content'];

describe('original nine categories and explicit production-path status', () => {
  const cases = B.loadDevCases();
  test('exactly the original nine, in order', () => { assert.deepEqual(cases.map((c) => c.category), ORIGINAL_NINE); });
  test('every case declares its Paige production path with evidence; unsupported ones say so', () => {
    for (const c of cases) { assert.ok(['supported', 'unsupported_in_paige'].includes(c.productionPath.status), c.id); assert.ok(c.productionPath.evidence.length > 30, c.id); }
    assert.deepEqual(cases.filter((c) => c.productionPath.status === 'unsupported_in_paige').map((c) => c.category),
      ['trigger_event_outreach', 'relationship_development', 'paid_advertising', 'customer_communication']);
  });
  test('the evidence files named for supported paths exist in the repository', () => {
    const root = path.join(__dirname, '..', '..', '..');
    for (const f of ['packages/max/workspace/PaigeCustomerCopy.js', 'packages/max/workspace/PaigeVariantsExecutor.js', 'utils/anchorLifecycleEmail.js', 'paigeAgent.js', 'packages/capabilities/paigeOrganicSocial']) assert.ok(fs.existsSync(path.join(root, f)), f);
  });
});

describe('operator feedback: never synthetic in the real condition', () => {
  test('default context has no feedback section; synthetic text appears nowhere in production modules', () => {
    assert.ok(!/OPERATOR FEEDBACK/i.test(renderEditorialContext()));
    for (const f of ['editorialContext.js', 'prompts.js', 'plan.js', 'runner.js', 'preflight.js']) {
      const src = fs.readFileSync(path.join(__dirname, '..', f), 'utf8');
      for (const s of synthetic) assert.ok(!src.includes(s.note), `${f} contains synthetic feedback`);
    }
  });
  test('an approved export is rendered, hashed and recorded; a synthetic-flagged export is refused', () => {
    const d = fs.mkdtempSync(path.join(os.tmpdir(), 'fb-'));
    const ok = path.join(d, 'ok.json'); fs.writeFileSync(ok, JSON.stringify(['Open with the point.']));
    const r = loadOperatorFeedback({ file: ok }); assert.equal(r.declared, 'export'); assert.match(r.sha256, /^[0-9a-f]{64}$/);
    assert.match(renderEditorialContext(r.items), /Open with the point\./);
    const bad = path.join(d, 'bad.json'); fs.writeFileSync(bad, JSON.stringify(synthetic));
    assert.throws(() => loadOperatorFeedback({ file: bad }), /synthetic_feedback_forbidden_in_real_condition/);
  });
  test('preflight demands an explicit feedback decision', async () => {
    const { report } = await runPreflight({ cohorts: [], buildAdapters: false, feedback: loadOperatorFeedback({ file: null, declaredNone: false }) });
    assert.equal(report.checks.find((c) => c.id === 'operator_feedback_decided').pass, false);
    const { report: r2 } = await runPreflight({ cohorts: [], buildAdapters: false, feedback: loadOperatorFeedback({ file: null, declaredNone: true }) });
    assert.equal(r2.checks.find((c) => c.id === 'operator_feedback_decided').pass, true);
  });
  test('feedback changes the plan hash (so a substitution is visible and needs re-confirmation)', () => {
    const cohorts = loadCohorts().cohorts; const pr = Object.fromEntries(cohorts.map((c) => [c.cohortId, { inputUsdPerMTok: 1, outputUsdPerMTok: 4 }]));
    const a = buildPlan({ cases: B.loadDevCases(), cohorts, pricings: pr, feedback: null, feedbackSha256: null });
    const b = buildPlan({ cases: B.loadDevCases(), cohorts, pricings: pr, feedback: [{ note: 'x' }], feedbackSha256: 'a'.repeat(64) });
    assert.notEqual(a.planHash, b.planHash);
  });
});

describe('the five specified cohorts', () => {
  test('exact ids, two providers, no Anthropic, one benchmark-only key variable per provider', () => {
    const { cohorts } = loadCohorts();
    assert.deepEqual(cohorts.map((c) => c.modelId), ['gemini-3.1-flash-lite', 'gemini-3.8-flash', 'gemini-3.1-pro-preview', 'gpt-6.1-terra', 'gpt-6.2-sol']);
    assert.deepEqual([...new Set(cohorts.map((c) => c.apiKeyEnv))].sort(), ['PAIGE_BENCH_GOOGLE_API_KEY', 'PAIGE_BENCH_OPENAI_API_KEY']);
    assert.ok(cohorts.every((c) => !/anthropic|claude/i.test(JSON.stringify(c))));
  });
  test('an unavailable model fails that cohort and is never substituted', async () => {
    const { cohorts } = loadCohorts();
    const fetchImpl = async (url) => (/gpt-6\.2-sol/.test(url) ? { ok: false, status: 404, json: async () => ({ error: {} }), headers: { get: () => null } }
      : { ok: true, status: 200, json: async () => (/gpt-6\.1-terra/.test(url) ? { id: 'gpt-6.1-terra' } : { name: `models/${decodeURIComponent(url.split('/models/')[1].split(':')[0].split('?')[0])}` }), headers: { get: () => null } });
    const { report } = await runPreflight({ cohorts, env: { PAIGE_BENCH_GOOGLE_API_KEY: 'g', PAIGE_BENCH_OPENAI_API_KEY: 'o' }, fetchImpl });
    const acc = report.checks.find((c) => c.id === 'account_model_access');
    assert.equal(acc.pass, false); assert.match(acc.detail, /openai_gpt_6_2_sol:http_404/); assert.ok(!/google_gemini|terra/.test(acc.detail));
  });
});

describe('request accounting reconciliation', () => {
  const cohorts = loadCohorts().cohorts; const pr = Object.fromEntries(cohorts.map((c) => [c.cohortId, { inputUsdPerMTok: 1, outputUsdPerMTok: 4 }]));
  test('45 case/model combinations -> 90 units -> 270 requests; 90 independent drafts, 90 dependent revisions, 180 blind samples', () => {
    const { accounting: a } = buildPlan({ cases: B.loadDevCases(), cohorts, pricings: pr });
    assert.deepEqual(a, { caseModelCombinations: 45, conditions: 2, units: 90, requestsPerUnit: 3, requests: 270, independentDrafts: 90, critiques: 90, revisions: 90, blindSamples: 180 });
  });
  test('a failure is recorded transparently, never retried, and counted in the summary', async () => {
    const { plan, pricings } = await runPreflight({ cohorts: cohorts.map((c) => ({ ...c })), attestation: { entries: cohorts.map((c) => ({ cohortId: c.cohortId, modelId: c.modelId, inputUsdPerMTok: 1, outputUsdPerMTok: 4, sourceUrl: 'https://p.test', verifiedBy: 'op', verifiedAt: new Date().toISOString() })) }, buildAdapters: false });
    const rep = { pass: true, planHash: plan.planHash, generatedAt: new Date().toISOString(), manifestHash: B.verifyFrozen().manifestHash }; rep.reportHash = B.reportHash(rep);
    const store = createMemoryStore();
    const meter = B.createBenchmarkMeter({ limits: B.STAGE1, programMaxUsd: B.PROGRAM.maxUsd, perRequest: B.PER_REQUEST });
    const s = await B.runStage1({ cases: B.loadDevCases(), cohorts, adapters: Object.fromEntries(cohorts.map((c) => [c.cohortId, createMockAdapter({ failOn: (n) => n === 4 })])), pricings, meter, store, plan, report: rep, confirm: plan.planHash, mock: true });
    assert.ok(s.failures.length >= 1 && s.failures[0].error === 'mock_failure' && s.partial >= 1);
    assert.ok(s.meter.requests <= 270); assert.equal(store.readAll().filter((r) => r.kind === 'failure').length, s.failures.length);
  });
  test('review package separates independent drafts (Part A) from revisions (Part B)', async () => {
    const recs = [];
    for (const c of B.loadDevCases().slice(0, 1)) for (const k of ['k1', 'k2']) for (const cond of ['native', 'pipeline']) for (const kind of ['initial_draft', 'revised_draft']) recs.push({ caseId: c.id, cohortId: k, modelId: k, condition: cond, kind, text: `${kind} ${k} ${cond}`, textSha256: 'h' });
    const pkg = B.buildReviewPackage({ records: recs, cases: B.loadDevCases(), seed: 's' });
    assert.ok(pkg.markdown.includes('Part A: independent first drafts') && pkg.markdown.includes('Part B: revisions'));
    assert.deepEqual([...new Set(pkg.key.entries.map((e) => `${e.part}:${e.track}`))].sort(), ['A:native_initial', 'A:pipeline_initial', 'B:native_revised', 'B:pipeline_revised']);
    assert.match(pkg.markdown, /Paige production path today:/);
  });
});

describe('PAIGE-P0-002 archive continuity fails with a specific blocker, never a substitute', () => {
  const tmp = () => fs.mkdtempSync(path.join(os.tmpdir(), 'arc-'));
  test('missing archive', () => { assert.equal(A.inspectArchive('/nonexistent/x.tar.gz').blocker, 'archive_not_found'); });
  test('wrong hash', () => { const f = path.join(tmp(), 'x.tar.gz'); fs.writeFileSync(f, 'nope'); assert.equal(A.inspectArchive(f).blocker, 'archive_hash_mismatch'); });
  test('right hash: held-out members are counted but never listed or extracted', () => {
    const d = tmp(); const src = path.join(d, 'src'); fs.mkdirSync(path.join(src, 'pkg/fixtures/dev'), { recursive: true }); fs.mkdirSync(path.join(src, 'pkg/fixtures/held-out'), { recursive: true });
    fs.writeFileSync(path.join(src, 'pkg/fixtures/dev/a.json'), '{}'); fs.writeFileSync(path.join(src, 'pkg/fixtures/held-out/h1.json'), '{"secret":1}');
    const tgz = path.join(d, 'a.tar.gz'); execFileSync('tar', ['-czf', tgz, '-C', src, 'pkg']);
    const r = A.inspectArchive(tgz, A.sha256File(tgz));
    assert.equal(r.ok, true); assert.equal(r.heldOutEntryCount >= 1, true); assert.ok(!r.entries.some((e) => /held/i.test(e)));
    const out = path.join(d, 'out'); A.extractSafe(tgz, out, r);
    assert.ok(fs.existsSync(path.join(out, 'pkg/fixtures/dev/a.json'))); assert.ok(!fs.existsSync(path.join(out, 'pkg/fixtures/held-out')));
    assert.throws(() => A.extractSafe(tgz, out, r), /destination_must_be_empty/);
  });
  test('manifest reconciliation reports differences and counts held-out only', () => {
    const f = path.join(tmp(), 'm.json');
    fs.writeFileSync(f, JSON.stringify({ fixtures: [{ id: 'dev-01-cold-acquisition', category: 'cold_acquisition' }, { id: 'old-x', category: 'legacy_cat' }, { id: 'ho-1', split: 'held-out', category: 'cold_acquisition' }] }));
    const r = A.reconcileManifest(f, B.loadDevCases());
    assert.equal(r.heldOutEntriesInManifest, 1); assert.deepEqual(r.categoriesOnlyInOriginal, ['legacy_cat']); assert.deepEqual(r.identicalIds, ['dev-01-cold-acquisition']); assert.ok(!JSON.stringify(r).includes('ho-1'));
  });
});
