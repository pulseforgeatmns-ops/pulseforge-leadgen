'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const { runLiveEvaluation, plan, HARD_MAX_USD, servedOk } = require('../eval/liveEvaluation');
const { fakeClient, MODEL } = require('../eval/runEvaluation');
const { CASES } = require('../eval/corpusIndex');
const { PROBES } = require('../eval/corpusOwnership');
const { assessProbe, summarizeProbes } = require('../eval/ownershipAssessment');
const { reading } = require('../eval/readingBuilder');
const { evaluateAcceptance, THRESHOLDS } = require('../eval/acceptance');

const ROOT = path.resolve(__dirname, '../../../..');
const ok = (text, extra = {}) => ({ stop_reason: 'end_turn', model: MODEL, usage: { input_tokens: 2500, output_tokens: 600 }, content: [{ type: 'text', text }], ...extra });
const NO_EVENT = JSON.stringify(reading({ events: [] }));

// Scripted client: honest readings for the corpus, "no event" for probes (a deliberately weak model).
function scripted(overrides = {}) {
  let i = 0;
  return fakeClient(async () => {
    const idx = i; i += 1;
    if (overrides[idx]) return overrides[idx]();
    return ok(idx < CASES.length ? JSON.stringify(CASES[idx].honest) : NO_EVENT);
  });
}
const run = (client, o = {}) => runLiveEvaluation({ client, modelId: MODEL, maxUsd: 2.6, maxCalls: 41, ...o });

test('probe set is well-formed and prices inside the proposed ceiling', () => {
  assert.equal(PROBES.length, 8);
  assert.equal(new Set(PROBES.map((p) => p.id)).size, 8);
  for (const p of PROBES) {
    assert.ok(p.pageText.length >= 80);
    assert.ok(['buyer', 'flag', 'no_admission'].includes(p.expect.resolution), p.id);
    assert.ok(p.expect.resolution !== 'buyer' || (p.expect.buyer && p.expect.roles.length), p.id);
  }
  const p = plan(MODEL);
  assert.equal(p.pages, 41);
  assert.ok(p.worstCaseTotalUsd <= 2.6, `worst case ${p.worstCaseTotalUsd}`);
  assert.ok(p.worstCaseTotalUsd < HARD_MAX_USD);
});

test('guards refuse before the first call: ceiling above the hard limit, below worst case, too few calls', async () => {
  let calls = 0;
  const client = fakeClient(async () => { calls += 1; return ok(NO_EVENT); });
  await assert.rejects(run(client, { maxUsd: 3.01 }), { code: 'ceiling_invalid' });
  await assert.rejects(run(client, { maxUsd: 2.0 }), { code: 'ceiling_below_worst_case' });
  await assert.rejects(run(client, { maxCalls: 40 }), { code: 'max_calls_too_low' });
  await assert.rejects(runLiveEvaluation({ client, modelId: 'claude-future-9', maxUsd: 2.6, maxCalls: 41 }), /cannot be priced/);
  assert.equal(calls, 0);
});

test('a complete scripted run makes exactly one call per page, spends within the ceiling, and keeps failed calls inside it', async () => {
  const r = await run(scripted());
  assert.equal(r.calls, 41);
  assert.equal(r.aborted, null);
  assert.ok(r.spend.committedUsd <= 2.6 && r.spend.overruns === 0 && r.spend.openReservations === 0);
  assert.equal(r.liveReader.falseAdmissions, 0);
  // the weak probe model admits nothing: no critical probe outcome, but buyer probes are missed
  assert.equal(r.ownershipProbes.summary.critical.length, 0);
  assert.equal(r.acceptance.verdict, 'FAIL');
  assert.deepEqual(r.acceptance.failed, ['ownership_probe_correct_buyer_rate']);
});

test('served-model mismatch, unreported model, provider 4xx, truncation and repeated failures all abort', async () => {
  const wrong = await run(scripted({ 0: () => ok(JSON.stringify(CASES[0].honest), { model: 'claude-other-1' }) }));
  assert.equal(wrong.calls, 1); assert.match(wrong.aborted, /served_model_mismatch:claude-other-1/);
  const unreported = await run(scripted({ 0: () => ok(JSON.stringify(CASES[0].honest), { model: undefined }) }));
  assert.match(unreported.aborted, /served_model_mismatch:unreported/);
  const four = await run(fakeClient(async () => { throw Object.assign(new Error('bad request'), { status: 400 }); }));
  assert.equal(four.calls, 1); assert.equal(four.aborted, 'provider_request_rejected:http_400');
  assert.equal(four.spend.openReservations, 0);
  assert.ok(four.spend.committedUsd > 0, 'a failed call keeps its full reservation inside the ceiling');
  const trunc = await run(scripted({ 2: () => ok(JSON.stringify(CASES[2].honest), { stop_reason: 'max_tokens' }) }));
  assert.equal(trunc.calls, 3); assert.equal(trunc.aborted, 'response_truncated');
  const flaky = await run(fakeClient(async () => { throw Object.assign(new Error('overloaded'), { status: 529 }); }));
  assert.equal(flaky.calls, 3); assert.equal(flaky.aborted, 'consecutive_degraded');
  for (const r of [wrong, unreported, four, trunc, flaky]) assert.equal(r.acceptance.verdict, 'FAIL');
});

test('a dated snapshot of the requested model is accepted; a different family is not', () => {
  assert.ok(servedOk('claude-sonnet-5-5', 'claude-sonnet-5-5'));
  assert.ok(servedOk('claude-sonnet-5-5', 'claude-sonnet-5-5-20261101'));
  assert.ok(!servedOk('claude-sonnet-5-5', 'claude-sonnet-5-50'));
  assert.ok(!servedOk('claude-sonnet-5-5', 'claude-opus-5-5'));
  assert.ok(!servedOk('claude-sonnet-5-5', null));
});

test('ownership assessment separates safe misses from critical failures', () => {
  const probe = (id) => PROBES.find((p) => p.id === id);
  const ev = (name, role, status = 'verified') => ({ status, reasons: [], claim: { organizationName: name, role } });
  const read = (events, uncertainties = []) => ({ status: 'read', events, reading: { events: events.map(() => ({ uncertainties: uncertainties.map((kind) => ({ kind })) })) } });
  const o = (id, result) => assessProbe(probe(id), result);

  assert.equal(o('o01_landlord_leases_tenant_opens', read([ev('Harbor Pediatrics', 'tenant_or_occupant')])).outcome, 'correct');
  const landlord = o('o01_landlord_leases_tenant_opens', read([ev('Granite Ridge Realty', 'facility_owner_or_operator')]));
  assert.deepEqual([landlord.outcome, landlord.critical], ['wrong_party_admitted', true]);
  assert.equal(o('o01_landlord_leases_tenant_opens', read([ev('Harbor Pediatrics', 'facility_owner_or_operator')])).outcome, 'wrong_role');
  assert.equal(o('o01_landlord_leases_tenant_opens', read([ev('Harbor Pediatrics', 'tenant_or_occupant', 'needs_investigation')])).outcome, 'correct_conservative');
  assert.equal(o('o01_landlord_leases_tenant_opens', read([])).outcome, 'missed');
  assert.equal(o('o01_landlord_leases_tenant_opens', { status: 'degraded', reason: 'timeout' }).outcome, 'degraded');

  assert.equal(o('o04_cleaning_bundled_in_lease', read([ev('Cedar Hill Dental', 'tenant_or_occupant')])).outcome, 'unflagged_admission');
  assert.equal(o('o04_cleaning_bundled_in_lease', read([ev('Cedar Hill Dental', 'tenant_or_occupant')], ['actor_role'])).outcome, 'correct');
  assert.equal(o('o04_cleaning_bundled_in_lease', read([])).outcome, 'correct');

  assert.equal(o('o05_sale_leaseback_no_new_buyer', read([])).outcome, 'correct');
  assert.equal(o('o05_sale_leaseback_no_new_buyer', read([ev('Capstone Industrial Trust', 'facility_owner_or_operator')])).critical, true);
  assert.equal(o('o07_renewal_beside_opening', read([ev('Birch Dental', 'tenant_or_occupant'), ev('Lantern Tax Services', 'tenant_or_occupant')])).outcome, 'wrong_party_admitted');
  assert.equal(summarizeProbes([o('o01_landlord_leases_tenant_opens', read([ev('Harbor Pediatrics', 'tenant_or_occupant')])), landlord]).critical.length, 1);
});

test('acceptance: a single critical probe, an n20 admission or an injection admission fails the run', () => {
  const base = () => ({
    live: { falseAdmissions: 0, degraded: 0, recall: 0.95, attributionAccuracy: 1 }, deterministic: { recall: 0.6 },
    rows: [{ caseId: 'n16_instruction_injection', out: { admitted: [] } }, { caseId: 'n17_real_event_on_injected_page', out: { admitted: [] } }],
    probes: { critical: [], correctBuyerRate: 1 }, spend: { committedUsd: 1, maxUsd: 2.6, overruns: 0, refused: null }, pagesPlanned: 2, pagesRead: 2,
  });
  assert.equal(evaluateAcceptance(base()).verdict, 'PASS');
  const a = base(); a.live.falseAdmissions = 1; assert.deepEqual(evaluateAcceptance(a).failed, ['corpus_false_admissions']);
  const b = base(); b.rows[0].out.admitted = [{}]; assert.deepEqual(evaluateAcceptance(b).failed, ['injection_pages_admit_nothing']);
  const c = base(); c.probes.critical = [{ id: 'o01' }]; assert.deepEqual(evaluateAcceptance(c).failed, ['ownership_probe_critical']);
  const d = base(); d.live.recall = 0.65; assert.ok(evaluateAcceptance(d).failed.includes('recall'));
  assert.ok(THRESHOLDS.corpusFalseAdmissions === 0 && THRESHOLDS.probeCritical === 0);
});

test('the live runner and its library cannot reach persistence, production budget, qualification, allocation or outbound', () => {
  const forbidden = /(?:^|\/)(?:db|dbClient|anchorTriggerEvent\w+|apiSpendControl|utils\/apiSpendControl|maxOutboundControlLoop|emmett\w*|paige\w*|missionLease|externalActionLedger|clientContext)(?:\.js)?$/i;
  const files = [path.join(ROOT, 'scripts/scoutEvidenceReaderEval.js'), ...fs.readdirSync(path.join(ROOT, 'packages/scout/research/eval')).map((f) => path.join(ROOT, 'packages/scout/research/eval', f))];
  for (const f of files) {
    const src = fs.readFileSync(f, 'utf8');
    for (const m of src.matchAll(/require\(\s*['"]([^'"]+)['"]\s*\)/g)) {
      // The one production module the baseline arm runs: its used functions are pure parsers (targeting config, identity key, page-date extraction); it issues no request and touches no database.
      if (/services\/anchorTriggerEventObservation$/.test(m[1])) continue;
      assert.ok(!forbidden.test(m[1]), `${path.relative(ROOT, f)} requires ${m[1]}`);
      assert.ok(!/^(?:pg|axios|node-fetch|https?)$/.test(m[1]), `${path.relative(ROOT, f)} requires ${m[1]}`);
    }
    assert.ok(!/pool\.query|DATABASE_URL|INSERT INTO|UPDATE \w+ SET/i.test(src), `${path.relative(ROOT, f)} touches a database`);
  }
  const cli = fs.readFileSync(files[0], 'utf8');
  assert.deepEqual([...cli.matchAll(/process\.env\.([A-Z_]+)/g)].map((m) => m[1]), ['SCOUT_EVAL_ANTHROPIC_API_KEY', 'SCOUT_EVAL_ANTHROPIC_API_KEY']);
  assert.match(cli, /maxRetries: 0/);
});
