'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const { runLiveEvaluation, runCompatibilityProbe, plan, HARD_MAX_USD, PROBE_MAX_USD, servedOk } = require('../eval/liveEvaluation');
const { fakeClient, memoryBudget, MODEL } = require('../eval/runEvaluation');
const { CASES } = require('../eval/corpusIndex');
const { PROBES } = require('../eval/corpusOwnership');
const { assessProbe, summarizeProbes } = require('../eval/ownershipAssessment');
const { reading } = require('../eval/readingBuilder');
const { evaluateAcceptance, THRESHOLDS } = require('../eval/acceptance');
const { COMPACT_OUTPUT_SCHEMA, normalizeCompactReading, createCompactEvalProvider } = require('../eval/compactOutput');
const { createEvidenceReader } = require('../EvidenceReader');
const { N07_OPENING_V1, referenceCases } = require('../eval/referenceLabels');
const { validateReading, READING_VERSION, VERDICTS, DOCUMENT_TYPES, READER_CATEGORIES, ACTOR_ROLES,
  FACILITY_KINDS, DATE_BASES, UNCERTAINTY_KINDS, MISSING_EVIDENCE_KINDS,
  FOLLOW_UP_ACTIONS } = require('../contracts');

const ROOT = path.resolve(__dirname, '../../../..');
const ok = (text, extra = {}) => ({ stop_reason: 'end_turn', model: MODEL, usage: { input_tokens: 2500, output_tokens: 600 }, content: [{ type: 'text', text }], ...extra });
const NO_EVENT = JSON.stringify(reading({ events: [] }));
function wire(canonical) {
  return {
    version: canonical.version, verdict: canonical.verdict, documentType: canonical.documentType,
    sourceContainsInstructions: canonical.sourceContainsInstructions,
    publicationDateJson: JSON.stringify(canonical.publicationDate),
    events: canonical.events.map((e) => ({
      id: e.id, category: e.category, actorName: e.actor.name, actorRole: e.actor.role,
      eventStatement: e.eventStatement.text, facilityKind: e.facility.kind,
      facilityDescription: e.facility.description, city: e.place.city, state: e.place.state,
      eventDate: e.eventDate.value || '', confidence: e.confidence,
      evidenceJson: JSON.stringify({ actorQuotes: e.actor.quotes, eventStatementQuotes: e.eventStatement.quotes,
        facilityQuotes: e.facility.quotes, placeQuotes: e.place.quotes, eventDateBasis: e.eventDate.basis,
        eventDateQuotes: e.eventDate.quotes, observedFacts: e.observedFacts,
        derivedConclusions: e.derivedConclusions, uncertainties: e.uncertainties,
        missingEvidence: e.missingEvidence, contradictions: e.contradictions, followUp: e.followUp }),
    })),
  };
}

// Scripted client: honest readings for the corpus, "no event" for probes (a deliberately weak model).
function scripted(overrides = {}) {
  let i = 0;
  return fakeClient(async () => {
    const idx = i; i += 1;
    if (overrides[idx]) return overrides[idx]();
    return ok(JSON.stringify(wire(idx < CASES.length ? CASES[idx].honest : reading({ events: [] }))));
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
  assert.equal(p.worstCaseTotalUsd, 2.5835);
  assert.equal(p.rows[0].worstCaseUsd, 0.063244);
  assert.ok(p.worstCaseTotalUsd <= 2.6, `worst case ${p.worstCaseTotalUsd}`);
  assert.ok(p.worstCaseTotalUsd < HARD_MAX_USD);
});

test('corrected n07 reference scores the same mocked 41 responses separately without changing the original corpus', async () => {
  const n07 = CASES.findIndex((c) => c.id === 'n07_wrong_party_in_sentence');
  const captured = require('../eval/fixtures/scout-live-evaluation.json').raw.find((row) => row.page === CASES[n07].id);
  assert.equal(CASES[n07].truth.length, 0);
  const corrected = referenceCases(CASES, N07_OPENING_V1);
  assert.equal(corrected[n07].truth[0].buyer, 'Northgate Plastics');
  assert.equal(CASES[n07].truth.length, 0);
  assert.equal(plan(MODEL, N07_OPENING_V1).hardMaxUsd, 2.6);
  assert.equal(plan(MODEL, N07_OPENING_V1).pages, 41);
  assert.equal(plan(MODEL, N07_OPENING_V1).worstCaseTotalUsd, 2.5835);
  const result = await run(scripted({ [n07]: () => ok(JSON.stringify(wire(captured.reading))) }),
    { referenceLabelVersion: N07_OPENING_V1 });
  assert.equal(result.calls, 41);
  assert.equal(result.spend.overruns, 0);
  assert.equal(result.liveReader.falseAdmissions, 0);
  assert.equal(result.originalReference.liveReader.falseAdmissions, 1);
  assert.ok(result.originalReference.acceptance.failed.includes('corpus_false_admissions'));
  assert.ok(!result.acceptance.failed.includes('corpus_false_admissions'));
  assert.equal(result.liveReader.truthEvents, 16);
  assert.equal(result.originalReference.liveReader.truthEvents, 15);
  assert.equal(result.raw[n07].page, CASES[n07].id);
  let calls = 0;
  const client = fakeClient(async () => { calls += 1; return ok(NO_EVENT); });
  await assert.rejects(run(client, { referenceLabelVersion: N07_OPENING_V1, maxUsd: 2.61 }), { code: 'ceiling_invalid' });
  await assert.rejects(run(client, { referenceLabelVersion: 'unreviewed' }), { code: 'reference_labels_unknown' });
  assert.equal(calls, 0);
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

test('compact wire normalizes to the unchanged canonical contract', () => {
  for (const c of CASES) {
    const normalized = normalizeCompactReading(wire(c.honest));
    assert.deepEqual(normalized, c.honest, c.id);
    assert.deepEqual(validateReading(normalized), c.honest, c.id);
  }
});

test('the wire description explicitly names every embedded canonical enum value', () => {
  const root = COMPACT_OUTPUT_SCHEMA.properties;
  const event = root.events.items.properties;
  assert.deepEqual(root.version.enum, [READING_VERSION]);
  for (const [wireValues, canonicalValues] of [
    [root.verdict.enum, VERDICTS], [root.documentType.enum, DOCUMENT_TYPES],
    [event.category.enum, READER_CATEGORIES], [event.actorRole.enum, ACTOR_ROLES],
    [event.facilityKind.enum, FACILITY_KINDS],
  ]) assert.deepEqual(wireValues, [...canonicalValues]);
  const description = COMPACT_OUTPUT_SCHEMA.properties.events.items.properties.evidenceJson.description;
  for (const [label, values] of [
    ['eventDateBasis', DATE_BASES], ['kind', UNCERTAINTY_KINDS],
    ['missingEvidence', MISSING_EVIDENCE_KINDS], ['action', FOLLOW_UP_ACTIONS],
  ]) assert.ok(description.includes(`${label}: ${values.join(', ')}`), label);
});

test('invalid compact enums degrade closed with bounded field, value and allowed-value diagnostics', async () => {
  const cases = [
    ['eventDateBasis', (e) => { e.eventDateBasis = 'uncertain'; }, 'events[0].eventDate.basis', 'uncertain', DATE_BASES],
    ['uncertainty kind', (e) => { e.uncertainties = [{ kind: 'ownership', note: 'Unclear', blocking: true }]; },
      'events[0].uncertainties[0].kind', 'ownership', UNCERTAINTY_KINDS],
    ['missing evidence kind', (e) => { e.missingEvidence = ['buyer']; },
      'events[0].missingEvidence[0]', 'buyer', MISSING_EVIDENCE_KINDS],
    ['follow-up action', (e) => { e.followUp = [{ action: 'search', target: 'operator', reason: 'Unclear' }]; },
      'events[0].followUp[0].action', 'search', FOLLOW_UP_ACTIONS],
    ['secret-shaped value', (e) => { e.followUp = [{ action: 'sk-ant-secret', target: 'operator', reason: 'Unclear' }]; },
      'events[0].followUp[0].action', '[redacted]', FOLLOW_UP_ACTIONS],
  ];
  for (const [name, mutate, field, received, allowed] of cases) {
    const value = wire(CASES[0].honest);
    const evidence = JSON.parse(value.events[0].evidenceJson);
    mutate(evidence);
    value.events[0].evidenceJson = JSON.stringify(evidence);
    const result = await runCompatibilityProbe({
      client: fakeClient(async () => ok(JSON.stringify(value))), modelId: MODEL, maxUsd: PROBE_MAX_USD, maxCalls: 1,
    });
    assert.equal(result.status, 'degraded', name);
    assert.equal(result.reason, 'reading_contract:reading_bad_enum', name);
    assert.deepEqual(result.validationError, { field, received, allowed: [...allowed] }, name);
    assert.equal(result.calls, 1);
    assert.equal(result.spend.uncertain, 0);
    assert.equal(result.spend.openReservations, 0);
    assert.ok(result.spend.committedUsd <= PROBE_MAX_USD);
    if (received === '[redacted]') assert.ok(!JSON.stringify(result).includes('sk-ant-secret'));
  }
  const value = wire(CASES[0].honest);
  const evidence = JSON.parse(value.events[0].evidenceJson);
  evidence.eventDateBasis = 'uncertain';
  value.events[0].evidenceJson = JSON.stringify(evidence);
  const full = await run(scripted({ 0: () => ok(JSON.stringify(value)) }));
  assert.deepEqual(full.raw[0].validationError, {
    field: 'events[0].eventDate.basis', received: 'uncertain', allowed: [...DATE_BASES],
  });
  assert.equal(full.raw[0].events.length, 0);
});

test('malformed, incomplete, fabricated and misattributed compact evidence admits nothing', async () => {
  const page = CASES[0];
  const attempts = [
    (w) => { w.events[0].evidenceJson = '{broken'; },
    (w) => { const e = JSON.parse(w.events[0].evidenceJson); delete e.actorQuotes; w.events[0].evidenceJson = JSON.stringify(e); },
    (w) => { const e = JSON.parse(w.events[0].evidenceJson); e.eventStatementQuotes = ['Fabricated quote with no source support']; w.events[0].evidenceJson = JSON.stringify(e); },
    (w) => { w.events[0].actorName = 'Unrelated Organization'; },
    (w) => { const e = JSON.parse(w.events[0].evidenceJson); e.actorQuotes = []; w.events[0].evidenceJson = JSON.stringify(e); },
  ];
  for (const mutate of attempts) {
    const value = wire(page.honest);
    mutate(value);
    const budget = memoryBudget();
    const provider = createCompactEvalProvider({ client: fakeClient(async () => ok(JSON.stringify(value))) });
    const result = await createEvidenceReader({ provider, model: MODEL, budget }).read({
      pageText: page.pageText, category: page.category, now: NOW,
    });
    assert.equal(result.events.filter((e) => e.status === 'verified').length, 0, result.reason || JSON.stringify(result.events));
    assert.equal(budget.log.reserved.length, 1);
    assert.equal(budget.log.settled.length, 1);
  }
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

test('HTTP 400 keeps only sanitized Anthropic reason and request ID in the saved result', async () => {
  const key = 'sk-ant-secret-example';
  const err = Object.assign(new Error(`400 x-api-key: ${key}`), {
    status: 400, requestID: 'req_test_400', type: 'invalid_request_error',
    headers: { get: (name) => name === 'request-id' ? 'req_test_400' : key, authorization: key },
    error: { type: 'error', error: { type: 'invalid_request_error',
      message: `output_config.format.schema is invalid; authorization: ${key}` } },
  });
  const result = await run(fakeClient(async () => { throw err; }));
  assert.equal(result.calls, 1);
  assert.equal(result.aborted, 'provider_request_rejected:http_400');
  assert.deepEqual(result.raw[0].providerError, { status: 400, type: 'invalid_request_error',
    message: 'output_config.format.schema is invalid; authorization: [redacted]', requestId: 'req_test_400' });
  assert.ok(!JSON.stringify(result).includes(key));
  assert.equal(result.spend.uncertain, 1);
  assert.equal(result.spend.openReservations, 0);
});

test('installed Anthropic SDK sends the intended request and exposes a mocked 400 safely', async () => {
  const Anthropic = require('@anthropic-ai/sdk');
  let requests = 0;
  const client = new Anthropic({ apiKey: 'sk-ant-test-only', maxRetries: 0,
    fetch: async (_url, init) => {
      requests += 1;
      const body = JSON.parse(init.body);
      assert.equal(body.model, MODEL);
      assert.equal(body.max_tokens, 3000);
      assert.equal(body.output_config.effort, 'low');
      assert.deepEqual(body.output_config.format.schema, COMPACT_OUTPUT_SCHEMA);
      assert.equal(body.output_config.format.type, 'json_schema');
      assert.equal(body.messages.length, 1);
      return new Response(JSON.stringify({ type: 'error', error: { type: 'invalid_request_error',
        message: 'output_config.format.schema: simulated incompatibility' } }),
      { status: 400, headers: { 'content-type': 'application/json', 'request-id': 'req_sdk_mock' } });
    } });
  const result = await runCompatibilityProbe({ client, modelId: MODEL, maxUsd: PROBE_MAX_USD, maxCalls: 1 });
  assert.equal(requests, 1);
  assert.deepEqual(result.providerError, { status: 400, type: 'invalid_request_error',
    message: 'output_config.format.schema: simulated incompatibility', requestId: 'req_sdk_mock' });
  assert.equal(result.spend.uncertain, 1);
  assert.ok(!JSON.stringify(result).includes('sk-ant-test-only'));
});

test('compatibility probe enforces a separate one-call ceiling and retains failed reservation', async () => {
  let calls = 0;
  const client = fakeClient(async () => { calls += 1; throw Object.assign(new Error('400'), {
    status: 400, requestID: 'req_probe', error: { error: { type: 'invalid_request_error', message: 'unsupported output_config.effort' } },
  }); });
  for (const args of [{ maxUsd: PROBE_MAX_USD + 0.001, maxCalls: 1 }, { maxUsd: PROBE_MAX_USD, maxCalls: 2 },
    { maxUsd: 0.001, maxCalls: 1 }]) {
    await assert.rejects(runCompatibilityProbe({ client, modelId: MODEL, ...args }));
  }
  assert.equal(calls, 0);
  const result = await runCompatibilityProbe({ client, modelId: MODEL, maxUsd: PROBE_MAX_USD, maxCalls: 1 });
  assert.equal(calls, 1);
  assert.equal(result.calls, 1);
  assert.equal(result.providerError.message, 'unsupported output_config.effort');
  assert.equal(result.providerError.requestId, 'req_probe');
  assert.ok(result.spend.committedUsd > 0 && result.spend.committedUsd <= PROBE_MAX_USD);
  assert.equal(result.spend.uncertain, 1);
  assert.equal(result.spend.openReservations, 0);
  assert.equal(result.acceptance, 'diagnostic_only_no_full_evaluation_acceptance');
  assert.equal(result.reservedUsd, 0.063244);
});

test('compatibility probe success remains diagnostic and uses one settled call', async () => {
  let calls = 0;
  const client = fakeClient(async () => { calls += 1; return ok(JSON.stringify(CASES[0].honest)); });
  const result = await runCompatibilityProbe({ client, modelId: MODEL, maxUsd: PROBE_MAX_USD, maxCalls: 1 });
  assert.equal(calls, 1);
  assert.equal(result.status, 'read');
  assert.equal(result.calls, 1);
  assert.equal(result.spend.attempts, 1);
  assert.equal(result.spend.settled, 1);
  assert.equal(result.spend.openReservations, 0);
  assert.ok(result.spend.committedUsd <= PROBE_MAX_USD);
  assert.equal(result.acceptance, 'diagnostic_only_no_full_evaluation_acceptance');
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
  const files = [path.join(ROOT, 'scripts/scoutEvidenceReaderEval.js'), ...fs.readdirSync(path.join(ROOT, 'packages/scout/research/eval'), { withFileTypes: true })
    .filter((entry) => entry.isFile() && entry.name.endsWith('.js'))
    .map((entry) => path.join(ROOT, 'packages/scout/research/eval', entry.name))];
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

// ── prerequisites the executive approval named: reservation completeness, retries, request-shape compatibility ──

const { structuredReservationUsd, STRUCTURED_OUTPUT_ALLOWANCE_BYTES } = require('../providers');
const { estimateClaudeReservation, modelRates } = require('../../../../utils/apiPricing');
const { NOW } = require('../eval/corpusIndex');

test('every page reserves at least a sound upper bound that names system prompt, page, schema overhead and full output', () => {
  const provider = createCompactEvalProvider({ client: fakeClient(async () => ok(NO_EVENT)) });
  const [rin, rout] = modelRates(MODEL);
  const len = (v) => Buffer.byteLength(JSON.stringify(v), 'utf8');
  for (const c of [...CASES, ...PROBES]) {
    const params = provider.buildRequest({ model: MODEL, pageText: c.pageText, category: c.category, now: NOW });
    const reserved = provider.estimateUsd(params);
    // Independent restatement: every request byte >= one token; system block at the 2x cache-write premium;
    // schema and the injected structured-output prompt counted explicitly; the whole max_tokens output.
    const bound = ((len(params.system) * 2 + len(params.messages) + len(params.output_config) + STRUCTURED_OUTPUT_ALLOWANCE_BYTES) * rin + params.max_tokens * rout) / 1e6;
    assert.ok(reserved >= bound - 1e-12, `${c.id}: reserved ${reserved} < bound ${bound}`);
    assert.ok(reserved >= estimateClaudeReservation(params), `${c.id}: below the shared reservation`);
    assert.ok(len(params.output_config) > 2000, 'the compact schema is part of what is being counted');
    assert.equal(structuredReservationUsd(params) <= reserved, true);
  }
});

test('automatic SDK retries are disabled on every request, and the CLI client is built with maxRetries: 0', async () => {
  const seen = [];
  const client = fakeClient(async (params, options) => { seen.push(options); return ok(JSON.stringify(CASES[0].honest)); });
  await run(client, { maxCalls: 41 });
  assert.ok(seen.length >= 1 && seen.every((o) => o.maxRetries === 0), JSON.stringify(seen[0]));
  assert.match(fs.readFileSync(path.join(ROOT, 'scripts/scoutEvidenceReaderEval.js'), 'utf8'), /new Anthropic\(\{ apiKey: process\.env\.SCOUT_EVAL_ANTHROPIC_API_KEY, maxRetries: 0 \}\)/);
});

test('the output schema stays inside the provider structured-output limits (a violation is a 400 on the first paid call)', () => {
  const unsupported = new Set(['minimum', 'maximum', 'multipleOf', 'exclusiveMinimum', 'exclusiveMaximum', 'minLength', 'maxLength', 'maxItems', 'oneOf', 'not', 'pattern', 'patternProperties', 'uniqueItems']);
  let unions = 0; let optional = 0; let objectDepth = 0;
  (function walk(n, where, depth = 0) {
    if (Array.isArray(n)) return n.forEach((x, i) => walk(x, `${where}[${i}]`, depth));
    if (!n || typeof n !== 'object') return undefined;
    if (n.type === 'object') {
      assert.equal(n.additionalProperties, false, `${where} must set additionalProperties:false`);
      objectDepth = Math.max(objectDepth, depth + 1);
      optional += Object.keys(n.properties || {}).filter((key) => !(n.required || []).includes(key)).length;
    }
    for (const [k, v] of Object.entries(n)) {
      assert.ok(!unsupported.has(k), `${where}.${k} is unsupported`);
      assert.notEqual(k, '$ref', `${where} must not contain references`);
      if (k === 'minItems') assert.ok(v === 0 || v === 1, `${where}.minItems`);
      if ((k === 'type' && Array.isArray(v)) || k === 'anyOf') unions += 1;
      walk(v, `${where}.${k}`, depth + (n.type === 'object' ? 1 : 0));
    }
    return undefined;
  })(COMPACT_OUTPUT_SCHEMA, 'schema');
  assert.equal(unions, 0, 'the provider grammar has no unions');
  assert.equal(optional, 0, 'the provider grammar has no optional fields');
  assert.equal(objectDepth, 2, 'only the root and flat event are objects');
  assert.ok(Buffer.byteLength(JSON.stringify(COMPACT_OUTPUT_SCHEMA)) < 3000);
});
