'use strict';
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const crypto = require('node:crypto');
const { loadCorpus } = require('../scripts/scoutFieldEvaluation');
const { preflight, runLabeling, inspectRecovery, parseArgs, servedModelMatches,
  MODEL, PROMPT_VERSION, RECORDED_SPEND_USD, REMAINING_USD, requestFor } = require('../scripts/scoutFieldLabeling');
const { parseLabelResponse, verifyCase, freezeReference, loadReference } = require('../packages/scout/research/eval/fieldReference');
const { extractCapturedArtifact, requireLocalStorageRoot, reconstructTranscript, verifyReconstructedArtifact,
  claimContinuation, ARTIFACT_NAME, TRANSCRIPT_NAME } = require('../packages/scout/research/eval/fieldTranscriptRecovery');
const { score } = require('../packages/scout/research/eval/fieldScore');

const noEvent = page => ({ id: page.id, sourceSha256: page.source.textSha256,
  eventStatus: 'none', confidence: 0.8, sourceSufficient: true,
  expectedDisposition: 'reject', dispositionReason: 'no supported event',
  uncertainties: [],
  purchasingDecisionMaker: { certainty: 'unresolved', organizationName: null, role: null, supportingQuotes: [] }, events: [] });
function temp(t) {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'field-scoring-'));
  t.after(() => fs.rmSync(dir, { recursive: true, force: true }));
  return dir;
}
function localStorage(t) {
  const home = fs.mkdtempSync(path.join(__dirname, '.field-local-'));
  const dir = path.join(home, 'scout-field');
  fs.mkdirSync(dir, { mode: 0o700 });
  t.after(() => fs.rmSync(home, { recursive: true, force: true }));
  return { home, dir, options: { homeDir: home } };
}

test('local evaluation storage requires an explicit private non-temporary home directory', t => {
  const { home, dir, options } = localStorage(t);
  assert.deepEqual(requireLocalStorageRoot(dir, { ...options, mode: 'local' }), { root: dir, mode: 'local' });
  assert.throws(() => requireLocalStorageRoot(dir, options), /local_storage_mode_required/);
  assert.throws(() => requireLocalStorageRoot('scout-field', { ...options, mode: 'local' }), /storage_dir_absolute_required/);
  assert.throws(() => requireLocalStorageRoot(home, { ...options, mode: 'local' }), /storage_must_be_in_private_home/);
  assert.throws(() => requireLocalStorageRoot(temp(t), { ...options, mode: 'local' }), /ephemeral_storage_refused/);
  const link = path.join(home, 'outside');
  fs.symlinkSync(os.tmpdir(), link);
  assert.throws(() => requireLocalStorageRoot(link, { ...options, mode: 'local' }), /ephemeral_storage_refused/);
  fs.chmodSync(dir, 0o755);
  assert.throws(() => requireLocalStorageRoot(dir, { ...options, mode: 'local' }), /storage_dir_not_private/);
});

test('independent Haiku preflight is bounded and prompt contains no Scout predictions', () => {
  const corpus = loadCorpus();
  const plan = preflight(corpus);
  assert.equal(plan.modelId, MODEL);
  assert.equal(plan.calls, 24);
  assert.equal(plan.worstCaseReservationUsd, 0.91581);
  assert.equal(plan.hardCeilingUsd, 1.25);
  assert.equal(plan.fits, true);
  const prompt = requestFor(corpus.pages[0]);
  assert.equal(prompt.max_tokens, 3500);
  assert.doesNotMatch(prompt.system, /Scout prediction|benchmark result|expected answer/i);
  assert.ok(prompt.messages[0].content.includes(corpus.pages[0].text));
});

test('source evidence checks reject fabricated quotes, missing actor/facility, wrong geography and unsupported buyer', () => {
  const quote = 'Acme Manufacturing opened a warehouse in Nashua, NH on December 1, 2026.';
  const page = { id: 'p01', source: { textSha256: 'a'.repeat(64) }, text: quote };
  const event = { category: 'opening_or_expansion', organizationName: 'Acme Manufacturing', actorRole: 'operator',
    facilityKind: 'warehouse', facilityIdentity: 'warehouse', city: 'Nashua', state: 'NH', eventDate: '2026-12-01',
    dateBasis: 'stated_in_source', roleQuotes: [quote], relatedParties: [],
    purchasingResponsibility: 'unresolved', supportingQuotes: [quote] };
  const label = { id: 'p01', sourceSha256: page.source.textSha256, eventStatus: 'supported', confidence: 0.7,
    sourceSufficient: true, expectedDisposition: 'hold', dispositionReason: 'buyer unresolved',
    uncertainties: ['cleaning buyer'], purchasingDecisionMaker: { certainty: 'unresolved' }, events: [event] };
  assert.deepEqual(verifyCase(label, page), []);
  assert.ok(verifyCase({ ...label, events: [{ ...event, supportingQuotes: ['Fabricated quote about Acme'] }] }, page).includes('events[0].quote_not_in_source'));
  assert.ok(verifyCase({ ...label, events: [{ ...event, organizationName: 'Other Firm' }] }, page).includes('events[0].organization_not_cited'));
  assert.ok(verifyCase({ ...label, events: [{ ...event, facilityIdentity: 'hospital' }] }, page).includes('events[0].facility_not_cited'));
  assert.ok(verifyCase({ ...label, events: [{ ...event, city: 'Boston' }] }, page).includes('events[0].out_of_territory'));
  assert.ok(verifyCase({ ...label, events: [{ ...event, eventDate: '2026-12-02' }] }, page).includes('events[0].event_date_not_cited'));
  assert.ok(verifyCase({ ...label, events: [{ ...event, eventDate: '2026-01-01' }] }, page).includes('events[0].event_date_not_cited'));
  assert.ok(verifyCase({ ...label, expectedDisposition: 'qualified' }, page).includes('events[0].unconfirmed_buyer_qualified'));
  const claimed = { ...event, purchasingResponsibility: 'established', purchasingDecisionMaker: {
    organizationName: 'Acme Manufacturing', supportingQuotes: ['Acme buys cleaning services'] } };
  assert.ok(verifyCase({ ...label, events: [claimed] }, page).includes('events[0].buyer_not_cited'));
});

test('AI-adjudicated freeze pins source and decisions without forcing 12 positives', t => {
  const corpus = loadCorpus();
  const dir = temp(t);
  const proposals = { status: 'complete', modelId: MODEL, promptVersion: PROMPT_VERSION,
    manifestSha256: corpus.manifestSha256, rows: corpus.pages.map(page => ({ id: page.id,
      sourceSha256: page.source.textSha256, modelId: MODEL, promptVersion: PROMPT_VERSION,
      status: 'received', response: JSON.stringify(noEvent(page)), label: noEvent(page) })) };
  const adjudications = { manifestSha256: corpus.manifestSha256, cases: corpus.pages.map(page => ({ id: page.id,
    sourceSha256: page.source.textSha256, resolution: 'accept', rationale: 'The immutable page does not establish a supported event.' })) };
  const file = path.join(dir, 'reference.json');
  const frozen = freezeReference({ corpus, proposals, adjudications, outFile: file });
  assert.equal(frozen.reference.labelProvenance, 'AI-adjudicated');
  assert.equal(frozen.reference.balance.meetsTwelveAndTwelve, false);
  assert.equal(frozen.reference.balance.supportedPositivePages, 0);
  assert.match(frozen.referenceSha256, /^[a-f0-9]{64}$/);
  assert.throws(() => loadReference(file, corpus), /reference_balance_shortfall/);
  assert.throws(() => freezeReference({ corpus, proposals, adjudications, outFile: file }), { code: 'EEXIST' });
  adjudications.cases[0].sourceSha256 = 'b'.repeat(64);
  assert.throws(() => freezeReference({ corpus, proposals, adjudications, outFile: path.join(dir, 'bad.json') }), /adjudication_missing/);
  adjudications.cases[0].sourceSha256 = corpus.pages[0].source.textSha256;
  proposals.rows[0].label = { ...proposals.rows[0].label, expectedDisposition: 'qualified' };
  assert.throws(() => freezeReference({ corpus, proposals, adjudications, outFile: path.join(dir, 'tampered.json') }), /proposal_response_mismatch/);
});

test('balanced AI-adjudicated reference loads only with source-backed held positives', t => {
  const quote = 'Acme Manufacturing opened a warehouse in Nashua, NH on December 1, 2026.';
  const corpus = { manifestSha256: 'f'.repeat(64), pages: Array.from({ length: 24 }, (_, i) => {
    const id = `${i < 12 ? 'p' : 'n'}${String(i % 12 + 1).padStart(2, '0')}`;
    const text = i < 12 ? quote : 'There is no confirmed commercial opening in this source.';
    return { id, text, source: { textSha256: crypto.createHash('sha256').update(text).digest('hex') } };
  }) };
  const positive = page => ({ ...noEvent(page), eventStatus: 'supported', expectedDisposition: 'hold',
    dispositionReason: 'Event supported, cleaning buyer unresolved', events: [{
      category: 'opening_or_expansion', organizationName: 'Acme Manufacturing', actorRole: 'operator',
      roleQuotes: [quote], facilityKind: 'warehouse', facilityIdentity: 'warehouse', city: 'Nashua', state: 'NH',
      eventDate: '2026-12-01', dateBasis: 'stated_in_source', purchasingResponsibility: 'unresolved',
      supportingQuotes: [quote], relatedParties: [] }] });
  const proposals = { status: 'complete', modelId: MODEL, promptVersion: PROMPT_VERSION,
    manifestSha256: corpus.manifestSha256, rows: corpus.pages.map((page, i) => {
      const label = i < 12 ? positive(page) : noEvent(page);
      return { id: page.id, sourceSha256: page.source.textSha256, modelId: MODEL,
        promptVersion: PROMPT_VERSION, status: 'received', response: JSON.stringify(label), label };
    }) };
  const adjudications = { manifestSha256: corpus.manifestSha256, cases: corpus.pages.map(page => ({
    id: page.id, sourceSha256: page.source.textSha256, resolution: 'accept',
    rationale: 'Exact source quotation supports the documented disposition.' })) };
  const file = path.join(temp(t), 'balanced.json');
  const frozen = freezeReference({ corpus, proposals, adjudications, outFile: file });
  assert.equal(frozen.reference.balance.meetsTwelveAndTwelve, true);
  assert.equal(loadReference(file, corpus).referenceSha256, frozen.referenceSha256);
});

test('held event counts toward event recall while purchasing remains unresolved and no prospect is admitted', () => {
  const expected = { category: 'opening_or_expansion', organizationName: 'Acme', city: 'Nashua',
    eventDate: '2026-12-01', actorRole: 'operator', purchasingResponsibility: 'unresolved' };
  const ref = { cases: [{ id: 'p01', eventStatus: 'supported', events: [expected], expectedDisposition: 'hold',
    purchasingDecisionMaker: { certainty: 'unresolved' } }] };
  const result = score([{ id: 'p01', status: 'read', verified: [{ ...expected, role: 'facility_owner_or_operator' }],
    canonicalQualified: [], canonicalDisposition: 'hold', admitted: [], deterministic: [] }], ref);
  assert.equal(result.metrics.eventIntelligence.recall, 1);
  assert.equal(result.metrics.eventIntelligence.precision, 1);
  assert.equal(result.metrics.commercialResponsibility.roleAccuracy, 1);
  assert.equal(result.metrics.canonicalQualification.held, 1);
  assert.equal(result.metrics.canonicalQualification.falseAdmissions, 0);
  assert.equal(result.productionAcceptance, false);
});

test('misattributed date, geography and buyer are distinct from event detection; real allocation would be a false admission', () => {
  const expected = { category: 'opening_or_expansion', organizationName: 'Actual Tenant', city: 'Nashua',
    eventDate: '2026-12-01', actorRole: 'tenant', purchasingResponsibility: 'unresolved' };
  const ref = { cases: [{ id: 'p01', events: [expected], expectedDisposition: 'hold',
    purchasingDecisionMaker: { certainty: 'unresolved' } }] };
  const claim = { ...expected, organizationName: 'Landlord', city: 'Manchester', eventDate: '2026-12-02',
    role: 'facility_owner_or_operator' };
  const result = score([{ id: 'p01', status: 'read', verified: [claim], admitted: [claim],
    buyerClaims: [{ organizationName: 'Landlord' }], canonicalDisposition: 'qualified', deterministic: [] }], ref);
  assert.equal(result.metrics.eventIntelligence.detected, 1);
  assert.equal(result.metrics.eventIntelligence.attributionAccuracy, 0);
  assert.equal(result.metrics.eventIntelligence.dateAccuracy, 0);
  assert.equal(result.metrics.eventIntelligence.geographyAccuracy, 0);
  assert.equal(result.metrics.commercialResponsibility.roleAccuracy, 0);
  assert.equal(result.metrics.commercialResponsibility.unsupportedBuyerClaims, 1);
  assert.equal(result.metrics.canonicalQualification.falseAdmissions, 1);
  assert.equal(result.metrics.commercialResponsibility.criticalOwnershipErrors, 1);
});

test('provider-mocked labeling reserves every attempt, records responses, and never redispatches after interruption', async t => {
  const corpus = loadCorpus();
  const dir = temp(t);
  const file = path.join(dir, 'labels.json');
  let calls = 0;
  const client = { messages: { create: async (_params, opts) => {
    assert.equal(opts.maxRetries, 0);
    const page = corpus.pages[calls++];
    return { model: MODEL, stop_reason: 'end_turn', usage: { input_tokens: 1000, output_tokens: 100 },
      content: [{ type: 'text', text: JSON.stringify(noEvent(page)) }] };
  } } };
  const result = await runLabeling({ corpus, outFile: file, client });
  assert.equal(calls, 24);
  assert.equal(result.status, 'complete');
  assert.equal(result.spend.attempts, 24);
  assert.equal(result.spend.uncertain, 0);
  assert.ok(result.spend.committedUsd <= 1.25);
  assert.ok(result.rows.every(row => row.sourceSha256 && row.response && row.modelId === MODEL));
  await assert.rejects(runLabeling({ corpus, outFile: file, client }), { code: 'EEXIST' });
  assert.equal(calls, 24);
  const uncertain = await runLabeling({ corpus, outFile: path.join(dir, 'uncertain.json'),
    client: { messages: { create: async () => { throw Object.assign(new Error('lost'), { status: 503 }); } } } });
  assert.equal(uncertain.status, 'aborted');
  assert.equal(uncertain.spend.uncertain, 1);
  assert.equal(uncertain.spend.committedUsd, uncertain.rows[0].reserveUsd);
  const unpriced = await runLabeling({ corpus, outFile: path.join(dir, 'unpriced.json'),
    client: { messages: { create: async () => ({ model: MODEL, stop_reason: 'end_turn',
      usage: {}, content: [{ type: 'text', text: JSON.stringify(noEvent(corpus.pages[0])) }] }) } } });
  assert.equal(unpriced.status, 'aborted');
  assert.equal(unpriced.spend.uncertain, 1);
  assert.equal(unpriced.rows.length, 1);
});

test('dated served model is accepted; unrelated and invalid variants fail closed', async t => {
  assert.equal(servedModelMatches(MODEL, MODEL), true);
  assert.equal(servedModelMatches(MODEL, 'claude-haiku-4-5-20251001'), true);
  for (const served of ['claude-sonnet-4-5-20251001', 'claude-haiku-4-5-20251001-extra',
    'claude-haiku-4-5-20251301', 'claude-haiku-4-5-20250230'])
    assert.equal(servedModelMatches(MODEL, served), false);
  const corpus = loadCorpus();
  const dir = temp(t);
  let calls = 0;
  const dated = await runLabeling({ corpus, outFile: path.join(dir, 'dated.json'), client: { messages: {
    create: async () => ({ model: 'claude-haiku-4-5-20251001', stop_reason: 'end_turn',
      usage: { input_tokens: 1000, output_tokens: 100 },
      content: [{ type: 'text', text: JSON.stringify(noEvent(corpus.pages[calls++])) }] }) } } });
  assert.equal(dated.status, 'complete');
  assert.equal(calls, 24);
  assert.ok(dated.rows.every(row => row.status === 'received' && row.evidenceIssues.length === 0));
  calls = 0;
  const wrong = await runLabeling({ corpus, outFile: path.join(dir, 'wrong.json'), client: { messages: {
    create: async () => ({ model: 'claude-sonnet-4-5-20251001', stop_reason: 'end_turn',
      usage: { input_tokens: 1000, output_tokens: 100 },
      content: [{ type: 'text', text: JSON.stringify(noEvent(corpus.pages[calls++])) }] }) } } });
  assert.equal(wrong.status, 'aborted');
  assert.equal(wrong.abortReason, 'provider_response_unusable');
  assert.equal(wrong.rows.length, 1);
  assert.equal(calls, 1);
});

test('one complete fenced JSON object parses without relaxing missing-date evidence checks', () => {
  const label = { id: 'p02', eventDate: null };
  assert.deepEqual(parseLabelResponse(`\u0060\u0060\u0060json\n${JSON.stringify(label)}\n\u0060\u0060\u0060`), label);
  assert.throws(() => parseLabelResponse(`intro\n\u0060\u0060\u0060json\n${JSON.stringify(label)}\n\u0060\u0060\u0060`));
  assert.throws(() => parseLabelResponse(`\u0060\u0060\u0060json\n${JSON.stringify(label)}\n\u0060\u0060\u0060\nextra`));
  assert.throws(() => parseLabelResponse(`\u0060\u0060\u0060json\n${JSON.stringify(label)}\n\u0060\u0060\u0060\n\u0060\u0060\u0060json\n{}\n\u0060\u0060\u0060`));
});

test('CLI accepts numeric flag names and recovers first settled response without repeat dispatch', async t => {
  assert.deepEqual(parseArgs(['--max-usd', '1.244876', '--max-calls', '23', '--confirm-paid']),
    { 'max-usd': '1.244876', 'max-calls': '23', 'confirm-paid': true });
  const corpus = loadCorpus();
  const dir = temp(t);
  const first = corpus.pages[0];
  const plan = preflight(corpus);
  const opening = { ...noEvent(first), eventStatus: 'supported', expectedDisposition: 'hold',
    dispositionReason: 'Opening mentioned but event date unresolved', events: [{
      category: 'opening_or_expansion', organizationName: 'Mark Stebbins Community Center',
      actorRole: 'unresolved', roleQuotes: ['Mark Stebbins Community Center opens in Manchester'],
      facilityKind: 'other', facilityIdentity: 'Community Center', city: 'Manchester', state: 'NH',
      eventDate: null, dateBasis: 'not_stated', purchasingResponsibility: 'unresolved',
      supportingQuotes: ['Mark Stebbins Community Center opens in Manchester'], relatedParties: [] }] };
  const fenced = `\u0060\u0060\u0060json\n${JSON.stringify(opening)}\n\u0060\u0060\u0060`;
  const original = { spec: 'SPEC-SCOUT-P0-FIELD-SCORING-002', status: 'aborted', abortReason: 'provider_response_unusable',
    modelId: MODEL, promptVersion: PROMPT_VERSION, manifestSha256: corpus.manifestSha256, plan,
    rows: [{ id: first.id, sourceSha256: first.source.textSha256, modelId: MODEL,
      promptVersion: PROMPT_VERSION, reservationId: 'first-reservation', reserveUsd: plan.rows[0].reserveUsd,
      status: 'unusable', servedModel: 'claude-haiku-4-5-20251001',
      response: fenced, usage: { input_tokens: 4624, output_tokens: 100 },
      settledUsd: RECORDED_SPEND_USD }],
    spend: { maxUsd: 1.25, attempts: 1, settled: 1, uncertain: 0, overruns: 0,
      openReservations: 0, settledUsd: RECORDED_SPEND_USD,
      committedUsd: RECORDED_SPEND_USD, refused: null } };
  const artifactFile = path.join(dir, 'original.json');
  const originalBytes = Buffer.from(JSON.stringify(original));
  fs.writeFileSync(artifactFile, originalBytes);
  const recovery = inspectRecovery(corpus, artifactFile);
  assert.equal(recovery.remainingCeilingUsd, REMAINING_USD);
  assert.equal(recovery.remainingCalls, 23);
  assert.equal(recovery.row.status, 'received');
  assert.equal(recovery.row.label.events[0].eventDate, null);
  assert.ok(recovery.row.evidenceIssues.includes('events[0].event_date_not_cited'));
  assert.equal(recovery.row.validationStatus, 'needs_adjudication');
  let dispatched = 0;
  const outFile = path.join(dir, 'continued.json');
  const continued = await runLabeling({ corpus, outFile, recovery,
    client: { messages: { create: async () => ({ model: 'claude-haiku-4-5-20251001', stop_reason: 'end_turn',
      usage: { input_tokens: 1000, output_tokens: 100 },
      content: [{ type: 'text', text: JSON.stringify(noEvent(corpus.pages[++dispatched])) }] }) } } });
  assert.equal(dispatched, 23);
  assert.equal(continued.rows.length, 24);
  assert.equal(continued.status, 'complete');
  assert.equal(continued.rows[0].response, fenced);
  assert.equal(continued.rows[0].reservationId, 'first-reservation');
  assert.deepEqual(continued.rows[0].usage, { input_tokens: 4624, output_tokens: 100 });
  assert.equal(continued.rows[0].sourceSha256, first.source.textSha256);
  assert.equal(continued.spend.attempts, 23);
  assert.ok(continued.spend.totalCommittedUsd <= 1.25);
  assert.deepEqual(fs.readFileSync(artifactFile), originalBytes, 'original artifact remains immutable');
  await assert.rejects(runLabeling({ corpus, outFile, recovery, client: { messages: { create: () => {} } } }), { code: 'EEXIST' });
  original.rows[0].servedModel = 'claude-sonnet-4-5-20251001';
  fs.writeFileSync(path.join(dir, 'wrong-model.json'), JSON.stringify(original));
  assert.throws(() => inspectRecovery(corpus, path.join(dir, 'wrong-model.json')), /first_call_not_recoverable/);
  original.rows[0].servedModel = 'claude-haiku-4-5-20251001';
  original.rows[0].sourceSha256 = '0'.repeat(64);
  fs.writeFileSync(path.join(dir, 'wrong-source.json'), JSON.stringify(original));
  assert.throws(() => inspectRecovery(corpus, path.join(dir, 'wrong-source.json')), /first_call_not_recoverable/);
  original.rows[0].sourceSha256 = first.source.textSha256;
  original.spend.settledUsd = 0.006;
  fs.writeFileSync(path.join(dir, 'wrong-cost.json'), JSON.stringify(original));
  assert.throws(() => inspectRecovery(corpus, path.join(dir, 'wrong-cost.json')), /first_call_cost_not_reconciled/);
});

test('terminal transcript reconstruction uses private local storage and refuses replay', async t => {
  const corpus = loadCorpus();
  const dir = temp(t);
  const local = localStorage(t);
  const first = corpus.pages[0], plan = preflight(corpus);
  const quote = 'The Mark Stebbins Community Center is officially open Wednesday, but it has been in the works for quite some time.';
  const label = { ...noEvent(first), eventStatus: 'supported', expectedDisposition: 'hold',
    sourceSufficient: false, dispositionReason: 'Opening cited; exact event date and buyer unresolved.',
    events: [{ category: 'opening_or_expansion', organizationName: 'Mark Stebbins Community Center',
      actorRole: 'unresolved', roleQuotes: [quote], facilityKind: 'other',
      facilityIdentity: 'Mark Stebbins Community Center', city: 'Manchester', state: 'NH',
      eventDate: null, dateBasis: 'not_stated', purchasingResponsibility: 'unresolved',
      supportingQuotes: [quote, 'Mark Stebbins Community Center opens in Manchester'], relatedParties: [] }] };
  const response = `\u0060\u0060\u0060json\n${JSON.stringify(label)}\n\u0060\u0060\u0060`;
  const original = { spec: 'SPEC-SCOUT-P0-FIELD-SCORING-002', status: 'aborted',
    abortReason: 'provider_response_unusable', modelId: MODEL, promptVersion: PROMPT_VERSION,
    manifestSha256: corpus.manifestSha256, plan, rows: [{ id: first.id,
      sourceSha256: first.source.textSha256, modelId: MODEL, promptVersion: PROMPT_VERSION,
      reservationId: 'original-id', reserveUsd: plan.rows[0].reserveUsd,
      status: 'unusable', servedModel: 'claude-haiku-4-5-20251001', response,
      usage: { input_tokens: 1059, output_tokens: 813 }, settledUsd: RECORDED_SPEND_USD }],
    spend: { maxUsd: 1.25, committedUsd: RECORDED_SPEND_USD, settledUsd: RECORDED_SPEND_USD,
      attempts: 1, settled: 1, uncertain: 0, overruns: 0, openReservations: 0, refused: null } };
  const transcript = Buffer.from(`user@render:/app$ cat /tmp/scout-field-labels.json\n${JSON.stringify(original, null, 2)}\nuser@render:/app$ cat again\n${JSON.stringify(original, null, 2)}\n`);
  assert.equal(extractCapturedArtifact(transcript).occurrences, 2);
  const syntheticTranscriptFile = path.join(dir, 'synthetic-transcript.txt');
  fs.writeFileSync(syntheticTranscriptFile, transcript);
  const cliInspection = require('node:child_process').spawnSync(process.execPath,
    [path.join(__dirname, '../scripts/scoutFieldLabeling.js'), '--inspect-transcript',
      '--transcript', syntheticTranscriptFile], { encoding: 'utf8' });
  assert.equal(cliInspection.status, 2);
  assert.match(cliInspection.stderr, /unrecognized_transcript_provenance/);
  assert.throws(() => reconstructTranscript({ corpus, transcriptBytes: transcript, storageDir: dir,
    storageMode: 'local', runId: 'recovery-001', inspectOriginal: inspectRecovery,
    storageOptions: { homeDir: dir } }), /ephemeral_storage_refused/);
  const saved = reconstructTranscript({ corpus, transcriptBytes: transcript, storageDir: local.dir,
    storageMode: 'local', runId: 'recovery-001', inspectOriginal: inspectRecovery, storageOptions: local.options });
  assert.equal(saved.report.classification, 'reconstructed_from_captured_terminal_transcript');
  assert.ok(saved.report.unverifiableOriginalMetadata.includes('original_render_file_sha256'));
  assert.equal(JSON.parse(fs.readFileSync(path.join(saved.runDir, ARTIFACT_NAME))).reconstruction.originalRenderFileSha256, null);
  assert.equal(saved.report.validationStatus, 'needs_adjudication');
  assert.ok(saved.report.evidenceIssues.includes('events[0].event_date_not_cited'));
  const reconstructed = path.join(saved.runDir, ARTIFACT_NAME);
  assert.equal(fs.statSync(reconstructed).mode & 0o777, 0o400);
  assert.equal(fs.statSync(path.join(saved.runDir, TRANSCRIPT_NAME)).mode & 0o777, 0o400);
  assert.equal(verifyReconstructedArtifact(reconstructed).artifactSha256, saved.report.reconstructedArtifactSha256);
  const recovery = inspectRecovery(corpus, reconstructed);
  assert.equal(recovery.row.label.events[0].eventDate, null);
  let dispatched = 0;
  const checkpointFile = path.join(saved.runDir, 'continued-interrupted.json');
  claimContinuation(reconstructed, checkpointFile, recovery.artifactSha256);
  const interrupted = await runLabeling({ corpus, outFile: checkpointFile, recovery,
    client: { messages: { create: async () => { dispatched++; throw Object.assign(new Error('lost'), { status: 503 }); } } } });
  assert.equal(interrupted.status, 'aborted');
  assert.equal(dispatched, 1);
  const checkpoint = JSON.parse(fs.readFileSync(checkpointFile));
  assert.equal(checkpoint.rows.length, 2);
  assert.equal(checkpoint.rows[0].id, 'p02');
  assert.equal(checkpoint.recovery.classification, 'reconstructed_from_captured_terminal_transcript');
  assert.equal(checkpoint.recovery.originalRenderFileSha256, null);
  assert.equal(checkpoint.rows[1].status, 'uncertain');
  assert.ok(checkpoint.spend.totalCommittedUsd <= 1.25);
  await assert.rejects(runLabeling({ corpus, outFile: checkpointFile, recovery,
    client: { messages: { create: async () => { dispatched++; } } } }), { code: 'EEXIST' });
  assert.throws(() => claimContinuation(reconstructed, path.join(saved.runDir, 'second-run.json'), recovery.artifactSha256),
    { code: 'EEXIST' });
  assert.equal(dispatched, 1, 'interrupted provider call is never replayed');
  assert.throws(() => reconstructTranscript({ corpus, transcriptBytes: transcript, storageDir: local.dir,
    storageMode: 'local', runId: 'recovery-001', inspectOriginal: inspectRecovery, storageOptions: local.options }), { code: 'EEXIST' });
  const tampered = Buffer.from(`${transcript.toString()}\nchanged`);
  fs.chmodSync(path.join(saved.runDir, TRANSCRIPT_NAME), 0o600);
  fs.writeFileSync(path.join(saved.runDir, TRANSCRIPT_NAME), tampered);
  assert.throws(() => verifyReconstructedArtifact(reconstructed), /reconstruction_integrity_mismatch/);
  assert.throws(() => extractCapturedArtifact(Buffer.from(`${transcript}\n${JSON.stringify({ ...original, abortReason: 'different' })}`)),
    /conflicting_artifact_captures/);
});
