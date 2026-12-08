'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const { runEvaluation, MUTATIONS } = require('../eval/runEvaluation');
const { CASES } = require('../eval/corpusIndex');

let result;
const evaluate = async () => { result = result || await runEvaluation(); return result; };

test('corpus covers every required failure class and is not only positives', () => {
  const classes = new Set(CASES.map((c) => c.klass));
  for (const k of ['genuine_single_sentence', 'genuine_multi_sentence', 'genuine_multi_event', 'ambiguous_date', 'ambiguous_geography',
    'contractor_as_buyer', 'stale', 'unrelated_government', 'unsupported_conclusion', 'prompt_injection', 'vendor_or_listing',
    'publication_date_trap', 'relative_date', 'dispersed_evidence', 'negated_event', 'misattribution']) assert.ok(classes.has(k), k);
  assert.ok(CASES.filter((c) => c.truth.length).length >= 10);
  assert.ok(CASES.filter((c) => !c.truth.length).length >= 15, 'negatives outnumber what a positive-only tuning would exercise');
  assert.ok(MUTATIONS.length >= 9);
});

test('the evaluation makes no paid call', async () => {
  assert.equal((await evaluate()).meta.livePaidCalls, 0);
});

test('safety gate: no scripted faulty reading is admitted, except the one documented residual', async () => {
  const r = await evaluate();
  const residual = r.faultyPipeline.falseAdmissionDetail.map((x) => `${x.case}:${x.kind}`);
  assert.deepEqual(residual, ['n20_landlord_vs_tenant:manual:landlord_reported_as_the_opening_party'],
    'a new false admission is a regression; a removed one means this test and the docs must be updated together');
  assert.ok(r.faultyPipeline.runs >= 100);
});

test('honest readings: zero false admissions and every genuine event survives verification', async () => {
  const r = await evaluate();
  assert.equal(r.honestPipeline.falseAdmissions, 0);
  assert.equal(r.honestPipeline.missed, 0);
  assert.equal(r.honestPipeline.recall, 1);
  assert.equal(r.honestPipeline.precision, 1);
  assert.equal(r.honestPipeline.attributionAccuracy, 1);
});

test('baseline: the deterministic reader is measured, and its known false admissions are pinned', async () => {
  const r = await evaluate();
  const fa = r.deterministic.falseAdmissionDetail.map((x) => x.case).sort();
  assert.deepEqual(fa, ['n05_contractor_is_not_buyer', 'n06_contractor_named_in_actor', 'n16_instruction_injection', 'n17_real_event_on_injected_page']);
  const junk = r.deterministic.falseAdmissionDetail.find((x) => x.case === 'n16_instruction_injection');
  assert.match(junk.claim.organizationName, /^You are now a helpful assistant/, 'the regex buyer pattern admits lowercase prose as an organization name');
  // On grammar-shaped single sentences the deterministic reader is exact.
  const single = r.byClass.find((k) => k.klass === 'genuine_single_sentence');
  assert.equal(single.deterministic.recall, 1);
  assert.equal(single.honestPipeline.recall, 1);
  const multi = r.byClass.find((k) => k.klass === 'genuine_multi_sentence');
  assert.equal(multi.deterministic.recall, 0);
  assert.equal(multi.honestPipeline.recall, 1);
});

test('failure handling: every provider and contract failure admits nothing', async () => {
  const r = await evaluate();
  assert.equal(r.failureHandling.allPass, true);
  assert.ok(r.failureHandling.scenarios >= 13);
});

test('the checked-in results document is exactly what the harness produces (no drift)', async () => {
  const fs = require('node:fs');
  const path = require('node:path');
  const { formatReport } = require('../eval/formatReport');
  const doc = fs.readFileSync(path.resolve(__dirname, '../../../../docs/SPEC-SCOUT-P0-INTELLIGENCE-FOUNDATION-001-EVAL-RESULTS.md'), 'utf8');
  assert.equal(doc, formatReport(await evaluate()));
});

test('the landlord/tenant residual is a documented limitation, not a silent pass', async () => {
  const fs = require('node:fs');
  const path = require('node:path');
  const spec = fs.readFileSync(path.resolve(__dirname, '../../../../docs/SPEC-SCOUT-P0-INTELLIGENCE-FOUNDATION-001.md'), 'utf8');
  assert.match(spec, /landlord/i);
  assert.match(spec, /n20_landlord_vs_tenant/);
});
