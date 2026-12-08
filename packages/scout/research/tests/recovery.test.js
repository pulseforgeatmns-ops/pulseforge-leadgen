'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const crypto = require('node:crypto');
const path = require('node:path');
const { replayCaptured } = require('../eval/replayCaptured');
const { verifyReading } = require('../EvidenceVerifier');
const { validateReading } = require('../contracts');
const { CASES, NOW } = require('../eval/corpusIndex');
const { clone } = require('../eval/readingBuilder');

const ARTIFACT = path.join(__dirname, '../eval/fixtures/scout-live-evaluation.json');
const SHA = '381a2f8039ab73252576dbcdcf56a9d9dfc8f73b1a1854f39078da8fe038b45c';
const page = (prefix) => CASES.find((c) => c.id.startsWith(prefix));

test('immutable 41-reading replay separates published labels from audited reference', () => {
  const bytes = fs.readFileSync(ARTIFACT);
  assert.equal(crypto.createHash('sha256').update(bytes).digest('hex'), SHA);
  const result = replayCaptured(JSON.parse(bytes));
  assert.equal(result.baseline.live.truePositives, 6);
  assert.equal(result.baseline.live.recall, 0.4);
  assert.equal(result.baseline.probes.correctBuyerRate, 0.333);
  assert.equal(result.replay.live.truePositives, 15);
  assert.equal(result.replay.live.falseAdmissions, 1, 'original n07 label stays visible');
  assert.equal(result.auditedReference.live.truePositives, 16);
  assert.equal(result.auditedReference.live.falseAdmissions, 0);
  assert.equal(result.auditedReference.probes, undefined);
  assert.equal(result.replay.probes.correctBuyerRate, 1);
  assert.equal(result.cases.length, 41);
  for (const id of ['o02_', 'o03_', 'o06_', 'o08_']) {
    assert.equal(result.cases.find((c) => c.id.startsWith(id)).replayProbe, 'correct');
  }
});

test('bounded context recovery generalizes to a different actor, but cannot manufacture evidence', () => {
  const c = page('g05_');
  const oldName = 'Pine Ridge Poultry LLC';
  const replacement = 'Harbor Valley Fabrics LLC';
  const raw = clone(c.honest);
  const newReading = JSON.parse(JSON.stringify(raw).replaceAll(oldName, replacement));
  const newPage = c.pageText.replaceAll(oldName, replacement);
  const found = verifyReading(validateReading(newReading), newPage, { now: NOW });
  assert.equal(found.events[0].status, 'verified');
  assert.equal(found.admissionEligible, false);

  const fabricated = clone(newReading);
  fabricated.events[0].observedFacts[0].statement += ' and signed a $900000 cleaning contract';
  const denied = verifyReading(validateReading(fabricated), newPage, { now: NOW });
  assert.equal(denied.events[0].status, 'rejected');
  assert.equal(denied.events[0].recovery.kind, 'terminal');
  assert.equal(denied.events[0].observation, null);
});

test('recoverable gaps and terminal rejection remain distinct', () => {
  const c = page('n02_');
  const ambiguous = verifyReading(validateReading(clone(c.honest)), c.pageText, { now: NOW });
  assert.notEqual(ambiguous.events[0].status, 'verified');
  assert.equal(ambiguous.events[0].observation, null);
  const good = page('g07_');
  const reading = clone(good.honest);
  const publicationOnly = clone(reading);
  publicationOnly.events[0].eventDate = { value: reading.publicationDate.value, basis: 'stated_in_source', quotes: [...reading.publicationDate.quotes] };
  const denied = verifyReading(validateReading(publicationOnly), good.pageText, { now: NOW });
  assert.equal(denied.events[0].status, 'rejected');
});
