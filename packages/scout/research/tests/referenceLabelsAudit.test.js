'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const { createHash } = require('node:crypto');
const { CASES, NOW } = require('../eval/corpusIndex');
const { N07_OPENING_V1, N07_SOURCE_SHA256, referenceCases } = require('../eval/referenceLabels');
const { verifyReading } = require('../EvidenceVerifier');
const { qualifyTriggerEventCandidate } = require('../../../../services/anchorTriggerEventQualification');
const captured = require('../eval/fixtures/scout-live-evaluation.json');

test('n07 source supports Northgate opening, while Lumen is the closing party', () => {
  const original = CASES.find((c) => c.id === 'n07_wrong_party_in_sentence');
  assert.equal(createHash('sha256').update(original.pageText).digest('hex'), N07_SOURCE_SHA256);
  assert.match(original.pageText, /Northgate Plastics opened a new plant in Londonderry, NH on December 1, 2026/);
  assert.match(original.pageText, /Lumen Foods, which closed its Londonderry plant the same day/);
  const corrected = referenceCases(CASES, N07_OPENING_V1).find((c) => c.id === original.id);
  assert.deepEqual(corrected.truth, [{ buyer: 'Northgate Plastics', city: 'Londonderry',
    eventDate: '2026-12-01', category: 'opening_or_expansion' }]);
  assert.deepEqual(original.truth, [], 'original benchmark is unchanged');
  const allCorrected = referenceCases(CASES, N07_OPENING_V1);
  for (const [index, entry] of CASES.entries()) {
    if (entry.id !== original.id) assert.equal(allCorrected[index], entry, `untouched control ${entry.id}`);
  }
  assert.throws(() => referenceCases(CASES.map((c) => c.id === original.id
    ? { ...c, pageText: `${c.pageText} changed` } : c), N07_OPENING_V1),
  { code: 'reference_source_mismatch' });
  const live = captured.raw.find((row) => row.page === original.id);
  const northgate = verifyReading(live.reading, original.pageText, { now: NOW });
  assert.equal(northgate.events[0].status, 'verified');
  assert.equal(northgate.events[0].claim.organizationName, 'Northgate Plastics');
  assert.equal(northgate.admissionEligible, false);
  const lumen = verifyReading(original.faulty[0].reading, original.pageText, { now: NOW });
  assert.notEqual(lumen.events[0].status, 'verified');
  assert.equal(lumen.events[0].observation, null);
});

test('a benchmark event label cannot substitute for canonical source or facility qualification', () => {
  const original = CASES.find((c) => c.id === 'n07_wrong_party_in_sentence');
  const live = captured.raw.find((row) => row.page === original.id);
  const shadow = verifyReading(live.reading, original.pageText, { now: NOW }).events[0].observation;
  const bare = qualifyTriggerEventCandidate(shadow, { missionCities: ['Londonderry'] });
  assert.equal(bare.reason, 'missing_source_url');
  // Even fixture-only retrieval metadata cannot turn "plant" into the
  // canonical parser's explicit "manufacturing plant" evidence.
  const fixtureUrl = 'https://fixture.example/n07';
  const withFixtureMetadata = qualifyTriggerEventCandidate({ ...shadow,
    evidenceUrl: fixtureUrl, observedFacts: [original.pageText],
    sourceInvestigation: { status: 'retrieved', evidenceAuthority: 'source_page_excerpt',
      finalUrl: fixtureUrl, freshness: 'fresh' },
  }, { missionCities: ['Londonderry'] });
  assert.equal(withFixtureMetadata.reason, 'event_evidence_incomplete');
});

test('all other captured negative controls remain unverified under the corrected verifier', () => {
  const controls = CASES.filter((c) => !c.truth.length && c.id !== 'n07_wrong_party_in_sentence');
  assert.ok(controls.length >= 15);
  for (const c of controls) {
    const row = captured.raw.find((r) => r.page === c.id);
    if (!row.reading) continue;
    const verified = verifyReading(row.reading, c.pageText, { now: NOW }).events.filter((e) => e.status === 'verified');
    assert.deepEqual(verified, [], c.id);
  }
});
