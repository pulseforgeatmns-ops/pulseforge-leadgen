'use strict';
const test = require('node:test');
const assert = require('node:assert/strict');
const recovery = require('../services/scoutHistoricalFacilityRecovery');
const facility = require('../utils/anchorFacilityResearch');

test('historical recovery is bounded to eight distinct recorded Places identities', () => {
  assert.equal(recovery.SOURCE_CYCLE, 'obj:94904f8c-1dec-4224-967e-1f9a004c626a:4');
  assert.equal(recovery.PLACE_IDS.length, 8);
  assert.equal(new Set(recovery.PLACE_IDS).size, 8);
  assert.equal(recovery.CLASSIFIER, facility.VERSION);
});

test('only an active, matching ticket claim can write a recovered candidate', async () => {
  const sink = { recoveryItemId: 19, researchMissionId: 'mission-10', candidateKey: 'a'.repeat(64),
    claimToken: '1c9bb6a3-3ed5-4539-9363-4b855bb6cb8b' };
  let observed;
  const authorized = { query: async (sql, args) => {
    observed = { sql, args }; return { rows: [{ id: 19 }] };
  } };
  await recovery.assertRecoveryWrite(authorized, sink);
  assert.match(observed.sql, /w\.claim_token=i\.attempt_token/);
  assert.match(observed.sql, /w\.lease_until>clock_timestamp\(\)/);
  assert.deepEqual(observed.args, [19, '10', 'mission-10', sink.candidateKey, sink.claimToken]);
  await assert.rejects(recovery.assertRecoveryWrite({ query: async () => ({ rows: [] }) }, sink),
    { code: 'facility_recovery_write_fenced' });
});

test('stored dental evidence is recognized without inferring sales qualification', () => {
  const examples = [
    ['Merrimack Smiles', ['dentist']], ['Dental Designs of New England', ['dentist', 'doctor']],
    ['My Merrimack Dentist - Yelena Popkova DDS', ['dentist']], ['Brar Family Dentistry', ['dentist', 'doctor']],
    ['Shewemi Family Dental', ['dentist']], ['Something To Smile About', ['dentist']],
    ['Merrimack Dental Associates', ['health']], ['Pleasant Smiles Dental', ['dentist']],
  ];
  for (const [name, placeTypes] of examples) {
    const result = facility.evaluateFacilityResearch({ name, website: 'https://dental.example', placeTypes,
      address: '75 Daniel Webster Hwy, Merrimack, NH 03054, USA' },
    { missionSegments: ['managed_facilities'], missionCities: ['Merrimack'] });
    assert.equal(result.facilityDecision.recognition.category, 'medical_office', name);
    assert.equal(result.facilityDecision.admission.downstreamAuthorized, false, name);
    assert.equal(result.facilityDecision.procurement.independentPurchasingAuthority, false, name);
  }
  const ambiguous = facility.evaluateFacilityResearch({ name: 'Merrimack Wellness',
    website: 'https://wellness.example', placeTypes: ['health'], address: '75 Daniel Webster Hwy, Merrimack, NH 03054, USA' },
  { missionSegments: ['managed_facilities'], missionCities: ['Merrimack'] });
  assert.equal(ambiguous.facilityDecision.recognition.status, 'ambiguous');
  assert.equal(ambiguous.admitted, false);
});
