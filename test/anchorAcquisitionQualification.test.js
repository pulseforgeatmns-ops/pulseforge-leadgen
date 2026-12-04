'use strict';

const { describe, it } = require('node:test');
const assert = require('node:assert/strict');
const {
  evaluateFacilityBuyerCandidate,
  normalizedEvidenceRows,
} = require('../services/acquisitionFacilityBuyerQualification');

describe('anchor acquisition qualification evidence binding', () => {
  it('does not attach discovery-wide evidence to an individual candidate', () => {
    const row = {
      candidateId: 'cand-1',
      evidence: [{ statement: 'Facilities director on team page', source: 'scout_web', kind: 'facility_operator' }],
    };
    const scoped = normalizedEvidenceRows(row);
    const withDiscovery = normalizedEvidenceRows(row, {
      evidence: [
        { statement: 'Other company signal', source: 'scout_web', kind: 'outsourcing_signal' },
      ],
    });
    assert.deepEqual(scoped, withDiscovery);
    assert.equal(scoped.length, 1);
  });

  it('deduplicates identical attributable evidence rows', () => {
    const rows = normalizedEvidenceRows({
      evidence: [
        { statement: 'Annual janitorial RFP', source: 'scout', kind: 'outsourcing_signal' },
        { statement: 'Annual janitorial RFP', source: 'scout', kind: 'outsourcing_signal' },
      ],
    });
    assert.equal(rows.length, 1);
  });

  it('requires two sourced signals with substantive buyer content', () => {
    const evaluation = evaluateFacilityBuyerCandidate({
      evidence: [
        { statement: 'Publishes interior design portfolio.', source: 'site', kind: 'facility_buyer' },
        { statement: 'Listed in Google Places.', source: 'google_places', kind: 'facility_buyer' },
      ],
      targetingRationale: 'Publishes interior design portfolio. Listed in Google Places.',
      targetingAlignment: { facilityBuyer: true },
    });
    assert.equal(evaluation.eligible, false);
    assert.equal(evaluation.code, 'insufficient_qualification_evidence');
  });
});