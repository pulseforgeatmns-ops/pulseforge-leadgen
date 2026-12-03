'use strict';

const { describe, it } = require('node:test');
const assert = require('node:assert/strict');
const {
  shouldEjectQueueRow,
  deferPaidVerificationBeforeBouncer,
  permanentMissionMismatch,
  parseNotesPayload,
} = require('../utils/scoutUnenrichedQueueHygiene');

describe('scout unenriched queue hygiene', () => {
  it('ejects permanent geography and qualification rejects', () => {
    assert.equal(shouldEjectQueueRow('outside_geography'), true);
    assert.equal(shouldEjectQueueRow('contradictory_business_type'), true);
    assert.equal(shouldEjectQueueRow('qualification_rejected'), true);
    assert.equal(shouldEjectQueueRow('email_unresolved'), false);
    assert.equal(shouldEjectQueueRow('qualification_evidence_deferred'), false);
  });

  it('defers paid verification when facility admission is deferred without buyer evidence', () => {
    const record = {
      client_id: 10,
      company: 'Reliable Auto LLC',
      vertical: 'dealership',
      notes: ' | facility_decision: {"admission":{"status":"deferred"},"procurement":{"missingEvidence":["purchasing_authority_and_service_scope"]}}',
    };
    const deferral = deferPaidVerificationBeforeBouncer(record);
    assert.equal(deferral.reason, 'qualification_evidence_deferred');
    assert.equal(deferral.eject, false);
  });

  it('rejects mission mismatch for legacy out-of-area rows', () => {
    const reason = permanentMissionMismatch(
      { company: 'Boston Dealer', location: 'Boston, MA', vertical: 'dealership', website: 'https://b.example', domain: 'b.example' },
      { service_area: ['Manchester', 'Bedford', 'Goffstown', 'Hooksett', 'Londonderry', 'Auburn'] },
      { structuredMission: {
        geography: { cities: ['Manchester', 'Bedford', 'Goffstown', 'Hooksett', 'Londonderry', 'Auburn'] },
        market: { eligibleSubsegments: ['managed_facilities'] },
      } },
    );
    assert.equal(reason, 'outside_geography');
  });

  it('parses nested note payloads', () => {
    const notes = 'Discovered | facility_decision: {"admission":{"status":"deferred"}} | discovery: {"discoveryCity":"Manchester"}';
    assert.equal(parseNotesPayload(notes, 'facility_decision')?.admission?.status, 'deferred');
    assert.equal(parseNotesPayload(notes, 'discovery')?.discoveryCity, 'Manchester');
  });
});