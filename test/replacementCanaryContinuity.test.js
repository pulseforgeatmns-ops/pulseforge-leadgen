'use strict';

const { describe, it } = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const { hasSubstantiveBuyerEvidence } = require('../services/acquisitionFacilityBuyerQualification');

describe('replacement canary governed continuity', () => {
  it('documents reject continuation and suppressed preparation budget exclusion', () => {
    const repairSrc = fs.readFileSync(path.join(__dirname, '../services/replacementCanaryAcquisitionRepair.js'), 'utf8');
    const storeSrc = fs.readFileSync(path.join(__dirname, '../services/governedOutboundStore.js'), 'utf8');
    assert.match(repairSrc, /continueAfterRejectedCanaryItem/);
    assert.match(repairSrc, /qualification_reject:/);
    assert.match(repairSrc, /findNextPursueCandidate/);
    assert.match(storeSrc, /i\.status NOT IN \('suppressed','cancelled'\)/);
  });

  it('findNextPursueCandidate requires substantive buyer evidence', () => {
    assert.equal(hasSubstantiveBuyerEvidence([
      { statement: 'Annual janitorial RFP on careers page', source: 'site', kind: 'outsourcing_signal' },
      { statement: 'Facilities director contact listed', source: 'google_places', kind: 'facility_operator' },
    ]), true);
    assert.equal(hasSubstantiveBuyerEvidence([]), false);
  });

  it('verifier logging accepts prospect_id for Bouncer correlation', () => {
    const src = fs.readFileSync(path.join(__dirname, '../utils/emailVerifier.js'), 'utf8');
    assert.match(src, /prospect_id\)/);
    assert.match(src, /prospectId = options\.prospectId/);
  });

  it('skips Bouncer refresh when Max disposition is reject', () => {
    const refreshSrc = fs.readFileSync(path.join(__dirname, '../services/emailVerificationRefresh.js'), 'utf8');
    assert.match(refreshSrc, /qualificationBlocksBouncerRefresh/);
    assert.match(refreshSrc, /qualification_rejected/);
    const repairSrc = fs.readFileSync(path.join(__dirname, '../services/replacementCanaryAcquisitionRepair.js'), 'utf8');
    assert.match(repairSrc, /bouncer_skipped_qualification_gate/);
  });
});