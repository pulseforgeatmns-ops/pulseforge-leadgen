'use strict';

const { describe, it } = require('node:test');
const assert = require('node:assert/strict');
const { isAuthorizedOutboundSenderResolution } = require('../utils/aoCommunicationIdentity');
const { evaluateOutreachMessage } = require('../services/outreachMessageEvaluation');
const fs = require('node:fs');
const path = require('node:path');

describe('replacement canary acquisition repair', () => {
  it('accepts canonical tenant fallback sender when AO identity is not configured', () => {
    const resolution = {
      usedAoSender: false,
      reason: 'ao_identity_not_configured',
      sender: { senderEmail: 'jacob@goanchorcleaning.com', senderName: 'Jacob Maynard' },
    };
    assert.equal(isAuthorizedOutboundSenderResolution(resolution), true);
    assert.equal(
      isAuthorizedOutboundSenderResolution({ sender: { senderEmail: 'jacob@goanchorcleaning.com' }, reason: 'missing_fallback' }),
      false,
    );
  });

  it('rejects property-manager copy without qualification evidence', () => {
    const evaluation = evaluateOutreachMessage(
      { subject: 'Cleaning', body: 'Property managers often need reliable janitorial support.' },
      { targetingRationale: 'Commercial office interiors firm in Manchester.', evidenceStatements: ['Office tenant'] },
    );
    assert.equal(evaluation.ok, false);
    assert.ok(evaluation.failures.includes('property_manager_language_without_evidence'));
  });

  it('prepare-only orchestrator runs governed acquisition repair before review', () => {
    const src = fs.readFileSync(
      path.join(__dirname, '../scripts/engineering/replacementCanaryReviewOrchestrator.cjs'),
      'utf8',
    );
    assert.match(src, /repairReplacementCanaryAcquisitionPath/);
    assert.match(src, /acquisitionRepair/);
    assert.match(src, /isAuthorizedOutboundSenderResolution/);
  });
});