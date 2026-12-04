'use strict';

const { describe, it } = require('node:test');
const assert = require('node:assert/strict');

const { evaluateFacilityBuyerCandidate } = require('../services/acquisitionFacilityBuyerQualification');
const { evaluateTargetingRationale } = require('../utils/targetingRationaleGate');
const { evaluateOutreachMessage } = require('../services/outreachMessageEvaluation');
const { deterministicChecks } = require('../services/paigeGovernedOutreachComposer');
const { buildVerifiedAnchorKnowledge } = require('../utils/anchorVerifiedBusinessKnowledge');
const { requireGovernedPaigeComposition } = require('../services/anchorGovernedPaigePipeline');

describe('Anchor acquisition local preparation chain', () => {
  const goodEvidence = [
    { statement: 'Signs outsourcing janitorial contracts annually', source: 'scout_web', kind: 'outsourcing_signal' },
    { statement: 'Facility operations manager identified on leadership page', source: 'scout_web', kind: 'facility_operator' },
  ];
  const joshEvidence = [
    { statement: 'Listed as commercial office in Places.', source: 'google_places', kind: 'facility_buyer' },
  ];

  it('rejects Josh-style commercial office interiors without buyer evidence at qualification', () => {
    const evaluation = evaluateFacilityBuyerCandidate({
      name: 'Commercial Office Interiors LLC',
      vertical: 'commercial_office',
      rationale: 'Office interiors contractor with long generic rationale that is not backed by structured evidence rows.',
      targetingAlignment: { facilityBuyer: false },
      evidence: joshEvidence,
    });
    assert.equal(evaluation.eligible, false);
    assert.match(String(evaluation.code), /not_facility_buyer|insufficient_qualification_evidence/);
  });

  it('blocks unsupported rationale even when disposition pursue is attempted', () => {
    const record = {
      targetingRationale: 'Unrelated vendor marketing copy without facility evidence.',
      targetingAlignment: { facilityBuyer: true },
      evidence: goodEvidence,
      facilityContext: { vertical: 'medical_clinic', facilityBuyer: true },
    };
    const gate = evaluateTargetingRationale({ disposition: 'pursue', record });
    assert.equal(gate.allowed, false);
    assert.equal(gate.code, 'rationale_unsupported');
  });

  it('accepts sourced facility buyer chain through preparation gates', () => {
    const record = {
      targetingRationale: `${goodEvidence[0].statement} ${goodEvidence[1].statement}`,
      targetingAlignment: { facilityBuyer: true },
      evidence: goodEvidence,
      facilityContext: { vertical: 'medical_clinic', facilityBuyer: true },
    };
    const gate = evaluateTargetingRationale({ disposition: 'pursue', record });
    assert.equal(gate.allowed, true);
    const message = {
      subject: 'Cleaning quotes for your Manchester clinic',
      body: 'Hi Jamie,\n\nWe help medical clinics around Greater Manchester with recurring janitorial service and can quote on a steady schedule.\n\nWould you be open to a quick conversation?',
    };
    const evaluation = evaluateOutreachMessage(message, {
      targetingRationale: record.targetingRationale,
      facilityContext: record.facilityContext,
      facilityType: 'medical_clinic',
      greetingName: 'Jamie',
      tenantKnowledge: buildVerifiedAnchorKnowledge(),
      evidenceStatements: goodEvidence.map((e) => e.statement),
    });
    assert.equal(evaluation.ok, true);
    assert.deepEqual(deterministicChecks(message, {
      greetingName: 'Jamie',
      evidenceStatements: goodEvidence.map((e) => e.statement),
    }), []);
  });

  it('requires governed Paige composition only for governed facility-buyer acquisition', () => {
    assert.equal(
      requireGovernedPaigeComposition(
        { tenantId: '10', missionKind: 'facility_buyer' },
        { mode: 'shadow', policy: { preparationOnly: true, missionKind: 'facility_buyer' } },
      ),
      true,
    );
    assert.equal(requireGovernedPaigeComposition({ tenantId: '10' }), false);
    assert.equal(
      requireGovernedPaigeComposition({
        tenantId: '10',
        objective: 'Acquire new customers for Anchor Cleaning: facility buyers in Greater Manchester.',
      }),
      false,
    );
    assert.equal(requireGovernedPaigeComposition({ tenantId: '13' }), false);
  });
});