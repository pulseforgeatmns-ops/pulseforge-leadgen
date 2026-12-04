'use strict';

const { describe, it } = require('node:test');
const assert = require('node:assert/strict');

const {
  buildRecord,
  recordHash,
  DISPOSITIONS,
} = require('../services/acquisitionCandidateDecision');
const { evaluateTargetingRationale } = require('../utils/targetingRationaleGate');
const { evaluateEmailVerificationFreshness } = require('../utils/emailVerificationFreshness');
const { evaluateOutreachMessage } = require('../services/outreachMessageEvaluation');
const { deterministicChecks } = require('../services/paigeGovernedOutreachComposer');
const { getTenantBusinessKnowledge, portalRelevantForContext } = require('../services/tenantBusinessKnowledge');
const { resolveOutboundSenderForAssignment } = require('../utils/aoCommunicationIdentity');
const {
  evaluateFacilityBuyerCandidate,
  rationaleSupported,
} = require('../services/acquisitionFacilityBuyerQualification');

describe('Anchor acquisition rollout gates', () => {
  it('records stable decision hashes for facility buyer pursuit', () => {
    const record = buildRecord({
      tenantId: '10',
      candidateId: 'f83e9af3-483e-4faa-93e6-8a41856ed18d',
      disposition: 'pursue',
      targetingRationale: 'Operates a multi-site medical clinic with outsourced cleaning contracts expiring next quarter.',
      facilityContext: { vertical: 'medical_clinic', facilityBuyer: true },
      targetingAlignment: { facilityBuyer: true, summary: 'Verified facility operator.' },
    });
    assert.ok(DISPOSITIONS.includes(record.disposition));
    assert.equal(recordHash(record), recordHash({ ...record }));
  });

  it('blocks misclassified office-interiors inventory without buyer evidence', () => {
    const gate = evaluateTargetingRationale({
      disposition: 'pursue',
      facilityType: 'commercial_office',
      record: {
        targetingAlignment: { facilityBuyer: false },
        evidence: [{ statement: 'Listed as commercial office in Places.' }],
      },
    });
    assert.equal(gate.allowed, false);
    assert.equal(gate.code, 'not_facility_buyer');
  });

  it('requires targeting rationale before preparation', () => {
    const gate = evaluateTargetingRationale({
      disposition: 'pursue',
      record: { targetingAlignment: { facilityBuyer: true } },
    });
    assert.equal(gate.allowed, false);
    assert.equal(gate.code, 'missing_targeting_rationale');
  });

  it('rejects stale Bouncer verification and mx-only fallback', () => {
    const stale = evaluateEmailVerificationFreshness({
      email_verification_provider: 'bouncer',
      email_verification_method: 'bouncer',
      email_status: 'valid',
      email_verified_at: '2025-10-19T12:00:00.000Z',
    }, { now: Date.parse('2026-12-02T12:00:00.000Z') });
    assert.equal(stale.eligible, false);
    assert.equal(stale.code, 'verification_stale');

    const mx = evaluateEmailVerificationFreshness({
      email_status: 'mx',
      email_verified_at: new Date().toISOString(),
    });
    assert.equal(mx.eligible, false);
    assert.equal(mx.code, 'mx_only_not_bouncer');

    const statusOnly = evaluateEmailVerificationFreshness({
      email_status: 'valid',
      email_verified_at: new Date().toISOString(),
    });
    assert.equal(statusOnly.eligible, false);
    assert.equal(statusOnly.code, 'bouncer_provenance_missing');
  });

  it('skips facility-buyer targeting gate for non-anchor tenants', () => {
    const gate = evaluateTargetingRationale({
      tenantId: '13',
      disposition: 'pursue',
      record: { targetingAlignment: { facilityBuyer: true } },
    });
    assert.equal(gate.allowed, true);
  });

  it('flags verbatim evidence pasted into outreach copy', () => {
    const statement = 'Signs annual janitorial outsourcing RFP every spring';
    const failures = deterministicChecks(
      { subject: 'Cleaning help', body: `Hi Jamie,\n\n${statement}\n\nOpen to a chat?` },
      { greetingName: 'Jamie', evidenceStatements: [statement] },
    );
    assert.ok(failures.includes('verbatim_evidence_fragment_in_body'));
  });

  it('flags property-manager language for office-interiors contexts', () => {
    const result = evaluateOutreachMessage({
      subject: 'Cleaning for Commercial Office Interiors LLC',
      body: 'Hi,\n\nWe help property managers keep buildings spotless.',
    }, {
      facilityContext: { vertical: 'commercial_office' },
      targetingRationale: 'Office interiors contractor.',
    });
    assert.equal(result.ok, false);
    assert.ok(result.failures.includes('property_manager_language_without_evidence'));
  });

  it('enforces natural greeting when first name is known', () => {
    const failures = deterministicChecks({
      subject: 'Commercial cleaning in Hooksett',
      body: 'Hi,\n\nI wanted to reach out about cleaning.',
    }, { greetingName: 'Josh' });
    assert.ok(failures.includes('generic_greeting_with_known_name'));
    assert.ok(failures.includes('forbidden_phrase:I wanted to reach out'));
  });

  it('exposes reusable tenant business knowledge and portal relevance', () => {
    const knowledge = getTenantBusinessKnowledge('10');
    assert.equal(knowledge.available, true);
    assert.match(knowledge.geography, /Manchester/i);
    const portal = portalRelevantForContext(knowledge, { facilityType: 'property_management' });
    assert.equal(portal.relevant, true);
    const standalone = portalRelevantForContext(knowledge, { facilityType: 'single_office' });
    assert.equal(standalone.relevant, false);
  });

  it('rejects rationale without source alignment', () => {
    const evidence = [
      { statement: 'Outsources nightly cleaning', source: 'scout', kind: 'outsourcing_signal' },
      { statement: 'Facilities director on staff page', source: 'scout', kind: 'facility_operator' },
    ];
    assert.equal(rationaleSupported({ targetingRationale: 'Generic unrelated vendor pitch text.' }, evidence), false);
    const gate = evaluateTargetingRationale({
      disposition: 'pursue',
      record: {
        targetingRationale: 'Generic unrelated vendor pitch text.',
        targetingAlignment: { facilityBuyer: true },
        evidence,
        facilityContext: { vertical: 'medical_clinic' },
      },
    });
    assert.equal(gate.code, 'rationale_unsupported');
  });

  it('rejects Josh-style office interiors candidate at qualification', () => {
    const evaluation = evaluateFacilityBuyerCandidate({
      name: 'Commercial Office Interiors',
      vertical: 'office_interiors',
      targetingRationale: 'Commercial office interiors vendor.',
      evidence: [{ statement: 'Interior design portfolio', source: 'site', kind: 'facility_buyer' }],
    });
    assert.equal(evaluation.eligible, false);
  });

  it('distinguishes missing AO identity configuration from unassigned AO', () => {
    const unassigned = resolveOutboundSenderForAssignment({
      identity: null,
      fallbackSender: { senderEmail: 'jacob@goanchorcleaning.com' },
    });
    assert.equal(unassigned.reason, 'no_ao_identity');
  });
});