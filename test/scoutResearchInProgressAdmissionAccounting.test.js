'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const {
  isResearchRetainedUnclassifiableVertical,
  recordUnclassifiableVerticalAccounting,
  scoutCycleHadProductiveGovernedWork,
} = require('../utils/replenishmentAdmissionAccounting');
const { createReplenishmentAdmissionCounters } = require('../utils/replenishmentVertical');
const {
  classifyInsufficientEvidenceOutcome,
  MAX_AUTONOMOUS_EVIDENCE_RECONSIDERS,
} = require('../services/scoutCandidateEvidenceLifecycle');
const { evaluateReplenishmentAdmission } = require('../utils/replenishmentVertical');
const { _test: { replenishmentOutcome, scoutCycleHadProductiveGovernedWork: productiveFromLoop } } = require('../services/maxOutboundControlLoop');

const admissionContext = {
  tenantId: '10',
  missionSegments: ['property_manager', 'school', 'restaurant'],
  missionCities: ['Manchester', 'Bedford', 'Goffstown', 'Hooksett', 'Londonderry', 'Auburn'],
  allowedCities: ['Manchester', 'Bedford', 'Goffstown', 'Hooksett', 'Londonderry', 'Auburn'],
};

test('research retention: unclassifiable vertical with remaining autonomous evidence path', () => {
  const classification = classifyInsufficientEvidenceOutcome({
    admission: { admitted: false, reason: 'unclassifiable_vertical' },
    evidenceOutcome: { outcome: 'no_evidence' },
    reconsiderCount: 0,
    company: { name: 'Maybe Co', domain: 'maybe.example', location: 'Manchester, NH', website: 'https://maybe.example' },
    admissionContext,
  });
  const counters = createReplenishmentAdmissionCounters();
  counters.evaluated = 1;
  recordUnclassifiableVerticalAccounting(counters, {
    ticketOutcome: classification.finish,
    classificationDisposition: classification.disposition,
    company: { name: 'Maybe Co', domain: 'maybe.example', location: 'Manchester, NH' },
  });
  assert.equal(counters.retainedForResearch, 1);
  assert.equal(counters.terminallyRejected, 0);
  assert.equal(counters.rejected.unclassifiable_vertical, 0);
  assert.equal(isResearchRetainedUnclassifiableVertical({
    ticketOutcome: classification.finish,
    classificationDisposition: classification.disposition,
  }), true);
});

test('no premature admission: research-retained counters do not admit to enrichment', () => {
  const counters = createReplenishmentAdmissionCounters();
  recordUnclassifiableVerticalAccounting(counters, {
    ticketOutcome: { state: 'deferred', reason: 'evidence_budget_deferred' },
    company: { name: 'Deferred Co', domain: 'deferred.example' },
  });
  assert.equal(counters.admittedToEnrichment, 0);
  assert.equal(counters.retainedForResearch, 1);
});

test('affirmative exclusion remains terminal with prior rejection accounting', () => {
  const counters = createReplenishmentAdmissionCounters();
  const { recordReplenishmentRejection } = require('../utils/replenishmentVertical');
  recordReplenishmentRejection(counters, 'contradictory_business_type');
  counters.terminallyRejected += 1;
  const admission = evaluateReplenishmentAdmission({
    name: 'Food Manufacturing Plant',
    domain: 'mfg.example',
    location: 'Manchester, NH',
    description: 'Food manufacturing plant',
  }, { ...admissionContext, missionSegment: 'managed_facilities' });
  assert.equal(admission.reason, 'contradictory_business_type');
  assert.equal(counters.rejected.contradictory_business_type, 1);
  assert.equal(counters.retainedForResearch, 0);
});

test('bounded reconsideration stays on existing lifecycle disposition', () => {
  const result = classifyInsufficientEvidenceOutcome({
    admission: { admitted: false, reason: 'unclassifiable_vertical' },
    evidenceOutcome: { outcome: 'classification_inconclusive' },
    priorEvidence: { autonomousReconsiderCount: 1 },
    reconsiderCount: 1,
    company: { name: 'Retry Co', domain: 'retry.example', location: 'Manchester, NH' },
    admissionContext,
  });
  assert.equal(result.disposition, 'research_reconsider');
  assert.equal(result.finish.evidence.autonomousReconsiderCount, 2);
});

test('operator review after autonomous exhaustion without auto-admission', () => {
  const result = classifyInsufficientEvidenceOutcome({
    admission: { admitted: false, reason: 'unclassifiable_vertical' },
    evidenceOutcome: { outcome: 'no_evidence' },
    priorEvidence: { autonomousReconsiderCount: MAX_AUTONOMOUS_EVIDENCE_RECONSIDERS - 1 },
    reconsiderCount: MAX_AUTONOMOUS_EVIDENCE_RECONSIDERS - 1,
    company: {
      name: 'Plausible Co',
      domain: 'plausible.example',
      location: 'Manchester, NH',
      website: 'https://plausible.example',
    },
    admissionContext,
  });
  assert.equal(result.disposition, 'operator_review_required');
  const counters = createReplenishmentAdmissionCounters();
  recordUnclassifiableVerticalAccounting(counters, {
    ticketOutcome: { state: 'operator_review', reason: 'operator_review_required' },
    classificationDisposition: result.disposition,
    company: { name: 'Plausible Co', domain: 'plausible.example' },
  });
  assert.equal(counters.retainedForResearch, 1);
  assert.equal(counters.admittedToEnrichment, 0);
  assert.equal(counters.rejected.unclassifiable_vertical, 0);
});

test('yield accounting: governed evidence progression is not terminal zero_yield', () => {
  const scout = {
    admissionMeasured: true,
    discoveryAttempted: true,
    admission: { evaluated: 100, admittedToEnrichment: 0, retainedForResearch: 100, websiteInvestigations: 20 },
    evidenceProgression: { status: 'advanced', selected: 20, investigated: 20, advanced: true, sequence: 17 },
  };
  assert.equal(scoutCycleHadProductiveGovernedWork(scout), true);
  assert.equal(productiveFromLoop(scout), true);
  const outcome = replenishmentOutcome({
    plan: { shouldReplenish: true },
    execute: true,
    scout,
    newCleanInventoryAdded: 0,
  });
  assert.equal(outcome.status, 'evidence_progress');
  assert.equal(outcome.reason, 'governed_evidence_progression');
});

test('genuine zero yield when no discovery, retention, or evidence work', () => {
  const scout = {
    admissionMeasured: true,
    discoveryAttempted: true,
    admission: { evaluated: 0, retainedForResearch: 0, websiteInvestigations: 0 },
    evidenceProgression: { status: 'not_observed' },
  };
  assert.equal(scoutCycleHadProductiveGovernedWork(scout), false);
  assert.equal(replenishmentOutcome({
    plan: { shouldReplenish: true },
    execute: true,
    scout,
    newCleanInventoryAdded: 0,
  }).status, 'zero_yield');
});

test('search-derived industry alone stays unclassifiable and is not qualified', () => {
  const candidate = {
    name: 'Mystery Office',
    domain: 'mystery.example',
    location: 'Manchester, NH',
    industry: 'Property Management Manchester NH',
    discoveryQuery: 'Property Management Manchester NH',
  };
  assert.equal(evaluateReplenishmentAdmission(candidate, admissionContext).reason, 'unclassifiable_vertical');
  const counters = createReplenishmentAdmissionCounters();
  recordUnclassifiableVerticalAccounting(counters, {
    ticketOutcome: { state: 'deferred', reason: 'evidence_budget_deferred' },
    company: candidate,
  });
  assert.equal(counters.retainedForResearch, 1);
  assert.equal(counters.rejected.unclassifiable_vertical, 0);
});

test('terminal unclassifiable when autonomous research exhausted and not plausible', () => {
  const exhausted = classifyInsufficientEvidenceOutcome({
    admission: { admitted: false, reason: 'unclassifiable_vertical' },
    evidenceOutcome: { outcome: 'no_evidence' },
    priorEvidence: { autonomousReconsiderCount: MAX_AUTONOMOUS_EVIDENCE_RECONSIDERS },
    reconsiderCount: MAX_AUTONOMOUS_EVIDENCE_RECONSIDERS,
    company: { name: 'X', domain: 'x.invalid', location: 'Boston, MA' },
    admissionContext,
  });
  assert.equal(exhausted.disposition, 'research_exhausted_not_plausible');
  const counters = createReplenishmentAdmissionCounters();
  recordUnclassifiableVerticalAccounting(counters, {
    ticketOutcome: exhausted.finish,
    classificationDisposition: exhausted.disposition,
    company: { name: 'X', domain: 'x.invalid' },
  });
  assert.equal(counters.terminallyRejected, 1);
  assert.equal(counters.rejected.unclassifiable_vertical, 1);
  assert.equal(counters.retainedForResearch, 0);
});