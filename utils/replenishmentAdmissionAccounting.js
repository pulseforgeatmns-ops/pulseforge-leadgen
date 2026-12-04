'use strict';

const { recordReplenishmentRejection } = require('./replenishmentVertical');

const UNCLASSIFIABLE_DIAGNOSTIC = 'unclassifiable_vertical';

const RESEARCH_RETAINED_TICKET_REASONS = Object.freeze([
  'business_evidence_dependency',
  'unresolved_business_evidence',
  'business_evidence_not_authorized',
  'evidence_budget_deferred',
  'transient_business_evidence_failure',
  'operator_review_required',
]);

/**
 * Lack of vertical evidence is not a terminal rejection while governed autonomous
 * research paths remain (ticket state + bounded reconsideration disposition).
 */
function isResearchRetainedUnclassifiableVertical({
  ticketOutcome = null,
  classificationDisposition = null,
} = {}) {
  if (classificationDisposition === 'research_reconsider'
    || classificationDisposition === 'operator_review_required') {
    return true;
  }
  if (classificationDisposition === 'disqualified'
    || classificationDisposition === 'research_exhausted_not_plausible') {
    return false;
  }
  const state = ticketOutcome?.state;
  const reason = ticketOutcome?.reason;
  if (state === 'operator_review') return true;
  if (state === 'deferred' && RESEARCH_RETAINED_TICKET_REASONS.includes(reason)) return true;
  if (state === 'blocked') {
    if (ticketOutcome?.evidence?.autonomousExhausted === true && reason !== 'operator_review_required') {
      return false;
    }
    return RESEARCH_RETAINED_TICKET_REASONS.includes(reason);
  }
  if (state === 'handled') return false;
  return false;
}

function recordUnclassifiableVerticalAccounting(
  counters,
  {
    ticketOutcome = null,
    classificationDisposition = null,
    company = {},
    decisions = null,
  } = {},
) {
  const research = isResearchRetainedUnclassifiableVertical({ ticketOutcome, classificationDisposition });
  const decision = {
    name: company.name,
    domain: company.domain || company.website,
    location: company.location,
    reason: UNCLASSIFIABLE_DIAGNOSTIC,
    diagnosticReason: UNCLASSIFIABLE_DIAGNOSTIC,
    lifecycleDisposition: research ? 'research' : 'rejected',
    accountingBucket: research ? 'retainedForResearch' : 'terminallyRejected',
    ticketState: ticketOutcome?.state || null,
    ticketReason: ticketOutcome?.reason || null,
  };
  if (Array.isArray(decisions)) decisions.push(decision);
  if (!counters) return decision;
  if (research) {
    counters.retainedForResearch = Number(counters.retainedForResearch || 0) + 1;
  } else {
    counters.terminallyRejected = Number(counters.terminallyRejected || 0) + 1;
    recordReplenishmentRejection(counters, UNCLASSIFIABLE_DIAGNOSTIC);
  }
  return decision;
}

function scoutCycleHadProductiveGovernedWork(scout = null) {
  if (!scout?.admissionMeasured) return false;
  const admission = scout.admission || {};
  if (Number(admission.retainedForResearch || 0) > 0) return true;
  if (Number(admission.websiteInvestigations || 0) > 0) return true;
  const progression = scout.evidenceProgression;
  if (!progression || typeof progression !== 'object') return false;
  if (progression.advanced === true || progression.status === 'advanced') return true;
  if (Number(progression.investigated || 0) > 0) return true;
  if (Number(progression.selected || 0) > 0 && progression.status !== 'not_observed') return true;
  return false;
}

module.exports = {
  UNCLASSIFIABLE_DIAGNOSTIC,
  RESEARCH_RETAINED_TICKET_REASONS,
  isResearchRetainedUnclassifiableVertical,
  recordUnclassifiableVerticalAccounting,
  scoutCycleHadProductiveGovernedWork,
};