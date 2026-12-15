'use strict';

/**
 * MAX-P0-006 -- the contract of the Tenant 10 research objective. Success is TWO catalog predicates (the target re-read from the research
 * ledger, then the recorded research note). Plan steps stay `deterministic_fixture` (genuinely local); the contract ALSO lists `google_places` with usd/calls caps, which is the
 * explicit authority the runner checks (objectiveGovernance.evaluateResearchProvider) before every real research cycle, run only through the governed grant. Corrections are not part of this contract.
 */
const C = require('../../packages/max/objectiveOrchestration/ObjectiveContract');

const DAY = 86_400_000;
// Objective-level Google Places authority: cumulative across all cycles; the provider-wide $2/day and $20/month still apply on top.
const RESEARCH_CAP_USD = 10;
const RESEARCH_CAP_CALLS = 400;
const PREDICATES = Object.freeze(['research_candidates_verified_10', 'research_discovery_milestone_recorded_10']);

// Only this authority is fully accounted for by the Google ledger. Keep it independent
// of the broader provider and specialist registries used for objective admission.
function matchesResearchAccountingShape(contract) {
  const exactly = (actual, expected) => actual.length === expected.length && expected.every(value => actual.includes(value));
  return exactly(contract.successPredicates, PREDICATES) &&
    exactly(contract.allowedSpecialists, ['scout']) &&
    exactly(contract.allowedProviders, ['deterministic_fixture', 'google_places']) &&
    contract.allowedActionClasses.length === 0 && Object.keys(contract.providerPolicy).length === 0;
}

function buildResearchObjectiveContract({ now = Date.now(), days = 7 } = {}) {
  const deadlineAt = new Date(now + Math.min(7, Math.max(1, days)) * DAY).toISOString();
  return C.validateObjectiveContract({
    successPredicates: [...PREDICATES], allowedSpecialists: ['scout'], allowedProviders: ['deterministic_fixture', 'google_places'],
    evidenceFreshnessMs: 3_600_000, deadlineAt,
    plan: { maxSteps: 5, maxChildren: 6, maxReplans: 0, maxRetries: 2 }, budget: { caps: { usd: RESEARCH_CAP_USD, calls: RESEARCH_CAP_CALLS } }, wakeConditions: ['objective_accepted'],
    verification: { initialPollMs: 3_600_000, maxPollMs: 21_600_000, maxAttempts: 48, backoffMultiplier: 2, deadlineAt },
    escalationPolicy: 'operator',
  });
}
module.exports = { buildResearchObjectiveContract, matchesResearchAccountingShape, PREDICATES };
