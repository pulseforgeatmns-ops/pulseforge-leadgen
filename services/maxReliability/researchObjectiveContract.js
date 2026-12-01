'use strict';

/**
 * MAX-P0-006 -- the contract of the Tenant 10 research objective. Success is TWO catalog predicates (the target re-read from the research
 * ledger, then the recorded research note). Providers stay `deterministic_fixture` (the only plan provider P0-005 approves): the plan makes no
 * provider call itself -- real discovery runs only through the governed research-only grant. Corrections are not part of this contract.
 */
const C = require('../../packages/max/objectiveOrchestration/ObjectiveContract');

const DAY = 86_400_000;
const PREDICATES = Object.freeze(['research_qualified_prospects_10', 'research_recommendation_recorded_10']);

function buildResearchObjectiveContract({ now = Date.now(), days = 7 } = {}) {
  const deadlineAt = new Date(now + Math.min(7, Math.max(1, days)) * DAY).toISOString();
  return C.validateObjectiveContract({
    successPredicates: [...PREDICATES], allowedSpecialists: ['scout'], allowedProviders: ['deterministic_fixture'],
    evidenceFreshnessMs: 3_600_000, deadlineAt,
    plan: { maxSteps: 5, maxChildren: 6, maxReplans: 0, maxRetries: 2 }, budget: { caps: { usd: 1, calls: 10 } }, wakeConditions: ['objective_accepted'],
    verification: { initialPollMs: 3_600_000, maxPollMs: 21_600_000, maxAttempts: 32, backoffMultiplier: 2, deadlineAt },
    escalationPolicy: 'operator',
  });
}
module.exports = { buildResearchObjectiveContract, PREDICATES };
