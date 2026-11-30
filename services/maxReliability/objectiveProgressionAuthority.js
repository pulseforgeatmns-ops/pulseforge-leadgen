'use strict';

/**
 * MAX-P0-005 Package C -- trusted authority ports. DEFAULT-DENY.
 *
 * Package C applies verdicts, failure classifications and correction budgets
 * but never produces them. The three ports below are the only places such
 * authority can come from, and in production all three deny:
 *   - resolveVerdictSource(sourceId)  Package D registers verifiers here
 *   - classifyFailure(ctx)            Package E/F register a trusted classifier
 *   - authorizeCorrection(ctx)        Package F's budget gate
 * Callers (the store) always invoke them as `authority.fn(...)` at call time
 * so a test can patch and restore a port, exactly like
 * objectiveAdmissionAuthorization. Nothing a caller passes (a verifier name,
 * an evidence class, a resultRef field, an event row) is read as authority.
 */
const REGISTRY = Object.freeze({}); // production: no verdict source is registered

function resolveVerdictSource(sourceId) {
  // Package D-B: delegates to the closed verifier registry, which is itself default-deny (MAX_OBJECTIVE_VERIFIERS off by default).
  return require('./outcomeVerifiers/registry').resolveVerdictSource(sourceId);
}
async function classifyFailure(ctx) { // eslint-disable-line no-unused-vars
  return { trusted: false, failureClass: null, correctable: false, sourceId: null };
}
async function authorizeCorrection(ctx) { // eslint-disable-line no-unused-vars
  return { allowed: false, reason: 'correction_budget_gate_absent' };
}

/**
 * Package D: the trusted predicate catalog port. Returns { kind, requiredLevel } for a success predicate, or null. DEFAULT-DENY:
 * with no entry the predicate is `unverifiable` and nothing can verify it. Registering a verdict SOURCE never creates an entry here;
 * a source is authorized per kind and per predicate (source.authority) and the requirement itself is the store's, not the source's.
 */
function resolvePredicateRequirement(predicateId) {
  return require('./outcomeVerifiers/registry').resolvePredicateRequirement(predicateId);
}

module.exports = { REGISTRY, resolveVerdictSource, classifyFailure, authorizeCorrection, resolvePredicateRequirement };
