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

function resolveVerdictSource(sourceId) { // eslint-disable-line no-unused-vars
  return null;
}
async function classifyFailure(ctx) { // eslint-disable-line no-unused-vars
  return { trusted: false, failureClass: null, correctable: false, sourceId: null };
}
async function authorizeCorrection(ctx) { // eslint-disable-line no-unused-vars
  return { allowed: false, reason: 'correction_budget_gate_absent' };
}

module.exports = { REGISTRY, resolveVerdictSource, classifyFailure, authorizeCorrection };
