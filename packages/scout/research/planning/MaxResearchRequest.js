'use strict';

/**
 * Canonical Max -> Scout seam for the research loop. Max reaches Scout only through the
 * canonical execution router; this module is the pure translation at that boundary:
 * a router-dispatched request in, a refusal or a validated research-cycle request out,
 * and a bounded report back for Max. It dispatches nothing, owns no budget or provider,
 * and cannot be a second route to Scout: a request must carry the router's own
 * dispatch marker (`dispatchedBy: 'routeExecutionRequest'`), a durable task id when the
 * durable-ownership flag is on, and an operator-authorized cycle (budget and cycle id).
 *
 * Disabled by default: `SCOUT_RESEARCH_LOOP` must be exactly 'true', and model execution
 * additionally needs `SCOUT_RESEARCH_MODEL_EXECUTION === 'true'`. Neither is set anywhere;
 * production model execution remains unauthorized.
 */

const { OPERATIONS } = require('./OperationContracts');

const refusal = (code) => ({ ok: false, refusal: code });

function buildResearchCycleRequest(cer, { env } = {}) {
  if (!env || typeof env !== 'object') return refusal('environment_required'); // the caller passes the flag source explicitly; nothing is read implicitly
  if (env.SCOUT_RESEARCH_LOOP !== 'true') return refusal('research_loop_disabled');
  if (!cer || typeof cer !== 'object') return refusal('request_required');
  if (cer.dispatchedBy !== 'routeExecutionRequest') return refusal('not_router_dispatched');
  if (!cer.id || !cer.tenantId || !cer.missionId) return refusal('request_identity_required');
  if (env.MAX_DURABLE_TASKS === 'true' && !cer.durableTaskId) return refusal('durable_task_owner_required');
  const a = cer.authorization && cer.authorization.researchCycle;
  if (!a || !a.cycleId || (!Number.isFinite(a.budgetUsd) || a.budgetUsd <= 0)) return refusal('research_cycle_authorization_required');
  if (typeof cer.objectiveText !== 'string' || !cer.objectiveText.trim()) return refusal('objective_required');
  const requested = Array.isArray(a.operations) ? a.operations : [];
  const unknown = requested.filter((op) => !Object.hasOwn(OPERATIONS, op));
  if (unknown.length) return refusal('operation_unknown');
  const modelAllowed = env.SCOUT_RESEARCH_MODEL_EXECUTION === 'true';
  return {
    ok: true,
    request: { requestId: cer.id, tenantId: cer.tenantId, missionId: cer.missionId, cycleId: a.cycleId, objectiveText: cer.objectiveText.trim(), observations: [] },
    budget: { missionId: cer.missionId, ceilingUsd: a.budgetUsd, authorizedOperations: new Set(modelAllowed ? requested : []) },
    modelExecution: modelAllowed,
  };
}

/** What Max may say about a cycle. Bounded, no raw model text, never "admitted". */
function toMaxReport(report) {
  const done = report.state === 'completed';
  return {
    missionId: report.missionId, cycleId: report.cycleId,
    replenishment: { status: report.replenishmentStatus, state: report.state, stoppedBy: report.stoppedBy },
    summary: {
      intents: report.plan ? report.plan.intents.length : 0,
      hits: report.hits.length,
      verified: report.hits.filter((h) => h.outcome === 'verified').length,
      researchQualified: Number(report.admission?.researchQualified || 0),
      qualificationRejected: Number(report.admission?.rejected || 0),
      duplicates: Number(report.admission?.duplicates || 0),
      investigationsFollowed: report.investigations.filter((i) => i.outcome === 'followed').length,
      ambiguities: report.comprehension ? report.comprehension.ambiguities.map((x) => ({ kind: x.kind, question: x.question })) : [],
    },
    spendUsd: report.budget ? report.budget.committedUsd : 0,
    researchDispositions: report.admission?.qualification?.dispositions || [],
    unresolved: report.unresolved || [],
    nextAction: report.state === 'recovery_required'
      ? 'Reconcile the listed reservations and evidence before requesting a new authorized cycle.'
      : report.unresolved?.[0]?.nextAction
        || (report.unresolved?.length ? 'Review the listed refusal, then have the operator resolve the constraint before requesting another cycle.' : null),
    needsOperator: !done || (report.comprehension && report.comprehension.ambiguities.length > 0),
    admissionEligible: false,
  };
}

module.exports = { buildResearchCycleRequest, toMaxReport };
