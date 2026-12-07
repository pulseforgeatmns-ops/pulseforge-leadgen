'use strict';

const TRIGGER_RESEARCH_SOURCES = Object.freeze(['trigger_event_public_web', 'government_procurement']);
const TRIGGER_RESEARCH_OPERATIONS = Object.freeze(['trigger_event_serp_query', 'procurement_serp_query']);

/**
 * ANCHOR-ACQ-TARGET-002 objective execution outcome, distinct from legacy
 * evidence progress. Exactly one of:
 *  - not_reached                    discovery was not attempted this cycle
 *  - delegation_refused             Max/Scout refused the mandatory delegation
 *  - research_blocked               discovery blocked (budget, pause, backoff, failure)
 *  - research_not_executed          delegated, but no trigger research provider call ran
 *  - executed_no_qualifying_evidence research ran; nothing qualified this cycle
 *  - partially_fulfilled            qualified organizations admitted; deficits remain
 *  - completed                      every category allocation target is met
 * Failures (refused / blocked / not executed) are never masked by legacy
 * Places/ticket/website-evidence progress made in the same cycle.
 */
const OBJECTIVE_EXECUTION_STATUSES = Object.freeze([
  'not_reached',
  'delegation_refused',
  'research_blocked',
  'research_not_executed',
  'executed_no_qualifying_evidence',
  'partially_fulfilled',
  'completed',
]);
const FAILED_OBJECTIVE_STATUSES = Object.freeze(['delegation_refused', 'research_blocked', 'research_not_executed']);

function triggerProviderCalls({ providerUsage = null, discovery = null } = {}) {
  if (providerUsage && providerUsage.byOp) {
    return TRIGGER_RESEARCH_OPERATIONS.reduce((sum, op) => sum + Number(providerUsage.byOp[op] || 0), 0);
  }
  // Without a budget ledger, fall back to Scout's own provider receipts for trigger sources.
  const receipts = discovery?.result?.payload?.providerReceipts || [];
  return receipts.filter((r) => TRIGGER_RESEARCH_SOURCES.includes(r?.providerId) && r.status !== 'skipped').length;
}

function buildTriggerEventExecutionRouting({
  requestedWorkflow = null,
  delegation = {},
  discovery = null,
  triggerEvent = null,
  triggerEventResearch = null,
  triggerCandidates = [],
  providerUsage = null,
  legacyAdmission = null,
  discoveryAttempted = false,
} = {}) {
  const source = delegation || {};
  const need = source.need || {};
  const delegated = source.delegated === true;
  const resolvedWorkflow = need.kind || discovery?.kind || null;
  const discoveryBlocked = Boolean(discovery && ['blocked', 'backoff'].includes(discovery.kind));
  const refused = !delegated && !discoveryBlocked && Boolean(discovery) && need.needed === false;
  const plan = discovery?.result?.payload?.discoveryPlan || null;
  const scheduledTriggerWorkloads = Number(plan?.serpScheduling?.serpScheduled
    ?? (plan?.workloads || []).filter((w) => TRIGGER_RESEARCH_SOURCES.includes(w.source)).length
    ?? 0);
  const providerCallsAttempted = triggerProviderCalls({ providerUsage, discovery });
  const admitted = Number(triggerEvent?.admitted || 0);
  const allocationComplete = triggerEvent?.allocation?.complete === true || triggerEvent?.complete === true;
  const fulfillment = triggerEvent?.fulfillment || null;
  // Completed means every counted organization is delivered. A batch that is
  // complete only once pending inventory is promoted stays partially fulfilled.
  const deliveredComplete = allocationComplete && (fulfillment ? fulfillment.deliveredComplete === true : true);
  const awaitingPromotion = allocationComplete && !deliveredComplete;

  let selectedExecutionPath = 'not_reached';
  if (discoveryBlocked) selectedExecutionPath = 'discovery_blocked';
  else if (refused) selectedExecutionPath = 'scout_delegation_refused';
  else if (delegated) selectedExecutionPath = 'trigger_event_scout_investigation';
  else if (discoveryAttempted || discovery) selectedExecutionPath = 'discovery_attempted_without_delegation';

  const allocationFailure = triggerEvent && (triggerEvent.blocked || triggerEvent.error)
    ? String(triggerEvent.blocked || triggerEvent.error) : null;
  // Scout catches provider/budget failures and returns a delegated result whose
  // status is 'blocked'; the loop still reports kind 'investigated'.
  const specialistError = (discovery?.result?.errors || [])[0] || null;
  const specialistBlocked = delegated && discovery?.result?.status === 'blocked';
  // Trigger workloads existed but the cycle budget deferred every one of them.
  const workloadsDeferredByBudget = delegated && providerCallsAttempted === 0
    && Number(plan?.serpScheduling?.serpScheduled || 0) === 0
    && Number(plan?.serpScheduling?.serpDeferred || 0) > 0;

  let objectiveExecutionStatus = 'not_reached';
  if (discoveryBlocked || specialistBlocked || allocationFailure || workloadsDeferredByBudget) {
    objectiveExecutionStatus = 'research_blocked';
  }
  else if (refused) objectiveExecutionStatus = 'delegation_refused';
  else if (deliveredComplete) objectiveExecutionStatus = 'completed';
  else if (admitted > 0 || awaitingPromotion) objectiveExecutionStatus = 'partially_fulfilled';
  else if (delegated && providerCallsAttempted > 0) objectiveExecutionStatus = 'executed_no_qualifying_evidence';
  else if (delegated || discoveryAttempted || discovery) objectiveExecutionStatus = 'research_not_executed';

  const objectiveExecutionFailed = FAILED_OBJECTIVE_STATUSES.includes(objectiveExecutionStatus);
  const legacyEvidenceUnits = Number(legacyAdmission?.discovered || 0)
    + Number(legacyAdmission?.websiteInvestigations || 0)
    + Number(legacyAdmission?.admittedToEnrichment || 0);

  return {
    requestedWorkflow,
    resolvedWorkflow,
    selectedExecutionPath,
    outstandingObjective: triggerEventResearch?.outstandingCount
      ?? triggerEventResearch?.objectives?.reduce((sum, row) => sum + Number(row.remainingCount || 0), 0)
      ?? null,
    scheduledTriggerWorkloads,
    providerCallsAttempted,
    providerCallsBlocked: discoveryBlocked
      ? [{ reason: discovery.reason || discovery.kind, kind: discovery.kind }]
      : specialistBlocked
        ? [{ reason: specialistError?.message || specialistError?.code || 'scout_result_blocked',
          kind: 'specialist_blocked', ...(specialistError?.code ? { errorCode: specialistError.code } : {}) }]
      : workloadsDeferredByBudget
        ? [{ reason: 'trigger_workloads_deferred_by_cycle_budget', kind: 'budget',
          deferred: Number(plan.serpScheduling.serpDeferred), budget: Number(plan.serpScheduling.serpBudget ?? 0) }]
        : [],
    allocationFailure,
    // Candidates whose source page was retrieved and supported the trigger category.
    sourceInvestigations: (triggerCandidates || []).filter((c) => c?.triggerEvidence?.sourceInvestigation).length,
    triggerCandidatesProduced: (triggerCandidates || []).length,
    durableObjectiveFulfillment: {
      admitted,
      rejected: Number(triggerEvent?.rejected || 0),
      duplicates: Number(triggerEvent?.duplicates || 0),
      // Projected batch (includes promotable pending inventory); see below.
      qualifiedTotal: Number(triggerEvent?.allocation?.qualifiedTotal || 0),
      deliveredQualified: fulfillment ? Number(fulfillment.deliveredQualified || 0) : null,
      pendingAllocation: fulfillment ? Number(fulfillment.pendingAllocation || 0) : null,
      promotablePending: fulfillment ? Number(fulfillment.promotablePending || 0) : null,
      complete: deliveredComplete,
      projectedComplete: allocationComplete,
      awaitingPromotion,
    },
    objectiveExecutionStatus,
    objectiveExecutionFailed,
    legacyEvidenceUnits,
    legacyEvidenceProgressWithoutObjective: objectiveExecutionFailed && legacyEvidenceUnits > 0,
    objectiveExecuted: ['executed_no_qualifying_evidence', 'partially_fulfilled', 'completed']
      .includes(objectiveExecutionStatus),
  };
}

function buildTriggerEventCycleReporting({
  scout = {},
  triggerEvent = {},
  discovery = null,
  executionRouting = null,
} = {}) {
  const admission = scout.admission || {};
  const cycle = triggerEvent || {};
  return {
    organizationsDiscovered: Number(admission.discovered ?? scout.organizationsDiscovered ?? 0),
    triggerEventsDiscovered: Number(scout.triggerEventsDiscovered ?? admission.triggerEventsDiscovered ?? 0),
    evidenceInvestigated: Number(admission.websiteInvestigations ?? scout.scoutWebsiteInvestigations ?? 0),
    triggerCandidatesQualified: Number(cycle.admitted ?? 0),
    triggerCandidatesRejected: Number(cycle.rejected ?? 0),
    // Recorded inventory_pending rows: never counted as delivered.
    pendingAllocation: Number(cycle.fulfillment?.pendingAllocation ?? cycle.pendingAllocation ?? 0),
    deliveredQualifiedOrganizations: Number(cycle.fulfillment?.deliveredQualified
      ?? (cycle.allocation?.qualifiedTotal != null && cycle.fulfillment == null ? cycle.allocation.qualifiedTotal : 0)),
    promotablePending: Number(cycle.fulfillment?.promotablePending ?? 0),
    projectedQualifiedTotal: Number(cycle.allocation?.qualifiedTotal ?? 0),
    deliveredComplete: cycle.fulfillment ? cycle.fulfillment.deliveredComplete === true : null,
    remainingCategoryDeficits: cycle.allocation?.deficits || cycle.triggerEventResearch?.outstandingCategories || null,
    duplicates: Number(cycle.duplicates ?? 0),
    enrichmentQueueAdmissions: Number(admission.admittedToEnrichment ?? 0),
    note: 'enrichmentQueueAdmissions are legacy outbound inventory — not trigger-qualified organizations.',
    discoveryKind: discovery?.kind || scout.discovery?.kind || null,
    executionRouting,
    objectiveExecutionStatus: executionRouting?.objectiveExecutionStatus || null,
  };
}

module.exports = {
  OBJECTIVE_EXECUTION_STATUSES,
  FAILED_OBJECTIVE_STATUSES,
  buildTriggerEventCycleReporting,
  buildTriggerEventExecutionRouting,
};