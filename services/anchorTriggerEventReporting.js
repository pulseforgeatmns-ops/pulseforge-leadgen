'use strict';

function buildTriggerEventExecutionRouting({
  requestedWorkflow = null,
  delegation = {},
  discovery = null,
  queryProgression = null,
  triggerEvent = null,
  triggerEventResearch = null,
  plan = null,
  legacyAdmission = null,
} = {}) {
  const need = delegation.need || {};
  const resolvedWorkflow = need.kind || discovery?.kind || null;
  const delegated = delegation.delegated === true;
  const discoveryBlocked = discovery && ['blocked', 'backoff'].includes(discovery.kind);
  const providerCallsAttempted = Number(queryProgression?.fetchedQueries || 0)
    + Number(queryProgression?.observedQueries || 0);
  const serpScheduled = Number(discovery?.serpScheduling?.serpScheduled
    || plan?.serpScheduling?.serpScheduled
    || 0);
  let selectedExecutionPath = 'not_reached';
  if (discoveryBlocked) selectedExecutionPath = 'discovery_blocked';
  else if (!delegated && resolvedWorkflow === 'unrelated') selectedExecutionPath = 'scout_delegation_refused';
  else if (delegated && discovery?.kind === 'investigated') selectedExecutionPath = 'trigger_event_scout_investigation';
  else if (delegated) selectedExecutionPath = 'scout_delegated';
  else if (discoveryAttempted(delegation)) selectedExecutionPath = 'discovery_attempted_without_delegation';

  const triggerCandidatesProduced = Number(triggerEvent?.admitted || 0) + Number(triggerEvent?.rejected || 0);
  const objectiveFulfilled = Boolean(triggerEvent?.allocation?.complete)
    || (Number(triggerEvent?.admitted || 0) > 0);
  const legacyEvidenceUnits = Number(
    legacyAdmission?.websiteInvestigations
    ?? legacyAdmission?.discovered
    ?? 0
  );
  let objectiveExecutionStatus = 'not_executed';
  if (discoveryBlocked) objectiveExecutionStatus = 'blocked';
  else if (resolvedWorkflow === 'unrelated') objectiveExecutionStatus = 'refused_unrelated';
  else if (objectiveFulfilled) objectiveExecutionStatus = 'partially_fulfilled';
  else if (delegated && discovery?.kind === 'investigated') objectiveExecutionStatus = 'executed_no_qualification';
  else if (delegated) objectiveExecutionStatus = 'delegated';
  const objectiveExecutionFailed = objectiveExecutionStatus === 'refused_unrelated'
    || objectiveExecutionStatus === 'blocked';
  const legacyEvidenceMasksObjectiveFailure = objectiveExecutionFailed && legacyEvidenceUnits > 0;

  return {
    requestedWorkflow,
    resolvedWorkflow,
    selectedExecutionPath,
    outstandingObjective: triggerEventResearch?.outstandingCount
      ?? triggerEventResearch?.objectives?.reduce((sum, row) => sum + Number(row.remainingCount || 0), 0)
      ?? null,
    scheduledTriggerWorkloads: serpScheduled,
    providerCallsAttempted,
    providerCallsBlocked: discoveryBlocked
      ? [{ reason: discovery.reason || discovery.kind, kind: discovery.kind }]
      : [],
    sourceInvestigations: Number(discovery?.investigation?.entitiesInvestigated
      || delegation.result?.payload?.investigation?.entitiesInvestigated
      || 0),
    triggerCandidatesProduced,
    durableObjectiveFulfillment: {
      admitted: Number(triggerEvent?.admitted || 0),
      rejected: Number(triggerEvent?.rejected || 0),
      duplicates: Number(triggerEvent?.duplicates || 0),
      qualifiedTotal: Number(triggerEvent?.allocation?.qualifiedTotal || 0),
      complete: triggerEvent?.allocation?.complete === true,
    },
    objectiveExecutionStatus,
    objectiveExecutionFailed,
    legacyEvidenceProgressWithoutObjective: legacyEvidenceMasksObjectiveFailure,
    cycleCompleted: true,
    objectiveExecuted: objectiveExecutionStatus === 'partially_fulfilled'
      || objectiveExecutionStatus === 'executed_no_qualification',
  };
}

function discoveryAttempted(delegation) {
  return delegation.discoveryAttempted === true;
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
    pendingAllocation: Number(cycle.allocation?.inventoryPending ?? cycle.pendingAllocation ?? 0),
    deliveredQualifiedOrganizations: Number(cycle.allocation?.qualifiedTotal ?? cycle.allocation?.deliveredTotal ?? 0),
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
  buildTriggerEventCycleReporting,
  buildTriggerEventExecutionRouting,
};