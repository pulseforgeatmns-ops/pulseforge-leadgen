'use strict';

function buildTriggerEventCycleReporting({
  scout = {},
  triggerEvent = {},
  discovery = null,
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
  };
}

module.exports = { buildTriggerEventCycleReporting };