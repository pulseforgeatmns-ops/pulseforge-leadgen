'use strict';

const { TRIGGER_CATEGORIES } = require('../config/anchorTriggerEventTargeting');
const { resolveTriggerEventTargeting } = require('../packages/acquisition-mission/AnchorTriggerEventTargeting');

const CATEGORY_QUERY_HINTS = Object.freeze({
  [TRIGGER_CATEGORIES.active_purchasing_or_renewal]: ['janitorial RFP', 'custodial services solicitation', 'cleaning contract renewal'],
  [TRIGGER_CATEGORIES.opening_or_expansion]: ['new facility', 'business expansion', 'new dealership location'],
  [TRIGGER_CATEGORIES.regulatory_or_compliance]: ['sanitation inspection', 'compliance remediation', 'dust management requirement'],
  [TRIGGER_CATEGORIES.construction_turnover_or_occupancy]: ['commercial construction completion', 'tenant improvement', 'facility renovation'],
  [TRIGGER_CATEGORIES.hiring_shortage]: ['custodial job posting', 'janitorial staffing vacancy', 'facilities maintenance hiring'],
});

const VERTICAL_DISCOVERY_TARGETS = Object.freeze([
  'school', 'manufacturer', 'warehouse', 'dealership', 'property_manager', 'medical', 'dental', 'daycare',
]);

function buildResearchObjectives(targeting, allocationState = {}) {
  if (!targeting) return null;
  const deficits = allocationState.deficits
    || Object.fromEntries(Object.entries(targeting.triggerCategoryAllocation).map(([k, v]) => [k, v]));
  const objectives = [];
  for (const [category, target] of Object.entries(targeting.triggerCategoryAllocation)) {
    const remaining = allocationState.qualifiedByCategory
      ? Math.max(0, target - (allocationState.qualifiedByCategory[category] || 0))
      : target;
    if (remaining <= 0) continue;
    objectives.push({
      triggerCategory: category,
      targetCount: target,
      remainingCount: remaining,
      queryHints: CATEGORY_QUERY_HINTS[category] || [],
      verticals: VERTICAL_DISCOVERY_TARGETS,
      discoveryChannels: [
        ...(targeting.discoveryLanes.publicBusinessData ? ['public_business_data'] : []),
        ...(category === TRIGGER_CATEGORIES.active_purchasing_or_renewal && targeting.discoveryLanes.governmentProcurement
          ? ['government_procurement'] : []),
      ],
      evidenceRequired: true,
      quotaFillForbidden: true,
    });
  }
  if (targeting.discoveryLanes.governmentProcurement) {
    objectives.push({
      triggerCategory: TRIGGER_CATEGORIES.active_purchasing_or_renewal,
      lane: 'government_procurement',
      targetCount: targeting.triggerCategoryAllocation[TRIGGER_CATEGORIES.active_purchasing_or_renewal],
      discoveryChannels: ['government_procurement'],
      evidenceRequired: true,
    });
  }
  return {
    specId: targeting.specId,
    version: targeting.version,
    batchSize: targeting.batchSize,
    objectives,
    outstandingCategories: Object.entries(deficits)
      .filter(([, n]) => n > 0)
      .map(([category, remaining]) => ({ category, remaining })),
  };
}

function resolveMissionResearchObjectives(source, allocationState) {
  const targeting = resolveTriggerEventTargeting(source);
  if (!targeting) return null;
  return buildResearchObjectives(targeting, allocationState);
}

module.exports = {
  CATEGORY_QUERY_HINTS,
  VERTICAL_DISCOVERY_TARGETS,
  buildResearchObjectives,
  resolveMissionResearchObjectives,
};