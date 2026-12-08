'use strict';

const { TRIGGER_CATEGORIES } = require('../config/anchorTriggerEventTargeting');
const { resolveTriggerEventTargeting } = require('../packages/acquisition-mission/AnchorTriggerEventTargeting');

// Purchasing is researched only through the authoritative procurement lane.
const PURCHASING_QUERY_HINTS = Object.freeze(['janitorial RFP', 'custodial services solicitation', 'cleaning contract renewal']);

// Mission vertical -> the facility wording the unchanged qualification grammar
// can admit (services/anchorTriggerEventObservation.js). A vertical with no
// admissible facility wording (daycare, restaurant_foh, ...) is not searched
// through event queries: it could only return results the gate must reject.
const VERTICAL_FACILITY_TERMS = Object.freeze({
  school: ['school'],
  campus: ['school'],
  manufacturer: ['"manufacturing plant"'],
  warehouse: ['warehouse', '"distribution center"'],
  managed_facilities: ['"commercial office"'],
  property_manager: ['"commercial office"'],
  commercial_office: ['"commercial office"'],
  dealership: ['dealership'],
  medical: ['"medical center"'],
  dental: ['"medical center"'],
});

// Operators that keep results on the buyer's side of the event: vendors
// advertising the service, contractors, job boards and directories are not
// buyers reporting an event.
// Kept short: search engines ignore terms past roughly thirty.
const VENDOR_EXCLUSIONS = '-janitorial -"cleaning services" -"free estimate"';
const CONTRACTOR_EXCLUSIONS = '-contractor -"general contractor"';
const JOB_DIRECTORY_EXCLUSIONS = '-site:indeed.com -site:ziprecruiter.com -site:glassdoor.com -site:linkedin.com';

const MAX_HINTS_PER_CATEGORY = 3;

function facilityTermGroups(verticalPriorities = {}) {
  const ordered = [...(verticalPriorities.tier1 || []), ...(verticalPriorities.tier2 || [])];
  const seen = new Set();
  const terms = [];
  for (const vertical of ordered) {
    for (const term of VERTICAL_FACILITY_TERMS[vertical] || []) {
      if (!seen.has(term)) { seen.add(term); terms.push(term); }
    }
  }
  // Tier order is preserved; terms are spread so each query stays specific.
  const groups = [];
  const size = Math.max(1, Math.ceil(terms.length / MAX_HINTS_PER_CATEGORY));
  for (let i = 0; i < terms.length; i += size) groups.push(terms.slice(i, i + size));
  return groups;
}

/**
 * Buyer-oriented, event-specific query hints for one trigger category. Each hint
 * names the event as the buyer or the public record reports it ("opened a new
 * warehouse", "cited for sanitation violations", "certificate of occupancy")
 * for the mission's own vertical tiers, and excludes the vendor, contractor and
 * job-directory results the generic topic keywords used to return. Hints are
 * stable strings: they are also the durable coverage key.
 */
function buildCategoryQueryHints(category, verticalPriorities = {}) {
  const groups = facilityTermGroups(verticalPriorities);
  const any = (group) => group.join(' OR ');
  switch (category) {
    case TRIGGER_CATEGORIES.opening_or_expansion:
      return groups.map((g) => `("opened a new" OR "will open a new") (${any(g)}) ${VENDOR_EXCLUSIONS}`);
    case TRIGGER_CATEGORIES.regulatory_or_compliance:
      return groups.map((g) => `("cited for" OR "ordered to correct") sanitation violations (${any(g)}) ${VENDOR_EXCLUSIONS}`);
    case TRIGGER_CATEGORIES.construction_turnover_or_occupancy:
      return groups.map((g) => `("certificate of occupancy" OR "took occupancy") (${any(g)}) ${CONTRACTOR_EXCLUSIONS} ${VENDOR_EXCLUSIONS}`);
    case TRIGGER_CATEGORIES.hiring_shortage:
      return [
        `("unfilled custodial" OR "custodial vacancies") "school district" ${JOB_DIRECTORY_EXCLUSIONS}`,
        `("custodial staffing shortage" OR "unfilled custodial positions") (hospital OR town OR school) ${JOB_DIRECTORY_EXCLUSIONS}`,
      ];
    case TRIGGER_CATEGORIES.active_purchasing_or_renewal:
      return [...PURCHASING_QUERY_HINTS];
    default:
      return [];
  }
}

const DEFAULT_VERTICAL_PRIORITIES = Object.freeze({
  tier1: ['school', 'campus', 'manufacturer', 'warehouse', 'managed_facilities', 'property_manager'],
  tier2: ['dealership', 'medical', 'dental', 'commercial_office', 'daycare', 'restaurant_foh'],
});

const CATEGORY_QUERY_HINTS = Object.freeze(Object.fromEntries(
  Object.values(TRIGGER_CATEGORIES).map((category) => [
    category, Object.freeze(buildCategoryQueryHints(category, DEFAULT_VERTICAL_PRIORITIES)),
  ]),
));

const VERTICAL_DISCOVERY_TARGETS = Object.freeze([
  'school', 'manufacturer', 'warehouse', 'dealership', 'property_manager', 'medical', 'dental', 'daycare',
]);

function buildResearchObjectives(targeting, allocationState = {}) {
  if (!targeting) return null;
  const deficits = allocationState.deficits
    || Object.fromEntries(Object.entries(targeting.triggerCategoryAllocation).map(([k, v]) => [k, v]));
  const objectives = [];
  for (const [category, target] of Object.entries(targeting.triggerCategoryAllocation)) {
    const remaining = Math.max(0, Number(deficits[category] || 0));
    if (remaining <= 0) continue;
    objectives.push({
      triggerCategory: category,
      targetCount: target,
      remainingCount: remaining,
      queryHints: buildCategoryQueryHints(category, targeting.verticalPriorities),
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
  return {
    specId: targeting.specId,
    version: targeting.version,
    batchSize: targeting.batchSize,
    objectives,
    outstandingCount: objectives.reduce((sum, row) => sum + row.remainingCount, 0),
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
  buildCategoryQueryHints,
  VERTICAL_DISCOVERY_TARGETS,
  buildResearchObjectives,
  resolveMissionResearchObjectives,
};