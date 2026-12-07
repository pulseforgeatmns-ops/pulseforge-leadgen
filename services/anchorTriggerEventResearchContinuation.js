'use strict';

const { BATCH_SIZE } = require('../config/anchorTriggerEventTargeting');

function sumCategoryDeficits(allocation = {}) {
  const deficits = allocation.deficits || {};
  return Object.values(deficits).reduce((sum, n) => sum + Math.max(0, Number(n) || 0), 0);
}

/**
 * Remaining qualified-orgs needed across trigger categories (controlling research continuation).
 */
function resolveTriggerEventResearchWorkTarget({ targeting, allocation } = {}) {
  if (!targeting) return null;
  const alloc = allocation || {};
  if (alloc.complete === true) return 0;
  const fromDeficits = sumCategoryDeficits(alloc);
  if (fromDeficits > 0) return fromDeficits;
  const delivered = Number(alloc.deliveredTotal ?? alloc.qualifiedTotal ?? 0);
  return Math.max(0, (targeting.batchSize || BATCH_SIZE) - delivered);
}

function proposeCycleBudgetDistribution(limits = {}) {
  const places = limits.google_places || {};
  return {
    cycleUsdCeiling: limits.cycleUsd ?? 2,
    serpQueries: limits.serpQueries ?? 8,
    google_places: {
      text_search: places.text_search ?? 3,
      place_details: places.place_details ?? 20,
    },
    websiteInvestigations: 'bounded by scout ramp (≤20 per cycle when facility evidence path active)',
    contactEnrichment: limits.contactEnrichment || { hunter: 0, prospeo: 0, bouncer: 0 },
    notes: [
      'Serp queries split across trigger_event_serp_query and procurement_serp_query under one serpQueries cap.',
      'Places text_search primarily validates organization identity/geography after trigger Serp hits.',
    ],
  };
}

module.exports = {
  sumCategoryDeficits,
  resolveTriggerEventResearchWorkTarget,
  proposeCycleBudgetDistribution,
};