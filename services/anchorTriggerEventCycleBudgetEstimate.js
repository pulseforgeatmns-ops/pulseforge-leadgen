'use strict';

/**
 * Read-only upper-bound model for one canonical Max→Scout control cycle (tenant 10).
 * Does not enforce spend; documents integration points with existing meters.
 */

const { PLACES_UPPER_BOUND } = require('../utils/apiPricing');
const { MAX_QUERIES_PER_CYCLE } = require('../config/anchorGovernmentProcurementSources');

// From services/maxOutboundControlLoop.js
const DEFAULT_ENRICHMENT_BATCH = 5;
const MAX_ENRICHMENT_BATCHES_PER_CYCLE = 3;
const MAX_WEBSITE_INVESTIGATIONS_PER_RAMP = 20;

// From services/scoutBoundedAcquisitionBudget.js (worst case if bounded path engaged elsewhere)
const BOUNDED_LIMIT = Object.freeze({ text_search: 3, place_details: 20 });

// Serp per-query rough ceiling when live procurement enabled (operator env caps may be lower)
const SERP_QUERY_USD_CEILING = 0.05;

function estimateCanonicalMaxOutboundControlCycle({
  liveProcurementEnabled = false,
  triggerEventBudgetLimits = null,
} = {}) {
  const limits = triggerEventBudgetLimits || {
    cycleUsd: 2,
    serpQueries: 8,
    google_places: { ...BOUNDED_LIMIT },
    contactEnrichment: { hunter: 0, prospeo: 0, bouncer: 0 },
  };
  const distribution = require('./anchorTriggerEventResearchContinuation').proposeCycleBudgetDistribution(limits);
  const placesTextSearchPages = 1;
  const placesPlaceDetailsUpper = BOUNDED_LIMIT.place_details;
  const placesUsdUpper = (placesTextSearchPages * (PLACES_UPPER_BOUND.text_search || 0.04))
    + (placesPlaceDetailsUpper * (PLACES_UPPER_BOUND.place_details || 0.025));

  const serpCap = limits.serpQueries ?? MAX_QUERIES_PER_CYCLE;
  const procurementQueries = liveProcurementEnabled ? Math.min(MAX_QUERIES_PER_CYCLE, serpCap) : 0;
  const triggerSerpQueries = serpCap - procurementQueries;
  const procurementUsdUpper = procurementQueries * SERP_QUERY_USD_CEILING;

  const enrichmentProspectsUpper = DEFAULT_ENRICHMENT_BATCH * MAX_ENRICHMENT_BATCHES_PER_CYCLE;
  const websiteInvestigationsUpper = MAX_WEBSITE_INVESTIGATIONS_PER_RAMP;

  return {
    scope: 'one_max_outbound_control_cycle_tenant_10',
    proposedBudgetDistribution: distribution,
    enforceableControls: {
      placesCyclePageBudget: 'scoutQueryCheckpoints: one newPagesReserved per cycle',
      procurementQueries: liveProcurementEnabled ? `MAX_QUERIES_PER_CYCLE=${MAX_QUERIES_PER_CYCLE}` : 'lane disabled (no Serp)',
      enrichmentBatches: `≤${MAX_ENRICHMENT_BATCHES_PER_CYCLE} batches of ${DEFAULT_ENRICHMENT_BATCH}`,
      websiteInvestigations: `≤${MAX_WEBSITE_INVESTIGATIONS_PER_RAMP} per ramp pass`,
      apiSpendReservation: 'utils/apiSpendControl.reserveApiCall when provider paths engaged',
      researchProviderPause: 'utils/anchorResearchProviderPause.assertResearchProviderAllowed',
    },
    upperBoundCounts: {
      placesTextSearchPages,
      placesPlaceDetailsCalls: placesPlaceDetailsUpper,
      procurementSerpQueries: procurementQueries,
      triggerEventSerpQueries: triggerSerpQueries,
      enrichmentProspectsConsidered: enrichmentProspectsUpper,
      websiteInvestigations: websiteInvestigationsUpper,
    },
    upperBoundUsdEstimate: {
      places: Number(placesUsdUpper.toFixed(4)),
      procurementSerp: Number(procurementUsdUpper.toFixed(4)),
      enrichmentProviders: 'variable (Hunter/Prospeo/Bouncer per prospect; not hard-capped on canonical path)',
      totalKnownCeilingUsd: Number((placesUsdUpper + procurementUsdUpper).toFixed(4)),
    },
    notes: [
      'Place-details count follows ticket queue depth; bounded runner caps at 20 per separate bounded acquisition invocation.',
      'Mission allocation admits qualified trigger candidates without an extra per-cycle org cap.',
      'Hard provider budget on canonical path is partial: Places page + pause gates + optional api_spend_policies.',
    ],
  };
}

module.exports = { estimateCanonicalMaxOutboundControlCycle };