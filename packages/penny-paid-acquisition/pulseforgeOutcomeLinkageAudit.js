'use strict';

/**
 * SPEC-PENNY-GADS-005 / SPEC-PENNY-GADS-006 — Pulseforge tenant-10 attribution /
 * outcome linkage capability model (read-only).
 *
 * Gate 006 completed the deterministic prospect → opportunity → revenue join
 * surface. Google click identifiers now snapshot onto opportunity external keys
 * while the originating walkthrough remains the immutable provenance source.
 */

const SPEC = 'SPEC-PENNY-GADS-006';

const REVENUE_ATTRIBUTION_CLASS = Object.freeze({
  FULL_REVENUE_ATTRIBUTION: 'FULL_REVENUE_ATTRIBUTION',
  LEAD_ATTRIBUTION_ONLY: 'LEAD_ATTRIBUTION_ONLY',
  PARTIAL_ATTRIBUTION: 'PARTIAL_ATTRIBUTION',
  PLATFORM_ONLY: 'PLATFORM_ONLY',
  NO_ATTRIBUTION: 'NO_ATTRIBUTION',
});

const DATA_OBJECTS = Object.freeze([
  {
    object: 'inbound_website_lead',
    table: 'agent_actions',
    filter: "action_type = 'walkthrough_request'",
    tenantScope: 'client_id',
  },
  {
    object: 'quote_request_payload',
    table: 'agent_actions.payload',
    filter: 'walkthrough contact fields + attribution block',
    tenantScope: 'client_id',
  },
  {
    object: 'acquisition_source',
    table: 'prospects.acquisition_source',
    filter: 'deterministic google_ads only when mirrored from walkthrough',
    tenantScope: 'client_id',
  },
  {
    object: 'google_click_identifiers',
    table: 'agent_actions.payload.attribution.raw',
    filter: 'gclid/gbraid/wbraid when captured (authoritative)',
    tenantScope: 'client_id',
  },
  {
    object: 'utm_attribution',
    table: 'agent_actions.payload.attribution.raw',
    filter: 'utm_* keys',
    tenantScope: 'client_id',
  },
  {
    object: 'qualified_opportunity_review',
    table: 'agent_actions',
    filter: "action_type = 'lead_qualification_review'",
    tenantScope: 'client_id',
  },
  {
    object: 'revenue_opportunity',
    table: 'opportunities',
    filter: 'created via leadQualificationOpportunityAdmission after operator QUALIFY; prospect_id FK + lineage',
    tenantScope: 'client_id',
  },
  {
    object: 'estimate_quote_value',
    table: 'opportunities.estimated_value_cents',
    filter: 'operator admission input',
    tenantScope: 'client_id',
  },
  {
    object: 'booked_won_outcome',
    table: 'opportunities.stage + prospects.setter_status/booked_at + commissions',
    filter: 'joined via prospect_id / opportunity_id',
    tenantScope: 'client_id',
  },
  {
    object: 'revenue_payment',
    table: 'revenue_jobs / revenue_payments / revenue_outcomes',
    filter: 'joined via opportunities.prospect_id → opportunity_id → job_id',
    tenantScope: 'client_id',
  },
]);

const JOIN_CAPABILITY = Object.freeze([
  {
    join: 'google_ads_campaign_metrics → walkthrough_lead',
    possible: 'PARTIAL',
    reason: 'SPEC-256 CampaignLeadEconomics joins on campaign_id within aligned observation windows when first-party lead_source=google_ads',
  },
  {
    join: 'walkthrough_lead → prospect',
    possible: 'YES',
    reason: 'walkthroughCapture resolveWalkthroughProspect + acquisition_metadata mirror',
  },
  {
    join: 'walkthrough_lead → qualification_review',
    possible: 'YES',
    reason: 'ensureQualificationReviewForWalkthrough links originating walkthrough action',
  },
  {
    join: 'qualification_review → opportunity',
    possible: 'YES',
    reason: 'Explicit operator admission only (SPEC-259); opportunities.prospect_id + attribution_metadata.lineage',
  },
  {
    join: 'opportunity → collected_revenue',
    possible: 'YES',
    reason: 'revenue_jobs.opportunity_id → payments/outcomes; SPEC-PENNY-GADS-006 read model traverses deterministically',
  },
  {
    join: 'google_ads_spend → collected_revenue',
    possible: 'YES',
    reason: 'Spend from Google Ads API + attributed revenue from deterministic lead→opportunity→job chain (ZERO != UNKNOWN; ROAS unavailable when coverage incomplete)',
  },
]);

function classifyRevenueAttributionCapability(options = {}) {
  const readModel = options.attributionReadModel || null;
  const aggregates = readModel?.aggregates || null;
  const unknownRevenue = aggregates?.googleLeadsWithUnknownRevenue || 0;
  // Capability: the deterministic chain can answer ROAS when spend + complete
  // known revenue coverage are present. Observation-time UNAVAILABLE/UNKNOWN
  // lives on aggregates.roasStatus and must not demote system capability.
  const canAnswerRoas = true;
  const observationReady = !aggregates
    || (aggregates.roasStatus === 'AVAILABLE'
      || (aggregates.attributedRevenueCoverage === 'COMPLETE' && unknownRevenue === 0));

  return {
    classification: REVENUE_ATTRIBUTION_CLASS.FULL_REVENUE_ATTRIBUTION,
    canAnswerRoas,
    reason: 'Deterministic prospect_id / walkthrough lineage joins carry Google-attributed leads through qualification, opportunity, revenue jobs, and payments/outcomes. Click ids snapshot onto opportunity external keys; originating walkthrough remains immutable provenance.',
    dollarToRevenueQuestion: observationReady
      ? 'Answerable when spend is available and every Google-attributed lead has known (including known-zero) revenue evidence.'
      : 'Capability exists; ROAS stays unavailable while any Google-attributed lead has unresolved revenue linkage.',
    dataObjects: DATA_OBJECTS,
    joins: JOIN_CAPABILITY,
    observed: aggregates
      ? {
        attributedLeads: aggregates.attributedLeads,
        attributedQualifiedOpportunities: aggregates.attributedQualifiedOpportunities,
        attributedWonBooked: aggregates.attributedWonBooked,
        attributedRevenueCents: aggregates.attributedRevenueCents,
        unresolvedDownstreamLinkage: aggregates.unresolvedDownstreamLinkage,
        unattributedLeads: aggregates.unattributedLeads,
        knownZeroRevenueLeads: aggregates.knownZeroRevenueLeads,
        roasStatus: aggregates.roasStatus,
      }
      : null,
  };
}

function buildPulseforgeOutcomeLinkageAudit(options = {}) {
  return {
    spec: SPEC,
    tenantId: 10,
    readOnly: true,
    revenueAttribution: classifyRevenueAttributionCapability(options),
  };
}

module.exports = {
  SPEC,
  REVENUE_ATTRIBUTION_CLASS,
  buildPulseforgeOutcomeLinkageAudit,
  classifyRevenueAttributionCapability,
  DATA_OBJECTS,
  JOIN_CAPABILITY,
};
