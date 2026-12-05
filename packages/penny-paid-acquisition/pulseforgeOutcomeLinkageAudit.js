'use strict';

/**
 * SPEC-PENNY-GADS-005 — Pulseforge tenant-10 attribution / outcome linkage (read-only model).
 */

const SPEC = 'SPEC-PENNY-GADS-005';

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
    filter: 'gclid/gbraid/wbraid when captured',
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
    filter: 'created via leadQualificationOpportunityAdmission after operator QUALIFY',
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
    filter: 'no automatic join to ad spend',
    tenantScope: 'client_id',
  },
  {
    object: 'revenue_payment',
    table: 'revenue_jobs / revenue_payments / revenue_outcomes',
    filter: 'phase-16b revenue schema; not wired to Google Ads spend',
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
    reason: 'Explicit operator admission only (SPEC-259)',
  },
  {
    join: 'opportunity → collected_revenue',
    possible: 'YES',
    reason: 'revenue_jobs/payments/outcomes when phase-16b enabled for tenant',
  },
  {
    join: 'google_ads_spend → collected_revenue',
    possible: 'NO',
    reason: 'No durable ledger ties platform spend rows to opportunity/job payment rows',
  },
]);

function classifyRevenueAttributionCapability() {
  return {
    classification: REVENUE_ATTRIBUTION_CLASS.PARTIAL_ATTRIBUTION,
    canAnswerRoas: false,
    reason: 'Platform spend and platform conversions are read from Google Ads; first-party leads can carry google_ads + campaign_id; opportunities may copy UTM/campaign external keys but not gclid; revenue outcomes are not keyed to ad clicks.',
    dollarToRevenueQuestion: 'Cannot answer "for every dollar spent on Google Ads, how much Anchor revenue resulted" without production reconciliation and gclid/opportunity/spend linkage.',
    dataObjects: DATA_OBJECTS,
    joins: JOIN_CAPABILITY,
  };
}

function buildPulseforgeOutcomeLinkageAudit() {
  return {
    spec: SPEC,
    tenantId: 10,
    readOnly: true,
    revenueAttribution: classifyRevenueAttributionCapability(),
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