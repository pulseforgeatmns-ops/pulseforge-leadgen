'use strict';

/**
 * SPEC-PENNY-GADS-005 Gate 2 — Read-only visual workspace metric contract (no UI).
 */

const { AVAILABILITY } = require('./types');

const SPEC = 'SPEC-PENNY-GADS-005';

const METRIC_STATUS = Object.freeze({
  AVAILABLE: 'AVAILABLE',
  UNKNOWN: 'UNKNOWN',
  NOT_APPLICABLE: 'NOT_APPLICABLE',
});

function metric({
  metric: name,
  value,
  status,
  source,
  window,
  attributionConfidence = null,
  evidence = null,
}) {
  return {
    metric: name,
    value: value ?? null,
    status,
    source,
    window: window || null,
    attributionConfidence,
    evidence,
  };
}

function buildVisualWorkspaceGate2Contract(input = {}) {
  const {
    platform,
    firstParty,
    economics,
    pulseforge,
    gapMap,
    observationWindow,
  } = input;

  const windowLabel = observationWindow
    ? `${observationWindow.start}..${observationWindow.end}`
    : null;

  const platformOk = platform?.availability === AVAILABILITY.AVAILABLE;
  const firstPartyOk = firstParty?.availability === AVAILABILITY.AVAILABLE;
  const agg = platform?.aggregates || {};
  const googleLeadCount = (firstParty?.evidence || []).filter(
    (row) => String(row.leadSource) === 'google_ads'
  ).length;

  const spend = platformOk ? agg.spend : null;
  const platformConversions = platformOk ? agg.platformConversions : null;

  const metrics = [
    metric({
      metric: 'spend_vs_platform_conversions_over_time',
      value: platformOk ? { spend, platformConversions, series: 'dailyTimeSeries' } : null,
      status: platformOk ? METRIC_STATUS.AVAILABLE : METRIC_STATUS.UNKNOWN,
      source: 'GOOGLE_ADS_API',
      window: windowLabel,
      evidence: 'googleAdsGate2PlatformEvidence.dailyTimeSeries',
    }),
    metric({
      metric: 'spend_vs_attributed_leads_over_time',
      value: platformOk && firstPartyOk
        ? { spend, attributedGoogleLeads: googleLeadCount, economics: economics?.status }
        : null,
      status: platformOk && firstPartyOk ? METRIC_STATUS.AVAILABLE : METRIC_STATUS.UNKNOWN,
      source: 'GOOGLE_ADS_API+FIRST_PARTY',
      window: windowLabel,
      attributionConfidence: googleLeadCount > 0 ? 'first_party_lead_source' : null,
      evidence: 'CampaignLeadEconomics + walkthrough_request',
    }),
    metric({
      metric: 'spend_vs_attributed_revenue_over_time',
      value: null,
      status: METRIC_STATUS.UNKNOWN,
      source: 'NOT_WIRED',
      window: windowLabel,
      evidence: pulseforge?.revenueAttribution?.reason,
    }),
    metric({
      metric: 'impressions_clicks_leads_qualified_won_funnel',
      value: platformOk || firstPartyOk
        ? {
          impressions: platformOk ? agg.impressions : null,
          clicks: platformOk ? agg.clicks : null,
          leads: firstPartyOk ? firstParty.observedCount : null,
          googleLeads: firstPartyOk ? googleLeadCount : null,
          qualified: null,
          won: null,
        }
        : null,
      status: METRIC_STATUS.UNKNOWN,
      source: 'MIXED',
      window: windowLabel,
      evidence: 'Qualified/won require production joins to reviews/opportunities/prospects',
    }),
    metric({
      metric: 'campaign_comparison',
      value: platformOk ? platform.campaigns : null,
      status: platformOk ? METRIC_STATUS.AVAILABLE : METRIC_STATUS.UNKNOWN,
      source: 'GOOGLE_ADS_API',
      window: windowLabel,
    }),
    metric({
      metric: 'ctr',
      value: platformOk && agg.impressions > 0 ? agg.clicks / agg.impressions : null,
      status: platformOk && agg.impressions > 0 ? METRIC_STATUS.AVAILABLE : METRIC_STATUS.UNKNOWN,
      source: 'GOOGLE_ADS_API',
      window: windowLabel,
    }),
    metric({
      metric: 'cpc',
      value: platformOk && agg.clicks > 0 && agg.spend != null ? agg.spend / agg.clicks : null,
      status: platformOk && agg.clicks > 0 ? METRIC_STATUS.AVAILABLE : METRIC_STATUS.UNKNOWN,
      source: 'GOOGLE_ADS_API',
      window: windowLabel,
    }),
    metric({
      metric: 'cpl',
      value: economics?.campaignLeadEconomics?.[0]?.costPerFirstPartyLead ?? null,
      status: economics?.campaignLeadEconomics?.some((row) => row.costPerFirstPartyLead != null)
        ? METRIC_STATUS.AVAILABLE
        : METRIC_STATUS.UNKNOWN,
      source: 'DERIVED',
      window: windowLabel,
      attributionConfidence: economics?.status,
    }),
    metric({
      metric: 'cac',
      value: null,
      status: METRIC_STATUS.UNKNOWN,
      source: 'NOT_WIRED',
      window: windowLabel,
      evidence: 'No won revenue join',
    }),
    metric({
      metric: 'roas',
      value: null,
      status: METRIC_STATUS.UNKNOWN,
      source: 'NOT_WIRED',
      window: windowLabel,
      evidence: pulseforge?.revenueAttribution?.canAnswerRoas === false
        ? pulseforge.revenueAttribution.reason
        : null,
    }),
    metric({
      metric: 'conversion_tracking_health',
      value: platformOk ? platform.conversionTrackingState : null,
      status: platformOk ? METRIC_STATUS.AVAILABLE : METRIC_STATUS.UNKNOWN,
      source: 'GOOGLE_ADS_API',
      window: windowLabel,
    }),
    metric({
      metric: 'attribution_completeness',
      value: gapMap?.boundaries || null,
      status: gapMap ? METRIC_STATUS.AVAILABLE : METRIC_STATUS.UNKNOWN,
      source: 'GATE2_GAP_MAP',
      window: windowLabel,
    }),
    metric({
      metric: 'search_keyword_performance',
      value: platformOk ? { keywords: platform.keywords, searchTerms: platform.searchTerms } : null,
      status: platformOk ? METRIC_STATUS.AVAILABLE : METRIC_STATUS.UNKNOWN,
      source: 'GOOGLE_ADS_API',
      window: windowLabel,
    }),
    metric({
      metric: 'revenue_attribution_confidence',
      value: pulseforge?.revenueAttribution?.classification || null,
      status: pulseforge ? METRIC_STATUS.AVAILABLE : METRIC_STATUS.UNKNOWN,
      source: 'PULSEFORGE_MODEL',
      window: windowLabel,
    }),
  ];

  return {
    spec: SPEC,
    visualFirst: true,
    metrics,
    rules: {
      zeroVsUnknown: 'Platform conversion 0 is not equivalent to unknown; unattributed leads must not display as zero Google leads.',
      provenanceRequired: true,
    },
  };
}

module.exports = {
  SPEC,
  METRIC_STATUS,
  metric,
  buildVisualWorkspaceGate2Contract,
};