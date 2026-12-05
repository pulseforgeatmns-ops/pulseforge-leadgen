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

function valueStatus(value, unknownWhenNull = true) {
  if (value === null || value === undefined) {
    return unknownWhenNull ? METRIC_STATUS.UNKNOWN : METRIC_STATUS.AVAILABLE;
  }
  return METRIC_STATUS.AVAILABLE;
}

function buildVisualWorkspaceGate2Contract(input = {}) {
  const {
    platform,
    firstParty,
    economics,
    pulseforge,
    gapMap,
    observationWindow,
    trafficQuality,
    conversionDiagnosis,
    leadSummary,
    downstreamSummary,
    attributionPipeline,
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
  const ctr = platformOk && agg.impressions > 0 ? agg.clicks / agg.impressions : null;
  const cpc = platformOk && agg.clicks > 0 && agg.spend != null ? agg.spend / agg.clicks : null;
  const qualifiedCount = downstreamSummary?.qualificationReviews ?? null;
  const wonCount = downstreamSummary?.bookedOrWon ?? null;
  const attributedRevenue = null;

  const objects = {
    kpiStrip: {
      spend: { value: spend, status: valueStatus(spend) },
      clicks: { value: platformOk ? agg.clicks : null, status: valueStatus(platformOk ? agg.clicks : null) },
      ctr: { value: ctr, status: ctr != null ? METRIC_STATUS.AVAILABLE : METRIC_STATUS.UNKNOWN },
      cpc: { value: cpc, status: cpc != null ? METRIC_STATUS.AVAILABLE : METRIC_STATUS.UNKNOWN },
      googlePlatformConversions: {
        value: platformConversions,
        status: platformOk
          ? (platformConversions === 0 && agg.zeroVsUnknown === 'ZERO_IS_OBSERVED'
            ? METRIC_STATUS.AVAILABLE
            : valueStatus(platformConversions))
          : METRIC_STATUS.UNKNOWN,
        observedZeroSemantics: platformConversions === 0 ? 'OBSERVED_ZERO' : null,
      },
      pulseforgeAttributedLeads: {
        value: leadSummary?.googleAttributedLeads ?? googleLeadCount,
        status: firstPartyOk ? METRIC_STATUS.AVAILABLE : METRIC_STATUS.UNKNOWN,
      },
      qualifiedLeads: { value: qualifiedCount, status: valueStatus(qualifiedCount) },
      wonJobs: { value: wonCount, status: valueStatus(wonCount) },
      attributedRevenue: { value: attributedRevenue, status: METRIC_STATUS.UNKNOWN },
      roasConfidence: {
        value: pulseforge?.revenueAttribution?.classification || null,
        status: pulseforge ? METRIC_STATUS.AVAILABLE : METRIC_STATUS.UNKNOWN,
      },
    },
    spendLeadTrendChart: {
      status: platformOk && firstPartyOk ? METRIC_STATUS.AVAILABLE : METRIC_STATUS.UNKNOWN,
      spendSeriesRef: 'platform.dailyTimeSeries',
      leadCountInWindow: firstPartyOk ? firstParty.observedCount : null,
      googleLeadsInWindow: firstPartyOk ? googleLeadCount : null,
    },
    campaignComparison: {
      status: platformOk ? METRIC_STATUS.AVAILABLE : METRIC_STATUS.UNKNOWN,
      campaigns: platformOk ? platform.campaigns : null,
    },
    funnel: {
      clicks: { value: platformOk ? agg.clicks : null, status: valueStatus(platformOk ? agg.clicks : null) },
      attributedLeads: { value: leadSummary?.googleAttributedLeads ?? googleLeadCount, status: firstPartyOk ? METRIC_STATUS.AVAILABLE : METRIC_STATUS.UNKNOWN },
      qualified: { value: qualifiedCount, status: valueStatus(qualifiedCount) },
      opportunity: { value: downstreamSummary?.opportunities ?? null, status: valueStatus(downstreamSummary?.opportunities) },
      won: { value: wonCount, status: valueStatus(wonCount) },
      revenue: { value: attributedRevenue, status: METRIC_STATUS.UNKNOWN },
    },
    trafficQualitySpendChart: {
      status: trafficQuality ? METRIC_STATUS.AVAILABLE : METRIC_STATUS.UNKNOWN,
      categories: trafficQuality?.categories || null,
      totals: trafficQuality?.totals || null,
    },
    attributionConfidenceGap: {
      status: attributionPipeline || gapMap ? METRIC_STATUS.AVAILABLE : METRIC_STATUS.UNKNOWN,
      revenueAttributionConfidence: pulseforge?.revenueAttribution?.classification || null,
      pipelineHops: attributionPipeline?.hops || null,
      firstBrokenOrIncompleteHop: attributionPipeline?.firstBrokenOrIncompleteHop || null,
      gapBoundaries: gapMap?.boundaries || null,
    },
    conversionTrackingHealth: {
      status: conversionDiagnosis || platformOk ? METRIC_STATUS.AVAILABLE : METRIC_STATUS.UNKNOWN,
      conversionTrackingState: platform?.conversionTrackingState || null,
      diagnosis: conversionDiagnosis?.conversionTrackingHealth || null,
      likelyBreakRanked: conversionDiagnosis?.likelyBreakRanked || null,
    },
  };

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
    objects,
    metrics,
    rules: {
      zeroVsUnknown: 'Platform conversion 0 is not equivalent to unknown; unattributed leads must not display as zero Google leads.',
      observedZeroNotUnknown: 'Observed zero platform conversions must render as AVAILABLE zero, not UNKNOWN.',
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