'use strict';

/**
 * SPEC-PENNY-GADS-006 — Visual workspace funnel metric contract (no UI).
 * Extends Gate 2 with lead → opportunity → won → revenue integrity series.
 */

const { AVAILABILITY } = require('./types');
const { metric, METRIC_STATUS } = require('./visualWorkspaceGate2Contract');
const { buildVisualWorkspaceGate2Contract } = require('./visualWorkspaceGate2Contract');

const SPEC = 'SPEC-PENNY-GADS-006';

function rateOrNull(numerator, denominator) {
  if (denominator == null || denominator <= 0 || numerator == null) return null;
  return numerator / denominator;
}

function buildVisualWorkspaceGate6Contract(input = {}) {
  const {
    platform,
    firstParty,
    economics,
    pulseforge,
    gapMap,
    observationWindow,
    attributionReadModel,
  } = input;

  const base = buildVisualWorkspaceGate2Contract({
    platform,
    firstParty,
    economics,
    pulseforge,
    gapMap,
    observationWindow,
  });

  const windowLabel = observationWindow
    ? `${observationWindow.start}..${observationWindow.end}`
    : null;

  const platformOk = platform?.availability === AVAILABILITY.AVAILABLE;
  const agg = platform?.aggregates || {};
  const spend = platformOk ? agg.spend : null;
  const impressions = platformOk ? agg.impressions : null;
  const clicks = platformOk ? agg.clicks : null;

  const aggregates = attributionReadModel?.aggregates || null;
  const modelOk = Boolean(aggregates);

  const attributedLeads = modelOk ? aggregates.attributedLeads : null;
  const qualified = modelOk ? aggregates.attributedQualifiedOpportunities : null;
  const won = modelOk ? aggregates.attributedWonBooked : null;
  const attributedRevenue = modelOk ? aggregates.attributedRevenueDollars : null;
  const unresolved = modelOk ? aggregates.unresolvedDownstreamLinkage : null;
  const unattributed = modelOk ? aggregates.unattributedLeads : null;

  const funnelMetrics = [
    metric({
      metric: 'google_ads_spend',
      value: spend,
      status: platformOk && spend != null ? METRIC_STATUS.AVAILABLE : METRIC_STATUS.UNKNOWN,
      source: 'GOOGLE_ADS_API',
      window: windowLabel,
    }),
    metric({
      metric: 'google_ads_impressions',
      value: impressions,
      status: platformOk && impressions != null ? METRIC_STATUS.AVAILABLE : METRIC_STATUS.UNKNOWN,
      source: 'GOOGLE_ADS_API',
      window: windowLabel,
    }),
    metric({
      metric: 'google_ads_clicks',
      value: clicks,
      status: platformOk && clicks != null ? METRIC_STATUS.AVAILABLE : METRIC_STATUS.UNKNOWN,
      source: 'GOOGLE_ADS_API',
      window: windowLabel,
    }),
    metric({
      metric: 'attributed_quote_walkthrough_leads',
      value: attributedLeads,
      status: modelOk ? METRIC_STATUS.AVAILABLE : METRIC_STATUS.UNKNOWN,
      source: 'FIRST_PARTY_WALKTHROUGH',
      window: windowLabel,
      attributionConfidence: 'deterministic_lead_source_or_probable_google',
    }),
    metric({
      metric: 'attribution_rate',
      value: modelOk ? aggregates.rates.attributionRate : null,
      status: modelOk && aggregates.rates.attributionRate != null
        ? METRIC_STATUS.AVAILABLE
        : METRIC_STATUS.UNKNOWN,
      source: 'DERIVED',
      window: windowLabel,
    }),
    metric({
      metric: 'qualified_opportunities',
      value: qualified,
      status: modelOk ? METRIC_STATUS.AVAILABLE : METRIC_STATUS.UNKNOWN,
      source: 'QUALIFICATION_REVIEW+OPPORTUNITIES',
      window: windowLabel,
    }),
    metric({
      metric: 'opportunity_conversion_rate',
      value: modelOk ? aggregates.rates.opportunityConversionRate : null,
      status: modelOk && aggregates.rates.opportunityConversionRate != null
        ? METRIC_STATUS.AVAILABLE
        : METRIC_STATUS.UNKNOWN,
      source: 'DERIVED',
      window: windowLabel,
    }),
    metric({
      metric: 'booked_won_jobs',
      value: won,
      status: modelOk ? METRIC_STATUS.AVAILABLE : METRIC_STATUS.UNKNOWN,
      source: 'OPPORTUNITIES+PROSPECTS',
      window: windowLabel,
    }),
    metric({
      metric: 'lead_to_win_rate',
      value: modelOk ? aggregates.rates.leadToWinRate : null,
      status: modelOk && aggregates.rates.leadToWinRate != null
        ? METRIC_STATUS.AVAILABLE
        : METRIC_STATUS.UNKNOWN,
      source: 'DERIVED',
      window: windowLabel,
    }),
    metric({
      metric: 'attributed_revenue',
      value: attributedRevenue,
      status: modelOk
        ? (aggregates.attributedRevenueCoverage === 'COMPLETE'
          ? METRIC_STATUS.AVAILABLE
          : METRIC_STATUS.UNKNOWN)
        : METRIC_STATUS.UNKNOWN,
      source: 'REVENUE_OUTCOMES+PAYMENTS',
      window: windowLabel,
      evidence: modelOk
        ? `coverage=${aggregates.attributedRevenueCoverage}; unknownLeads=${aggregates.googleLeadsWithUnknownRevenue}`
        : null,
    }),
    metric({
      metric: 'roas',
      value: modelOk ? aggregates.roas : null,
      status: modelOk && aggregates.roasStatus === 'AVAILABLE'
        ? METRIC_STATUS.AVAILABLE
        : aggregates?.roasStatus === 'NOT_APPLICABLE'
          ? METRIC_STATUS.NOT_APPLICABLE
          : METRIC_STATUS.UNKNOWN,
      source: 'DERIVED',
      window: windowLabel,
      evidence: modelOk
        ? `roasStatus=${aggregates.roasStatus}; unknown must not collapse to zero`
        : 'attribution read model unavailable',
    }),
    metric({
      metric: 'cost_per_attributed_lead',
      value: modelOk ? aggregates.costPerAttributedLead : null,
      status: modelOk && aggregates.costPerAttributedLead != null
        ? METRIC_STATUS.AVAILABLE
        : METRIC_STATUS.UNKNOWN,
      source: 'DERIVED',
      window: windowLabel,
    }),
    metric({
      metric: 'cost_per_qualified_opportunity',
      value: modelOk ? aggregates.costPerQualifiedOpportunity : null,
      status: modelOk && aggregates.costPerQualifiedOpportunity != null
        ? METRIC_STATUS.AVAILABLE
        : METRIC_STATUS.UNKNOWN,
      source: 'DERIVED',
      window: windowLabel,
    }),
    metric({
      metric: 'cost_per_won_customer',
      value: modelOk ? aggregates.costPerWonCustomer : null,
      status: modelOk && aggregates.costPerWonCustomer != null
        ? METRIC_STATUS.AVAILABLE
        : METRIC_STATUS.UNKNOWN,
      source: 'DERIVED',
      window: windowLabel,
    }),
    metric({
      metric: 'unresolved_attribution_count',
      value: unresolved,
      status: modelOk ? METRIC_STATUS.AVAILABLE : METRIC_STATUS.UNKNOWN,
      source: 'READ_MODEL_INTEGRITY',
      window: windowLabel,
    }),
    metric({
      metric: 'unattributed_lead_count',
      value: unattributed,
      status: modelOk ? METRIC_STATUS.AVAILABLE : METRIC_STATUS.UNKNOWN,
      source: 'READ_MODEL_INTEGRITY',
      window: windowLabel,
    }),
    metric({
      metric: 'known_vs_unknown_revenue_coverage',
      value: modelOk
        ? {
          coverage: aggregates.attributedRevenueCoverage,
          knownLeads: aggregates.googleLeadsWithKnownRevenue,
          unknownLeads: aggregates.googleLeadsWithUnknownRevenue,
          knownZeroRevenueLeads: aggregates.knownZeroRevenueLeads,
        }
        : null,
      status: modelOk ? METRIC_STATUS.AVAILABLE : METRIC_STATUS.UNKNOWN,
      source: 'READ_MODEL_INTEGRITY',
      window: windowLabel,
    }),
    metric({
      metric: 'spend_lead_opportunity_revenue_funnel',
      value: modelOk || platformOk
        ? {
          spend,
          impressions,
          clicks,
          attributedLeads,
          qualifiedOpportunities: qualified,
          wonBooked: won,
          attributedRevenue,
          rates: {
            attributionRate: aggregates?.rates?.attributionRate ?? null,
            opportunityConversionRate: aggregates?.rates?.opportunityConversionRate ?? null,
            leadToWinRate: aggregates?.rates?.leadToWinRate
              ?? rateOrNull(won, attributedLeads),
          },
        }
        : null,
      status: modelOk ? METRIC_STATUS.AVAILABLE : METRIC_STATUS.UNKNOWN,
      source: 'MIXED',
      window: windowLabel,
    }),
  ];

  // Replace Gate 2 placeholder ROAS / CAC / revenue-over-time with Gate 6 truth.
  const replaced = new Set([
    'roas',
    'cac',
    'spend_vs_attributed_revenue_over_time',
    'impressions_clicks_leads_qualified_won_funnel',
  ]);
  const retainedBase = (base.metrics || []).filter((row) => !replaced.has(row.metric));

  const spendVsRevenue = metric({
    metric: 'spend_vs_attributed_revenue_over_time',
    value: modelOk && platformOk
      ? {
        spend,
        attributedRevenue,
        coverage: aggregates.attributedRevenueCoverage,
        roasStatus: aggregates.roasStatus,
      }
      : null,
    status: modelOk && platformOk && aggregates.roasStatus === 'AVAILABLE'
      ? METRIC_STATUS.AVAILABLE
      : METRIC_STATUS.UNKNOWN,
    source: 'GOOGLE_ADS_API+REVENUE_READ_MODEL',
    window: windowLabel,
    evidence: aggregates
      ? `unknownRevenueLeads=${aggregates.googleLeadsWithUnknownRevenue}`
      : null,
  });

  const cac = metric({
    metric: 'cac',
    value: modelOk ? aggregates.costPerWonCustomer : null,
    status: modelOk && aggregates.costPerWonCustomer != null
      ? METRIC_STATUS.AVAILABLE
      : METRIC_STATUS.UNKNOWN,
    source: 'DERIVED',
    window: windowLabel,
    evidence: 'cost_per_won_customer when won linkage is deterministic',
  });

  return {
    spec: SPEC,
    visualFirst: true,
    extends: base.spec,
    metrics: [
      ...retainedBase,
      spendVsRevenue,
      cac,
      ...funnelMetrics,
    ],
    rules: {
      zeroVsUnknown: 'ZERO != UNKNOWN. Unknown/unresolved revenue must not collapse into $0 ROAS. Unattributed leads must not display as zero Google leads.',
      provenanceRequired: true,
      fuzzyMatchingAuthoritative: false,
      roasRequiresCompleteRevenueCoverage: true,
    },
    seriesHints: {
      charts: ['spend', 'impressions', 'clicks', 'attributed_leads', 'qualified', 'won', 'revenue'],
      funnel: ['spend', 'click', 'lead', 'opportunity', 'won', 'revenue'],
      campaignComparison: true,
    },
  };
}

module.exports = {
  SPEC,
  METRIC_STATUS,
  buildVisualWorkspaceGate6Contract,
};
