'use strict';

/**
 * SPEC-PENNY-GADS-007 — Visual-first Living Workspace contract (structured objects, no static UI).
 */

const SPEC = 'SPEC-PENNY-GADS-007';

function buildVisualWorkspaceGate7Contract(input = {}) {
  const {
    funnel,
    platform,
    campaignDiagnosis,
    keywordDiagnosis,
    searchTermDiagnosis,
    leadQualityDiagnosis,
    diagnoses,
    recommendations,
    attributionAggregates,
    observationWindow,
  } = input;

  const dailySeries = platform?.dailyTimeSeries || platform?.dailySeries || null;

  return {
    spec: SPEC,
    visualFirst: true,
    livingWorkspace: true,
    objects: [
      {
        type: 'acquisition_funnel',
        id: 'penny-gads-funnel',
        title: 'Acquisition funnel',
        data: funnel || null,
        composition: 'Spend → Clicks → Leads → Qualified → Won → Revenue',
      },
      {
        type: 'spend_results_time_series',
        id: 'penny-gads-timeseries',
        title: 'Spend / results over time',
        data: {
          window: observationWindow || platform?.observationWindow || null,
          daily: dailySeries,
          totals: {
            spend: platform?.aggregates?.spend ?? null,
            clicks: platform?.aggregates?.clicks ?? null,
            attributedLeads: attributionAggregates?.attributedLeads ?? null,
            qualified: attributionAggregates?.attributedQualifiedOpportunities ?? null,
            won: attributionAggregates?.attributedWonBooked ?? null,
            revenue: attributionAggregates?.attributedRevenueDollars ?? null,
          },
        },
        series: ['spend', 'clicks', 'attributed_leads', 'qualified', 'won', 'revenue'],
      },
      {
        type: 'campaign_comparison',
        id: 'penny-gads-campaigns',
        title: 'Campaign comparison',
        data: campaignDiagnosis?.campaigns || [],
        dimensions: ['spend', 'clicks', 'attributedLeads', 'cpl', 'qualifiedOpportunities', 'wonBooked', 'revenue', 'roas'],
      },
      {
        type: 'search_intent_waste',
        id: 'penny-gads-search-intent',
        title: 'Search intent / waste',
        data: {
          byIntent: searchTermDiagnosis?.byIntent || [],
          negativeKeywordCandidates: searchTermDiagnosis?.negativeKeywordCandidates || [],
          termsNeedingReview: (searchTermDiagnosis?.terms || []).filter((row) => (
            row.relevance === 'MISALIGNED' || row.relevance === 'IRRELEVANT' || row.relevance === 'UNKNOWN'
          )),
        },
      },
      {
        type: 'lead_outcome_flow',
        id: 'penny-gads-lead-outcomes',
        title: 'Attributed lead outcomes',
        data: {
          leads: leadQualityDiagnosis?.leads || [],
          aggregates: leadQualityDiagnosis?.aggregates || null,
          flows: leadQualityDiagnosis?.aggregates?.dropOffCounts || {},
        },
      },
      {
        type: 'attribution_data_coverage',
        id: 'penny-gads-coverage',
        title: 'Attribution / data coverage',
        data: {
          known: {
            attributedLeads: attributionAggregates?.attributedLeads ?? null,
            googleLeadsWithKnownRevenue: attributionAggregates?.googleLeadsWithKnownRevenue ?? null,
          },
          zero: {
            attributedRevenueCents: attributionAggregates?.attributedRevenueCents ?? null,
            knownZeroRevenueLeads: attributionAggregates?.knownZeroRevenueLeads ?? null,
          },
          unknown: {
            googleLeadsWithUnknownRevenue: attributionAggregates?.googleLeadsWithUnknownRevenue ?? null,
            unresolvedDownstreamLinkage: attributionAggregates?.unresolvedDownstreamLinkage ?? null,
            unassignedGoogleLeads: campaignDiagnosis?.unassignedGoogleLeads ?? null,
          },
          unattributed: {
            unattributedLeads: attributionAggregates?.unattributedLeads ?? null,
          },
          keywordAttributionCoverageNote: keywordDiagnosis?.rules?.keywordLeadJoin || null,
        },
        rules: {
          neverHideUnknown: true,
          zeroVsUnknown: 'ZERO != UNKNOWN',
        },
      },
      {
        type: 'penny_diagnosis_collection',
        id: 'penny-gads-diagnoses',
        title: 'Penny diagnostic objects',
        data: diagnoses || [],
      },
      {
        type: 'penny_recommendation_collection',
        id: 'penny-gads-recommendations',
        title: 'Penny recommendations (approval required)',
        data: recommendations || [],
        rules: {
          mutationAllowed: false,
          pinInspectDismissApproveExpand: true,
        },
      },
    ],
    rules: {
      notAStaticDashboard: true,
      composableByMaxPenny: true,
      noCardsRequired: true,
    },
  };
}

module.exports = {
  SPEC,
  buildVisualWorkspaceGate7Contract,
};
