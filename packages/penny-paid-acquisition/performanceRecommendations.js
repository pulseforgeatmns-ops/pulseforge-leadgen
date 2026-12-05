'use strict';

/**
 * SPEC-PENNY-GADS-007 — Recommendation layer (never executes / never mutates Ads).
 */

const SPEC = 'SPEC-PENNY-GADS-007';

const RECOMMENDATION_TYPE = Object.freeze({
  PAUSE_REVIEW_KEYWORD: 'PAUSE_REVIEW_KEYWORD',
  ADD_NEGATIVE_KEYWORD: 'ADD_NEGATIVE_KEYWORD',
  SHIFT_CAMPAIGN_BUDGET: 'SHIFT_CAMPAIGN_BUDGET',
  INSPECT_LANDING_PAGE: 'INSPECT_LANDING_PAGE',
  INSPECT_SERVICE_TARGETING: 'INSPECT_SERVICE_TARGETING',
  INSPECT_GEOGRAPHIC_TARGETING: 'INSPECT_GEOGRAPHIC_TARGETING',
  INVESTIGATE_QUALIFICATION_WORKFLOW: 'INVESTIGATE_QUALIFICATION_WORKFLOW',
  INVESTIGATE_FOLLOW_UP: 'INVESTIGATE_FOLLOW_UP',
  IMPROVE_ATTRIBUTION_COVERAGE: 'IMPROVE_ATTRIBUTION_COVERAGE',
  COLLECT_MORE_DATA: 'COLLECT_MORE_DATA',
});

function recommendation(row) {
  return {
    type: 'penny_recommendation',
    recommendationType: row.recommendationType,
    evidence: row.evidence || [],
    expectedObjective: row.expectedObjective,
    confidence: row.confidence,
    affected: row.affected || null,
    requiresOperatorApproval: row.requiresOperatorApproval !== false,
    mutationAllowed: false,
    googleAdsMutate: false,
  };
}

function buildPerformanceRecommendations(input = {}) {
  const diagnoses = input.diagnoses || [];
  const keywordDiagnosis = input.keywordDiagnosis || {};
  const searchTermDiagnosis = input.searchTermDiagnosis || {};
  const campaignDiagnosis = input.campaignDiagnosis || {};
  const out = [];
  const seen = new Set();

  const push = (row) => {
    const key = `${row.recommendationType}:${JSON.stringify(row.affected || null)}`;
    if (seen.has(key)) return;
    seen.add(key);
    out.push(recommendation(row));
  };

  for (const diag of diagnoses) {
    if (diag.code === 'INSUFFICIENT_SAMPLE_SIZE') {
      push({
        recommendationType: RECOMMENDATION_TYPE.COLLECT_MORE_DATA,
        evidence: diag.evidence,
        expectedObjective: 'Avoid over-fitting decisions to a tiny attributed-lead sample',
        confidence: diag.confidence,
      });
    }
    if (diag.code === 'QUALIFICATION_DROPOFF' || diag.code === 'QUALIFICATION_PIPELINE_STALLED') {
      push({
        recommendationType: RECOMMENDATION_TYPE.INVESTIGATE_QUALIFICATION_WORKFLOW,
        evidence: diag.evidence,
        expectedObjective: 'Restore lead → qualification progression before changing Ads spend',
        confidence: diag.confidence,
      });
    }
    if (diag.code === 'LEAD_QUALITY_MISMATCH') {
      push({
        recommendationType: RECOMMENDATION_TYPE.INSPECT_SERVICE_TARGETING,
        evidence: diag.evidence,
        expectedObjective: 'Reduce residential leakage into commercial acquisition campaigns',
        confidence: diag.confidence,
      });
    }
    if (diag.code === 'ADS_TRAFFIC_WITHOUT_LEADS') {
      push({
        recommendationType: RECOMMENDATION_TYPE.INSPECT_LANDING_PAGE,
        evidence: diag.evidence,
        expectedObjective: 'Recover click → lead conversion / attribution capture',
        confidence: diag.confidence,
      });
    }
    if (diag.code === 'SEARCH_TERM_WASTE_OBSERVED' || diag.code === 'SEARCH_TERM_INTENT_MISMATCH') {
      // Negatives created below from candidates.
    }
    if (diag.code === 'NO_ATTRIBUTED_WON_CUSTOMERS_YET' && (diag.sampleSize?.leads || 0) >= 3) {
      push({
        recommendationType: RECOMMENDATION_TYPE.INVESTIGATE_FOLLOW_UP,
        evidence: diag.evidence,
        expectedObjective: 'Determine whether wins are blocked by sales follow-up vs traffic quality',
        confidence: Math.min(diag.confidence, 0.55),
      });
    }
  }

  for (const candidate of searchTermDiagnosis.negativeKeywordCandidates || []) {
    push({
      recommendationType: RECOMMENDATION_TYPE.ADD_NEGATIVE_KEYWORD,
      evidence: [
        `term=${candidate.term}`,
        `intent=${candidate.intent}`,
        `spend=${candidate.spend}`,
        candidate.reason,
      ],
      expectedObjective: 'Reduce irrelevant paid query spend',
      confidence: 0.75,
      affected: {
        searchTerm: candidate.term,
        campaignId: candidate.campaignId || null,
        campaign: candidate.campaign || null,
      },
      requiresOperatorApproval: true,
    });
  }

  for (const keyword of keywordDiagnosis.keywords || []) {
    if ((keyword.classes || []).includes('HIGH_SPEND_NO_LEAD')) {
      push({
        recommendationType: RECOMMENDATION_TYPE.PAUSE_REVIEW_KEYWORD,
        evidence: [
          `keyword=${keyword.keyword}`,
          `spend=${keyword.spend}`,
          `clicks=${keyword.clicks}`,
          `attributionCoverage=${keyword.attributionCoverage}`,
        ],
        expectedObjective: 'Stop or review keywords burning spend without campaign leads',
        confidence: keyword.attributionCoverage === 'KNOWN_ZERO_AT_CAMPAIGN' ? 0.7 : 0.45,
        affected: {
          keyword: keyword.keyword,
          campaignId: keyword.campaignId,
          matchType: keyword.matchType,
        },
        requiresOperatorApproval: true,
      });
    }
  }

  const campaigns = campaignDiagnosis.campaigns || [];
  const withLeads = campaigns.filter((row) => (row.attributedLeads || 0) > 0);
  const withoutLeadsHighSpend = campaigns.filter((row) => (row.attributedLeads || 0) === 0 && (row.spend || 0) >= 100);
  if (withLeads.length && withoutLeadsHighSpend.length) {
    push({
      recommendationType: RECOMMENDATION_TYPE.SHIFT_CAMPAIGN_BUDGET,
      evidence: [
        `leadCampaigns=${withLeads.map((r) => r.campaignId).join(',')}`,
        `noLeadHighSpend=${withoutLeadsHighSpend.map((r) => r.campaignId).join(',')}`,
      ],
      expectedObjective: 'Reallocate spend toward campaigns with deterministic attributed leads',
      confidence: 0.55,
      affected: {
        fromCampaignIds: withoutLeadsHighSpend.map((r) => r.campaignId),
        toCampaignIds: withLeads.map((r) => r.campaignId),
      },
      requiresOperatorApproval: true,
    });
  }

  if ((campaignDiagnosis.unassignedGoogleLeads || 0) > 0) {
    push({
      recommendationType: RECOMMENDATION_TYPE.IMPROVE_ATTRIBUTION_COVERAGE,
      evidence: [`unassignedGoogleLeads=${campaignDiagnosis.unassignedGoogleLeads}`],
      expectedObjective: 'Capture campaign_id on more walkthrough submissions for campaign ROAS',
      confidence: 0.8,
    });
  }

  const geoOutside = (input.leadQualityDiagnosis?.aggregates?.qualityCounts?.OUTSIDE_GEOGRAPHY) || 0;
  if (geoOutside > 0) {
    push({
      recommendationType: RECOMMENDATION_TYPE.INSPECT_GEOGRAPHIC_TARGETING,
      evidence: [`outsideGeographyLeads=${geoOutside}`],
      expectedObjective: 'Reduce out-of-area paid lead volume',
      confidence: 0.7,
    });
  }

  return {
    spec: SPEC,
    recommendations: out,
    rules: {
      neverMutateGoogleAds: true,
      neverExecuteAutomatically: true,
      requiresOperatorApprovalDefault: true,
    },
  };
}

module.exports = {
  SPEC,
  RECOMMENDATION_TYPE,
  buildPerformanceRecommendations,
};
