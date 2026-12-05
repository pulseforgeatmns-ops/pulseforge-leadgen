'use strict';

/**
 * SPEC-PENNY-GADS-007 — Keyword performance diagnosis + data-aware classifications.
 */

const { costPer, rate } = require('./performanceFunnel');

const SPEC = 'SPEC-PENNY-GADS-007';

const KEYWORD_CLASS = Object.freeze({
  HIGH_SPEND_NO_LEAD: 'HIGH_SPEND_NO_LEAD',
  HIGH_CLICK_NO_LEAD: 'HIGH_CLICK_NO_LEAD',
  LEAD_GENERATING: 'LEAD_GENERATING',
  LOW_VOLUME: 'LOW_VOLUME',
  NO_TRAFFIC: 'NO_TRAFFIC',
  EXPENSIVE_CLICK: 'EXPENSIVE_CLICK',
  NORMAL: 'NORMAL',
});

function asText(value) {
  return value == null ? '' : String(value).trim();
}

function asNumber(value) {
  if (value == null || value === '') return null;
  const n = Number(value);
  return Number.isFinite(n) ? n : null;
}

function percentile(sorted, p) {
  if (!sorted.length) return null;
  const idx = Math.min(sorted.length - 1, Math.max(0, Math.ceil((p / 100) * sorted.length) - 1));
  return sorted[idx];
}

function buildThresholds(keywords) {
  const spends = keywords.map((row) => asNumber(row.spend) || 0).filter((n) => n > 0).sort((a, b) => a - b);
  const cpcs = keywords
    .map((row) => {
      const spend = asNumber(row.spend);
      const clicks = asNumber(row.clicks);
      if (spend == null || clicks == null || clicks <= 0) return null;
      return spend / clicks;
    })
    .filter((n) => n != null)
    .sort((a, b) => a - b);
  const medianSpend = percentile(spends, 50) || 0;
  const p75Cpc = percentile(cpcs, 75) || 0;
  return {
    highSpendFloor: Math.max(50, medianSpend * 2),
    highClickFloor: 10,
    minClicksForSpendClass: 5,
    expensiveCpcFloor: Math.max(8, p75Cpc),
    lowVolumeMaxClicks: 2,
    lowVolumeMaxSpend: 20,
    explicit: true,
  };
}

function classifyKeyword(row, thresholds, attributedLeads) {
  const impressions = asNumber(row.impressions) || 0;
  const clicks = asNumber(row.clicks) || 0;
  const spend = asNumber(row.spend) || 0;
  const cpc = clicks > 0 ? spend / clicks : null;
  const classes = [];
  const leadsKnown = attributedLeads != null;

  if (impressions === 0 && clicks === 0) {
    classes.push(KEYWORD_CLASS.NO_TRAFFIC);
    return classes;
  }
  if (leadsKnown && attributedLeads > 0) {
    classes.push(KEYWORD_CLASS.LEAD_GENERATING);
  }
  if (
    leadsKnown
    && attributedLeads === 0
    && spend >= thresholds.highSpendFloor
    && clicks >= thresholds.minClicksForSpendClass
  ) {
    classes.push(KEYWORD_CLASS.HIGH_SPEND_NO_LEAD);
  }
  if (leadsKnown && attributedLeads === 0 && clicks >= thresholds.highClickFloor) {
    classes.push(KEYWORD_CLASS.HIGH_CLICK_NO_LEAD);
  }
  if (
    impressions > 0
    && clicks <= thresholds.lowVolumeMaxClicks
    && spend < thresholds.lowVolumeMaxSpend
    && (!leadsKnown || attributedLeads === 0)
  ) {
    classes.push(KEYWORD_CLASS.LOW_VOLUME);
  }
  if (
    cpc != null
    && cpc >= thresholds.expensiveCpcFloor
    && clicks >= 3
  ) {
    classes.push(KEYWORD_CLASS.EXPENSIVE_CLICK);
  }
  if (!classes.length) classes.push(KEYWORD_CLASS.NORMAL);
  return classes;
}

/**
 * Keyword → first-party lead join is only possible when campaign_id matches AND
 * no keyword-level identifier exists on the lead (typical). Campaign-level lead
 * counts are exposed as campaignAttributedLeads, not claimed as keyword-exact.
 */
function buildKeywordPerformanceDiagnosis(input = {}) {
  const keywords = Array.isArray(input.keywords) ? input.keywords : [];
  const attributionRecords = Array.isArray(input.attributionRecords) ? input.attributionRecords : [];
  const googleLeads = attributionRecords.filter((row) => row.googleAttributed);
  const leadsByCampaign = new Map();
  for (const lead of googleLeads) {
    const campaignId = asText(lead.acquisition?.campaignId || lead.campaignId);
    if (!campaignId) continue;
    leadsByCampaign.set(campaignId, (leadsByCampaign.get(campaignId) || 0) + 1);
  }

  const thresholds = buildThresholds(keywords);
  const rows = keywords.map((keyword) => {
    const campaignId = asText(keyword.campaignId);
    const campaignAttributedLeads = campaignId ? (leadsByCampaign.get(campaignId) || 0) : null;
    // Without keyword-level first-party identity, keyword attributed leads stay UNKNOWN
    // unless campaign has zero Google leads (then known-zero for that campaign's keywords).
    let attributedLeads = null;
    let attributionCoverage = 'UNKNOWN';
    if (!campaignId) {
      attributedLeads = null;
      attributionCoverage = 'UNKNOWN';
    } else if (campaignAttributedLeads === 0) {
      attributedLeads = 0;
      attributionCoverage = 'KNOWN_ZERO_AT_CAMPAIGN';
    } else {
      attributedLeads = null;
      attributionCoverage = 'UNKNOWN_KEYWORD_LEVEL';
    }

    const spend = asNumber(keyword.spend);
    const clicks = asNumber(keyword.clicks);
    const impressions = asNumber(keyword.impressions);
    const classes = classifyKeyword(keyword, thresholds, attributedLeads);

    return {
      campaignId: campaignId || null,
      campaignName: keyword.campaignName || null,
      adGroupName: keyword.adGroupName || null,
      keyword: keyword.text || null,
      matchType: keyword.matchType || null,
      status: keyword.campaignStatus || null,
      impressions,
      clicks,
      spend,
      ctr: rate(clicks, impressions).value,
      cpc: costPer(spend, clicks).value,
      platformConversions: keyword.platformConversions ?? null,
      attributedLeads,
      campaignAttributedLeads,
      attributionCoverage,
      qualifiedOpportunities: null,
      wonCustomers: null,
      revenue: null,
      classes: [...new Set(classes)],
      qualityScore: keyword.qualityScore ?? null,
    };
  });

  return {
    spec: SPEC,
    kind: 'keyword_performance_diagnosis',
    thresholds,
    keywords: rows,
    rules: {
      keywordLeadJoin: 'Keyword-level first-party lead identity is not durable; campaign-zero implies known-zero keyword leads. Otherwise UNKNOWN.',
      classificationRequiresVolume: true,
    },
  };
}

module.exports = {
  SPEC,
  KEYWORD_CLASS,
  buildThresholds,
  classifyKeyword,
  buildKeywordPerformanceDiagnosis,
};
