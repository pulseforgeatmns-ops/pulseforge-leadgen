'use strict';

/**
 * SPEC-PENNY-GADS-007 — Campaign-level performance diagnosis.
 * Leads join only on deterministic campaign_id. Never distribute proportionally.
 */

const { COVERAGE, costPer, rate } = require('./performanceFunnel');

const SPEC = 'SPEC-PENNY-GADS-007';

function asText(value) {
  return value == null ? '' : String(value).trim();
}

function asNumber(value) {
  if (value == null || value === '') return null;
  const n = Number(value);
  return Number.isFinite(n) ? n : null;
}

function roundMoney(value) {
  if (value == null || !Number.isFinite(Number(value))) return null;
  return Math.round(Number(value) * 100) / 100;
}

/**
 * @param {object} input
 * @param {object[]} input.campaigns — platform campaign aggregates
 * @param {object[]} input.attributionRecords — Gate 6 attribution records
 */
function buildCampaignPerformanceDiagnosis(input = {}) {
  const campaigns = Array.isArray(input.campaigns) ? input.campaigns : [];
  const records = Array.isArray(input.attributionRecords) ? input.attributionRecords : [];

  const googleLeads = records.filter((row) => row.googleAttributed);
  const leadsByCampaign = new Map();
  let unassignedGoogleLeads = 0;

  for (const lead of googleLeads) {
    const campaignId = asText(lead.acquisition?.campaignId || lead.campaignId);
    if (!campaignId) {
      unassignedGoogleLeads += 1;
      continue;
    }
    if (!leadsByCampaign.has(campaignId)) leadsByCampaign.set(campaignId, []);
    leadsByCampaign.get(campaignId).push(lead);
  }

  const rows = campaigns.map((campaign) => {
    const campaignId = asText(campaign.externalCampaignId || campaign.campaignId);
    const leads = leadsByCampaign.get(campaignId) || [];
    const qualified = leads.filter((row) => row.lifecycle?.qualified
      || row.opportunity?.linkageStatus === 'LINKED'
      || row.qualification?.status === 'QUALIFIED_BY_OPERATOR').length;
    const won = leads.filter((row) => row.lifecycle?.wonBooked).length;
    let revenueCents = 0;
    let revenueKnown = true;
    let knownZero = 0;
    for (const lead of leads) {
      const status = lead.revenue?.evidenceStatus;
      if (status === 'KNOWN' || status === 'KNOWN_ZERO' || status === 'NOT_APPLICABLE') {
        revenueCents += Number(lead.revenue?.recognizedRevenueCents || 0);
        if (status === 'KNOWN_ZERO' || status === 'NOT_APPLICABLE') knownZero += 1;
      } else if (status === 'UNKNOWN') {
        revenueKnown = false;
      }
    }

    const spend = asNumber(campaign.spend);
    const impressions = asNumber(campaign.impressions);
    const clicks = asNumber(campaign.clicks);
    const attributedLeads = leads.length;
    const revenueDollars = revenueKnown ? revenueCents / 100 : null;
    const cpl = costPer(spend, attributedLeads);
    const cpq = costPer(spend, qualified);
    const cac = costPer(spend, won);
    let roas = { value: null, coverage: COVERAGE.UNKNOWN, status: 'UNKNOWN' };
    if (!revenueKnown) {
      roas = { value: null, coverage: COVERAGE.UNKNOWN, status: 'UNAVAILABLE' };
    } else if (spend != null && spend > 0) {
      roas = {
        value: revenueDollars / spend,
        coverage: revenueDollars === 0 ? COVERAGE.KNOWN_ZERO : COVERAGE.KNOWN,
        status: 'AVAILABLE',
      };
    } else if (spend === 0) {
      roas = { value: null, coverage: COVERAGE.NOT_APPLICABLE, status: 'NOT_APPLICABLE' };
    }

    return {
      campaignId: campaignId || null,
      campaignName: campaign.name || null,
      status: campaign.status || null,
      spend: roundMoney(spend),
      impressions,
      clicks,
      ctr: rate(clicks, impressions).value,
      cpc: costPer(spend, clicks).value,
      platformConversions: campaign.platformConversions ?? null,
      platformConversionValue: campaign.platformConversionValue ?? null,
      attributedLeads,
      qualifiedOpportunities: qualified,
      wonBooked: won,
      revenue: revenueDollars,
      cpl: cpl.value,
      cpq: cpq.value,
      cac: cac.value,
      roas: roas.value,
      roasStatus: roas.status,
      attributionCoverage: campaignId
        ? (attributedLeads > 0 || unassignedGoogleLeads === 0 ? 'DETERMINISTIC' : 'PARTIAL')
        : 'UNKNOWN',
      revenueCoverage: revenueKnown ? 'COMPLETE' : 'PARTIAL_UNKNOWN',
      knownZeroRevenueLeads: knownZero,
    };
  });

  return {
    spec: SPEC,
    kind: 'campaign_performance_diagnosis',
    campaigns: rows,
    unassignedGoogleLeads,
    rules: {
      unknownCampaignAttribution: 'Leads without campaign_id remain UNKNOWN — never distributed proportionally.',
      joinKey: 'campaign_id',
    },
  };
}

module.exports = {
  SPEC,
  buildCampaignPerformanceDiagnosis,
};
