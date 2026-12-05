'use strict';

/**
 * SPEC-PENNY-GADS-005 Gate 2 — Compact operator summary (read-only).
 */

const { DEFAULT_WINDOW_DAYS } = require('./adapters/googleAdsGate2Evidence');
const { DIAGNOSIS } = require('./googleAdsGate2Audit');
const { buildProductionGate2Verdict } = require('./gate2ProductionVerdict');
const { classifySearchTermTrafficQuality } = require('./gate2SearchTermTrafficQuality');
const { diagnoseConversionTrackingDiscrepancy } = require('./gate2ConversionTrackingDiagnosis');
const {
  summarizeLeadReconciliation,
  buildAttributionPipelineHops,
  loadDownstreamLinkageSummary,
} = require('./gate2FirstPartyReconciliation');
const { buildVisualWorkspaceGate2Contract } = require('./visualWorkspaceGate2Contract');
const { windowBounds } = require('./FirstPartyAttributionEvidence');

const SPEC = 'SPEC-PENNY-GADS-005';

function roundMoney(value) {
  if (value == null || !Number.isFinite(Number(value))) return null;
  return Math.round(Number(value) * 100) / 100;
}

function summarizeDailyTrend(dailyTimeSeries = []) {
  const byDate = new Map();
  for (const row of dailyTimeSeries || []) {
    const date = row.date;
    if (!date) continue;
    const existing = byDate.get(date) || { date, spend: 0, clicks: 0, platformConversions: 0, hasConversionRead: true };
    existing.spend = roundMoney((existing.spend || 0) + (row.spend || 0));
    existing.clicks += row.clicks || 0;
    if (row.platformConversions != null) {
      existing.platformConversions += row.platformConversions;
    } else {
      existing.hasConversionRead = false;
    }
    byDate.set(date, existing);
  }
  const series = [...byDate.values()].sort((a, b) => a.date.localeCompare(b.date));
  const daysWithSpend = series.filter((row) => (row.spend || 0) > 0).length;
  const daysWithClicks = series.filter((row) => (row.clicks || 0) > 0).length;
  const totalSpend = roundMoney(series.reduce((sum, row) => sum + (row.spend || 0), 0));
  const totalClicks = series.reduce((sum, row) => sum + (row.clicks || 0), 0);
  const totalConv = series.every((row) => row.hasConversionRead !== false)
    ? series.reduce((sum, row) => sum + (row.platformConversions || 0), 0)
    : null;

  return {
    dayCount: series.length,
    daysWithSpend,
    daysWithClicks,
    totals: { spend: totalSpend, clicks: totalClicks, platformConversions: totalConv },
    series,
  };
}

function diagnosesPlainLanguage(diagnoses = []) {
  const labels = {
    [DIAGNOSIS.ADS_TRAFFIC_WITH_ATTRIBUTED_LEADS]: 'Paid traffic with first-party Google-attributed leads in Pulseforge',
    [DIAGNOSIS.ADS_TRAFFIC_WITH_TRACKING_FAILURE]: 'Google Ads reports zero platform conversions while first-party Google leads exist',
    [DIAGNOSIS.DOWNSTREAM_REVENUE_LINKAGE_MISSING]: 'Lead attribution exists but revenue/ROAS linkage is incomplete',
    [DIAGNOSIS.CONVERSION_ACTION_MISCONFIGURED]: 'Conversion action configuration incomplete or inactive',
    [DIAGNOSIS.WEBSITE_ATTRIBUTION_CAPTURE_MISSING]: 'Website attribution capture not verified end-to-end',
    [DIAGNOSIS.ADS_TRAFFIC_WITH_BROKEN_ATTRIBUTION]: 'Clicks present but walkthrough leads not classified as Google',
    [DIAGNOSIS.ADS_TRAFFIC_NO_OBSERVED_LEADS]: 'No walkthrough leads in observation window',
    [DIAGNOSIS.HEALTHY_ATTRIBUTION_CHAIN]: 'Attribution chain nominal',
  };
  return (diagnoses || []).map((row) => ({
    code: row.code,
    plainLanguage: labels[row.code] || row.evidence || row.code,
    confidence: row.confidence,
    boundary: row.boundary,
    recommendedNextRepair: row.recommendedNextRepair || null,
  }));
}

/**
 * @param {object} fullReport — output of runGoogleAdsGate2Audit + production wrapper fields
 * @param {object} [opts]
 * @param {import('pg').Pool} [opts.pool] — optional read-only downstream enrichment
 */
async function buildGate2OperatorSummary(fullReport, opts = {}) {
  const platform = fullReport.platformEvidence || {};
  const production = fullReport.production || {};
  const verdict = buildProductionGate2Verdict(fullReport, production);
  const reconciliation = fullReport.firstPartyLeads?.reconciliation || [];
  const leadSummary = summarizeLeadReconciliation(reconciliation);

  let downstreamSummary = null;
  const window = fullReport.observationWindow || platform.observationWindow;
  if (opts.pool && window?.start && window?.end && fullReport.tenantId) {
    const { startAt, endAt } = windowBounds(window, opts.windowDays || DEFAULT_WINDOW_DAYS);
    downstreamSummary = await loadDownstreamLinkageSummary({
      pool: opts.pool,
      clientId: fullReport.tenantId,
      startAt,
      endAt,
    });
  }

  const attributionPipeline = buildAttributionPipelineHops({
    platform,
    website: fullReport.websiteAttribution,
    firstParty: fullReport.firstPartyLeads,
    pulseforge: fullReport.pulseforgeLinkage,
    downstreamSummary,
  });

  const trafficQuality = classifySearchTermTrafficQuality(platform.searchTerms || []);
  const conversionDiagnosis = diagnoseConversionTrackingDiscrepancy({
    platform,
    firstParty: fullReport.firstPartyLeads,
    website: fullReport.websiteAttribution,
  });

  const agg = platform.aggregates || {};
  const visualWorkspaceContract = buildVisualWorkspaceGate2Contract({
    platform,
    firstParty: fullReport.firstPartyLeads,
    economics: fullReport.campaignLeadEconomics,
    pulseforge: fullReport.pulseforgeLinkage,
    gapMap: fullReport.attributionGapMap,
    observationWindow: window,
    trafficQuality,
    conversionDiagnosis,
    leadSummary,
    downstreamSummary,
    attributionPipeline,
  });

  return {
    spec: SPEC,
    gate: 2,
    mode: 'operator_summary',
    readOnly: true,
    observedAt: fullReport.observedAt,
    releaseRuntimeIdentity: {
      spec: SPEC,
      gate: 2,
      tenantId: fullReport.tenantId,
      googleAdsCustomerId: production.linkedCustomerId || null,
      expectedCustomerId: production.expectedCustomerId || null,
      apiVersion: platform.apiVersion || null,
      provenance: platform.provenance || null,
    },
    observationWindow: window,
    customerIdMatch: {
      expected: production.expectedCustomerId || null,
      linked: production.linkedCustomerId || null,
      matches: production.customerIdMatches ?? null,
    },
    verdict,
    pass: verdict.pass,
    blockers: verdict.blockers,
    executionStatus: verdict.executionStatus,
    attributionStatus: verdict.attributionStatus,
    platform: {
      availability: platform.availability,
      aggregates: agg,
      aggregatesByStatus: platform.aggregatesByStatus || null,
      campaigns: platform.campaigns || [],
      dailyTrend: summarizeDailyTrend(platform.dailyTimeSeries),
      platformConversions: agg.platformConversions,
      zeroVsUnknown: agg.zeroVsUnknown || null,
      conversionActions: (platform.conversionActions || []).map((row) => ({
        id: row.id,
        name: row.name,
        status: row.status,
        category: row.category,
        type: row.type,
        primaryForGoal: row.primaryForGoal,
        includeInConversionsMetric: row.includeInConversionsMetric,
        recentConversions: row.recentConversions,
        attributionModel: row.attributionModel,
        conversionMetricsReadStatus: row.conversionMetricsReadStatus,
      })),
      conversionTrackingState: platform.conversionTrackingState,
    },
    pulseforgeAttributedLeads: {
      ...leadSummary,
      reconciliationSample: reconciliation.slice(0, 25),
      downstream: downstreamSummary,
    },
    attributionPipeline,
    conversionTrackingDiagnosis: conversionDiagnosis,
    trafficQuality: {
      totals: trafficQuality.totals,
      categories: trafficQuality.categories,
      topWastedSpendTerms: trafficQuality.topWastedSpendTerms,
      proposedNegativeCandidatesReadOnly: trafficQuality.proposedNegativeCandidatesReadOnly,
      temporalResolution: trafficQuality.temporalResolution,
      note: trafficQuality.note,
      rowsOmittedFromSummary: trafficQuality.rowsOmittedFromSummary,
    },
    diagnoses: {
      machineReadable: (fullReport.diagnoses || []).map((row) => row.code),
      plainLanguage: diagnosesPlainLanguage(fullReport.diagnoses),
    },
    pennyDiagnosticSummary: fullReport.pennyDiagnosticSummary || null,
    visualWorkspaceContract,
    safety: fullReport.safety || null,
  };
}

module.exports = {
  SPEC,
  buildGate2OperatorSummary,
  summarizeDailyTrend,
};