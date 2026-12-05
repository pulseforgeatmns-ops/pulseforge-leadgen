'use strict';

/**
 * SPEC-PENNY-GADS-005 Gate 2 — Conversion tracking discrepancy diagnosis (evidence-bound).
 */

const { CONVERSION_TRACKING_STATE } = require('./adapters/googleAdsGate2Evidence');
const { FIELD_STATE } = require('./anchorAttributionCaptureAudit');

const SPEC = 'SPEC-PENNY-GADS-005';

/** Ordered hypotheses from operator diagnostic brief. */
const HYPOTHESIS = Object.freeze({
  CONVERSION_ACTION_NOT_CONFIGURED: 1,
  CONVERSION_ACTION_INACTIVE_UNVERIFIED: 2,
  WRONG_ACTION_CATEGORY: 3,
  GTAG_SUBMIT_EVENT_NOT_FIRING: 4,
  EVENT_WRONG_CONVERSION_ID_LABEL: 5,
  EVENT_BEFORE_OR_WITHOUT_SUCCESSFUL_SUBMISSION: 6,
  SECONDARY_NOT_INCLUDED_IN_METRIC: 7,
  ATTRIBUTION_WINDOW_ISSUE: 8,
  WEBSITE_OK_ADS_REPORTING_PATH_BROKEN: 9,
  UNKNOWN_FROM_EVIDENCE: 10,
});

function asText(value) {
  return value == null ? '' : String(value).trim();
}

function repoWebsiteConversionConfigAudit() {
  return {
    anchorAnalyticsAdsIdEmpty: {
      observed: 'sites/anchor-cleaning/index.html sets ANCHOR_ANALYTICS.ads and formConversion to empty strings while a separate head snippet loads AW-18463870847',
      inference: null,
    },
    sendAdsConversionGuard: {
      observed: 'sendAdsConversion() returns without firing when ads id or label is empty',
      inference: null,
    },
    formSubmitCallsConversion: {
      observed: 'fireCommercialLeadSignals invokes sendAdsConversion(formConversion) on submit success path',
      inference: null,
    },
  };
}

function diagnoseConversionTrackingDiscrepancy(input = {}) {
  const platform = input.platform || {};
  const firstParty = input.firstParty || {};
  const googleLeads = (firstParty.evidence || []).filter(
    (row) => asText(row.leadSource) === 'google_ads'
  ).length;
  const platformConversions = platform.aggregates?.platformConversions;
  const actions = platform.conversionActions || [];
  const enabledActions = actions.filter((row) => asText(row.status).toUpperCase() === 'ENABLED');
  const primaryIncluded = enabledActions.filter(
    (row) => row.includeInConversionsMetric === true || row.primaryForGoal === true
  );
  const websiteGclidOk = input.website?.fields?.find((f) => f.field === 'gclid')?.backendAccept
    === FIELD_STATE.CAPTURED_AND_PERSISTED;

  const observed = {
    platformConversions,
    platformConversionsIsObservedZero: platformConversions === 0
      && platform.aggregates?.zeroVsUnknown === 'ZERO_IS_OBSERVED',
    firstPartyGoogleLeads: googleLeads,
    conversionTrackingState: platform.conversionTrackingState || null,
    conversionActionCount: actions.length,
    enabledConversionActionCount: enabledActions.length,
    primaryOrIncludedInMetricCount: primaryIncluded.length,
    conversionActions: enabledActions.map((row) => ({
      id: row.id,
      name: row.name,
      status: row.status,
      category: row.category,
      type: row.type,
      primaryForGoal: row.primaryForGoal,
      includeInConversionsMetric: row.includeInConversionsMetric,
      recentConversions: row.recentConversions,
      attributionModel: row.attributionModel,
    })),
    quoteLeadConversionAction: platform.quoteLeadConversionAction || null,
    websiteGclidCaptureImplemented: websiteGclidOk,
    repoTagConfig: repoWebsiteConversionConfigAudit(),
  };

  const inferred = [];
  const unknown = [];

  if (!actions.length) {
    inferred.push({
      hypothesis: HYPOTHESIS.CONVERSION_ACTION_NOT_CONFIGURED,
      confidence: 0.85,
      reason: 'No conversion_action rows returned from Google Ads API',
    });
  } else if (!enabledActions.length) {
    inferred.push({
      hypothesis: HYPOTHESIS.CONVERSION_ACTION_INACTIVE_UNVERIFIED,
      confidence: 0.8,
      reason: 'Conversion actions exist but none are ENABLED',
    });
  } else if (platform.conversionTrackingState === CONVERSION_TRACKING_STATE.CONFIGURED_NO_RECENT_CONVERSIONS
    && googleLeads > 0
    && platformConversions === 0) {
    inferred.push({
      hypothesis: HYPOTHESIS.WEBSITE_OK_ADS_REPORTING_PATH_BROKEN,
      confidence: 0.75,
      reason: 'Enabled conversion actions present; platform reports 0 conversions while first-party Google leads exist',
    });
  }

  if (enabledActions.length > 0 && primaryIncluded.length === 0 && platformConversions === 0) {
    inferred.push({
      hypothesis: HYPOTHESIS.SECONDARY_NOT_INCLUDED_IN_METRIC,
      confidence: 0.6,
      reason: 'Enabled actions may not be included in conversions metric',
    });
  }

  const wrongCategory = enabledActions.filter((row) => {
    const cat = asText(row.category).toUpperCase();
    return cat && cat !== 'SUBMIT_LEAD_FORM' && cat !== 'CONTACT' && cat !== 'SIGNUP';
  });
  if (wrongCategory.length === enabledActions.length && enabledActions.length > 0) {
    inferred.push({
      hypothesis: HYPOTHESIS.WRONG_ACTION_CATEGORY,
      confidence: 0.55,
      reason: `Enabled action categories: ${wrongCategory.map((r) => r.category).join(', ')}`,
    });
  }

  const repo = observed.repoTagConfig;
  if (repo.anchorAnalyticsAdsIdEmpty.observed && googleLeads > 0) {
    inferred.push({
      hypothesis: HYPOTHESIS.EVENT_WRONG_CONVERSION_ID_LABEL,
      confidence: 0.82,
      reason: 'Repository walkthrough conversion send_to uses empty ANCHOR_ANALYTICS.ads/formConversion labels',
    });
    inferred.push({
      hypothesis: HYPOTHESIS.GTAG_SUBMIT_EVENT_NOT_FIRING,
      confidence: 0.78,
      reason: 'sendAdsConversion short-circuits when ads id or label missing (no gtag conversion event emitted)',
    });
  }

  if (websiteGclidOk && googleLeads > 0 && platformConversions === 0 && enabledActions.length > 0) {
    inferred.push({
      hypothesis: HYPOTHESIS.ATTRIBUTION_WINDOW_ISSUE,
      confidence: 0.25,
      reason: 'Possible but not evidenced in this read-only run; first-party leads prove click capture elsewhere',
    });
  }

  if (!inferred.length) {
    unknown.push({
      hypothesis: HYPOTHESIS.UNKNOWN_FROM_EVIDENCE,
      reason: 'Insufficient contradictory signals to rank a single root cause',
    });
  }

  inferred.sort((a, b) => b.confidence - a.confidence);

  return {
    spec: SPEC,
    readOnly: true,
    semanticRule: 'platformConversions=0 does not imply zero Google-attributed Anchor leads',
    observed,
    inferred,
    unknown,
    likelyBreakRanked: inferred.slice(0, 3).map((row) => row.hypothesis),
    conversionTrackingHealth: {
      state: platform.conversionTrackingState || 'UNKNOWN',
      platformZeroWithFirstPartyGoogleLeads:
        platformConversions === 0 && googleLeads > 0 ? true : (googleLeads === 0 ? false : null),
    },
  };
}

module.exports = {
  SPEC,
  HYPOTHESIS,
  diagnoseConversionTrackingDiscrepancy,
  repoWebsiteConversionConfigAudit,
};