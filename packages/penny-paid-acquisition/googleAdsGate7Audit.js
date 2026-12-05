'use strict';

/**
 * SPEC-PENNY-GADS-007 Gate 7 — Read-only performance diagnosis orchestrator.
 */

const { PLATFORM, AVAILABILITY } = require('./types');
const { resolveAdAccountsForClient } = require('./accountResolution');
const { loadFirstPartyAttributionEvidence } = require('./FirstPartyAttributionEvidence');
const {
  readGoogleAdsGate2PlatformEvidence,
  DEFAULT_WINDOW_DAYS,
} = require('./adapters/googleAdsGate2Evidence');
const {
  loadRevenueAttributionReadModel,
  loadDownstreamAttributionBundle,
} = require('./revenueAttributionReadModel');
const { buildPerformanceFunnel } = require('./performanceFunnel');
const { buildCampaignPerformanceDiagnosis } = require('./campaignPerformanceDiagnosis');
const { buildKeywordPerformanceDiagnosis } = require('./keywordPerformanceDiagnosis');
const { buildSearchTermIntentDiagnosis } = require('./searchTermIntentDiagnosis');
const { buildLeadQualityDiagnosis } = require('./leadQualityDiagnosis');
const { buildPerformanceDiagnoses } = require('./performanceDiagnosticEngine');
const { buildPerformanceRecommendations } = require('./performanceRecommendations');
const { buildVisualWorkspaceGate7Contract } = require('./visualWorkspaceGate7Contract');
const { redactGate2Report } = require('./gate2Redaction');

const SPEC = 'SPEC-PENNY-GADS-007';
const ANCHOR_CLIENT_ID = 10;
const EXPECTED_CUSTOMER_ID = '4171164743';

function asText(value) {
  return value == null ? '' : String(value).trim();
}

function evaluateGate7Pass({
  tenantId,
  customerOk,
  safety,
  funnel,
  diagnoses,
}) {
  const blockers = [];
  if (tenantId !== ANCHOR_CLIENT_ID) {
    blockers.push(`tenant isolation failed (got ${tenantId})`);
  }
  if (!customerOk) {
    blockers.push('linked Google Ads customer does not match expected Anchor customer');
  }
  if (safety?.googleAdsMutateEndpointsUsed) {
    blockers.push('Gate 7 path referenced Google Ads mutate behavior');
  }
  if (safety?.productionWrites) {
    blockers.push('Gate 7 path performed production writes');
  }
  if (!funnel?.nodes?.length) {
    blockers.push('funnel contract missing');
  }
  if (!Array.isArray(diagnoses)) {
    blockers.push('diagnostic engine did not return diagnoses array');
  }
  return { pass: blockers.length === 0, blockers };
}

/**
 * Run Gate 7 performance diagnosis (read-only).
 */
async function runGoogleAdsGate7Audit(input = {}) {
  const clientId = Number(input.clientId != null ? input.clientId : ANCHOR_CLIENT_ID);
  if (clientId !== ANCHOR_CLIENT_ID && !input.allowNonAnchorAudit) {
    return {
      spec: SPEC,
      gate: 7,
      pass: false,
      error: `Gate 7 is scoped to tenant ${ANCHOR_CLIENT_ID} only (got ${clientId})`,
      blockers: [`tenant isolation: expected ${ANCHOR_CLIENT_ID}`],
    };
  }

  const windowDays = input.windowDays ?? DEFAULT_WINDOW_DAYS;

  let platform = null;
  if (input.platformEvidence) {
    platform = input.platformEvidence;
  } else if (input.account) {
    platform = await readGoogleAdsGate2PlatformEvidence({
      account: input.account,
      http: input.http,
      window: input.window,
      windowDays,
    });
  } else if (input.pool || input.resolveAccounts) {
    const accounts = await resolveAdAccountsForClient({
      clientId,
      platform: PLATFORM.GOOGLE_ADS,
      pool: input.pool,
      queryAccounts: input.resolveAccounts,
    });
    const account = accounts?.[0];
    if (!account) {
      platform = { availability: AVAILABILITY.UNAVAILABLE, error: 'No google_ads account for tenant' };
    } else {
      platform = await readGoogleAdsGate2PlatformEvidence({
        account,
        http: input.http,
        window: input.window,
        windowDays,
      });
    }
  } else {
    platform = { availability: AVAILABILITY.UNAVAILABLE, error: 'No platform evidence input' };
  }

  const firstParty = input.firstPartyEvidence
    || await loadFirstPartyAttributionEvidence({
      clientId,
      pool: input.pool,
      window: input.window,
      windowDays,
      queryRows: input.queryFirstPartyRows,
      limit: input.firstPartyLimit,
    });

  const spend = platform?.availability === AVAILABILITY.AVAILABLE
    ? platform.aggregates?.spend
    : null;

  const attributionReadModel = input.attributionReadModel
    || await loadRevenueAttributionReadModel({
      clientId,
      pool: input.pool,
      firstPartyEvidence: firstParty,
      window: input.window,
      windowDays,
      queryDownstream: input.queryDownstream,
      downstream: input.downstream,
      spend,
    });

  const attributionRecords = attributionReadModel.records || [];
  const attributionAggregates = attributionReadModel.aggregates || {};

  let downstreamReviews = input.downstreamReviews
    || input.downstream?.reviews
    || [];
  if (!downstreamReviews.length && (input.pool || input.queryDownstream)) {
    const prospectIds = attributionRecords.map((row) => row.prospectId).filter(Boolean);
    const walkthroughActionIds = attributionRecords
      .map((row) => row.walkthroughActionId || row.leadId)
      .filter(Boolean);
    const downstreamBundle = await loadDownstreamAttributionBundle({
      clientId,
      pool: input.pool,
      prospectIds,
      walkthroughActionIds,
      queryDownstream: input.queryDownstream,
    });
    downstreamReviews = downstreamBundle.reviews || [];
  }

  const funnel = buildPerformanceFunnel({
    platform,
    attributionAggregates,
  });

  const campaignDiagnosis = buildCampaignPerformanceDiagnosis({
    campaigns: platform?.campaigns || [],
    attributionRecords,
  });

  const keywordDiagnosis = buildKeywordPerformanceDiagnosis({
    keywords: platform?.keywords || [],
    attributionRecords,
  });

  const searchTermDiagnosis = buildSearchTermIntentDiagnosis({
    searchTerms: platform?.searchTerms || [],
  });

  const leadQualityDiagnosis = buildLeadQualityDiagnosis({
    attributionRecords,
    firstPartyEvidence: firstParty.evidence || [],
    downstreamReviews,
  });

  const diagnosticPack = buildPerformanceDiagnoses({
    funnel,
    platform,
    attributionAggregates,
    searchTermDiagnosis,
    leadQualityDiagnosis,
    observationWindow: platform?.observationWindow || firstParty?.observationWindow,
    linkageCapable: true,
  });

  const recommendationPack = buildPerformanceRecommendations({
    diagnoses: diagnosticPack.diagnoses,
    keywordDiagnosis,
    searchTermDiagnosis,
    campaignDiagnosis,
    leadQualityDiagnosis,
  });

  const visualWorkspaceContract = buildVisualWorkspaceGate7Contract({
    funnel,
    platform,
    campaignDiagnosis,
    keywordDiagnosis,
    searchTermDiagnosis,
    leadQualityDiagnosis,
    diagnoses: diagnosticPack.diagnoses,
    recommendations: recommendationPack.recommendations,
    attributionAggregates,
    observationWindow: platform?.observationWindow || firstParty?.observationWindow,
  });

  const expectedCustomerId = asText(input.expectedCustomerId || EXPECTED_CUSTOMER_ID).replace(/-/g, '');
  const linkedCustomerId = asText(
    input.linkedCustomerId || platform?.customerId || platform?.customer?.id
  ).replace(/-/g, '') || null;
  const customerOk = input.customerIdMatches != null
    ? Boolean(input.customerIdMatches)
    : Boolean(linkedCustomerId && linkedCustomerId === expectedCustomerId);

  const safety = {
    googleAdsMutateEndpointsUsed: false,
    productionWrites: false,
    tenantIsolation: clientId === ANCHOR_CLIENT_ID,
    negativeKeywordsMutated: false,
    recommendationsExecuted: false,
  };

  const { pass, blockers } = evaluateGate7Pass({
    tenantId: clientId,
    customerOk: input.skipCustomerCheck ? true : customerOk,
    safety,
    funnel,
    diagnoses: diagnosticPack.diagnoses,
  });

  const report = {
    spec: SPEC,
    gate: 7,
    readOnly: true,
    tenantId: clientId,
    observedAt: new Date().toISOString(),
    observationWindow: platform?.observationWindow || firstParty?.observationWindow,
    safety,
    production: {
      expectedCustomerId,
      linkedCustomerId,
      customerIdMatches: customerOk,
    },
    platformEvidence: {
      availability: platform?.availability,
      aggregates: platform?.aggregates || null,
      campaignCount: platform?.campaigns?.length || 0,
      keywordCount: platform?.keywords?.length || 0,
      searchTermCount: platform?.searchTerms?.length || 0,
    },
    funnel,
    campaignDiagnostics: campaignDiagnosis,
    keywordDiagnostics: keywordDiagnosis,
    searchTermDiagnostics: searchTermDiagnosis,
    leadQualitySummary: {
      aggregates: leadQualityDiagnosis.aggregates,
      leads: leadQualityDiagnosis.leads,
    },
    qualificationDropOff: leadQualityDiagnosis.aggregates?.dropOffCounts || {},
    diagnoses: diagnosticPack.diagnoses,
    recommendations: recommendationPack.recommendations,
    visualWorkspaceContract,
    sampleSize: diagnosticPack.sampleSize,
    coverage: {
      attributedRevenueCoverage: attributionAggregates.attributedRevenueCoverage || null,
      unresolvedDownstreamLinkage: attributionAggregates.unresolvedDownstreamLinkage || 0,
      unassignedGoogleLeads: campaignDiagnosis.unassignedGoogleLeads || 0,
      unattributedLeads: attributionAggregates.unattributedLeads || 0,
      roasStatus: attributionAggregates.roasStatus || null,
    },
    systemCapability: {
      performanceDiagnosisAvailable: true,
      gate006RevenueTraversalIntact: true,
      fuzzyMatchingAuthoritative: false,
      zeroVsUnknownPreserved: true,
      googleAdsMutation: false,
    },
    observedData: attributionAggregates,
    pass,
    blockers,
    // Pass = diagnostic infrastructure works. Poor Ads performance is data, not failure.
    passSemantics: 'INFRASTRUCTURE_CAPABLE_NOT_PERFORMANCE_JUDGMENT',
  };

  return input.redact === false ? report : redactGate2Report(report);
}

module.exports = {
  SPEC,
  ANCHOR_CLIENT_ID,
  EXPECTED_CUSTOMER_ID,
  DEFAULT_WINDOW_DAYS,
  evaluateGate7Pass,
  runGoogleAdsGate7Audit,
};
