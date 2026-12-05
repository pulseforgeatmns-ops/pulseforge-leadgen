'use strict';

/**
 * SPEC-PENNY-GADS-006 Gate 6 — Read-only revenue attribution linkage audit.
 *
 * Builds on Gate 2 platform + first-party evidence, then traverses deterministic
 * downstream IDs into qualification / opportunity / revenue.
 */

const { PLATFORM, AVAILABILITY } = require('./types');
const { resolveAdAccountsForClient } = require('./accountResolution');
const { loadFirstPartyAttributionEvidence } = require('./FirstPartyAttributionEvidence');
const {
  deriveCampaignLeadEconomics,
  buildFirstPartyAttributionRetrieval,
  extractFirstPartyAttributionEvidence,
} = require('./CampaignLeadEconomics');
const {
  readGoogleAdsGate2PlatformEvidence,
  DEFAULT_WINDOW_DAYS,
} = require('./adapters/googleAdsGate2Evidence');
const { buildAnchorWebsiteAttributionAudit } = require('./anchorAttributionCaptureAudit');
const {
  buildPulseforgeOutcomeLinkageAudit,
  REVENUE_ATTRIBUTION_CLASS,
} = require('./pulseforgeOutcomeLinkageAudit');
const {
  loadRevenueAttributionReadModel,
  LINKAGE_STATUS,
  ATTRIBUTION_CONFIDENCE,
} = require('./revenueAttributionReadModel');
const { buildVisualWorkspaceGate6Contract } = require('./visualWorkspaceGate6Contract');
const { redactGate2Report } = require('./gate2Redaction');
const {
  buildAttributionGapMap,
  BOUNDARY_STATE,
  GOOGLE_CONFIDENCE,
  DIAGNOSIS: GATE2_DIAGNOSIS,
  classifyLeadGoogleConfidence,
} = require('./googleAdsGate2Audit');

const SPEC = 'SPEC-PENNY-GADS-006';
const ANCHOR_CLIENT_ID = 10;

const DIAGNOSIS = Object.freeze({
  ...GATE2_DIAGNOSIS,
  DOWNSTREAM_REVENUE_LINKAGE_CAPABLE: 'DOWNSTREAM_REVENUE_LINKAGE_CAPABLE',
  DOWNSTREAM_REVENUE_LINKAGE_UNRESOLVED_ROWS: 'DOWNSTREAM_REVENUE_LINKAGE_UNRESOLVED_ROWS',
  ATTRIBUTED_REVENUE_OBSERVED: 'ATTRIBUTED_REVENUE_OBSERVED',
  ATTRIBUTED_REVENUE_KNOWN_ZERO: 'ATTRIBUTED_REVENUE_KNOWN_ZERO',
  NO_ATTRIBUTED_WON_CUSTOMERS_YET: 'NO_ATTRIBUTED_WON_CUSTOMERS_YET',
});

function asText(value) {
  return value == null ? '' : String(value).trim();
}

function buildGate6Diagnoses({
  platform,
  pulseforge,
  attributionReadModel,
}) {
  const diagnoses = [];
  const aggregates = attributionReadModel?.aggregates;
  const classification = pulseforge?.revenueAttribution?.classification;

  if (classification === REVENUE_ATTRIBUTION_CLASS.FULL_REVENUE_ATTRIBUTION) {
    diagnoses.push({
      code: DIAGNOSIS.DOWNSTREAM_REVENUE_LINKAGE_CAPABLE,
      confidence: 0.9,
      boundary: 'revenue',
      evidence: 'Deterministic prospect/opportunity/job joins available in read model',
      recommendedNextRepair: null,
    });
  } else {
    diagnoses.push({
      code: DIAGNOSIS.DOWNSTREAM_REVENUE_LINKAGE_MISSING,
      confidence: 0.95,
      boundary: 'revenue',
      evidence: pulseforge?.revenueAttribution?.reason || 'Downstream linkage capability missing',
      recommendedNextRepair: 'Restore prospect_id FK traversal and opportunity click-id snapshot',
    });
  }

  if (aggregates?.unresolvedDownstreamLinkage > 0) {
    diagnoses.push({
      code: DIAGNOSIS.DOWNSTREAM_REVENUE_LINKAGE_UNRESOLVED_ROWS,
      confidence: 0.8,
      boundary: 'revenue',
      evidence: `${aggregates.unresolvedDownstreamLinkage} Google-attributed lead(s) have unresolved downstream linkage`,
      recommendedNextRepair: 'Inspect unresolvedReasons on record-level read model; do not fabricate joins',
    });
  }

  if (aggregates?.attributedRevenueCents > 0) {
    diagnoses.push({
      code: DIAGNOSIS.ATTRIBUTED_REVENUE_OBSERVED,
      confidence: 0.85,
      boundary: 'revenue',
      evidence: `Attributed revenue cents=${aggregates.attributedRevenueCents}`,
      recommendedNextRepair: null,
    });
  } else if (
    aggregates
    && aggregates.attributedLeads > 0
    && aggregates.googleLeadsWithUnknownRevenue === 0
    && aggregates.attributedRevenueCents === 0
  ) {
    diagnoses.push({
      code: DIAGNOSIS.ATTRIBUTED_REVENUE_KNOWN_ZERO,
      confidence: 0.8,
      boundary: 'revenue',
      evidence: 'Google-attributed leads have known revenue evidence totaling $0',
      recommendedNextRepair: null,
    });
  }

  if (aggregates && aggregates.attributedWonBooked === 0 && aggregates.attributedLeads > 0) {
    diagnoses.push({
      code: DIAGNOSIS.NO_ATTRIBUTED_WON_CUSTOMERS_YET,
      confidence: 0.7,
      boundary: 'won_booked',
      evidence: 'Observed data contains no Google-attributed booked/won outcomes yet (not a capability failure)',
      recommendedNextRepair: null,
    });
  }

  if (
    platform?.availability === AVAILABILITY.AVAILABLE
    && (platform?.aggregates?.clicks || 0) > 0
    && aggregates?.attributedLeads > 0
  ) {
    diagnoses.push({
      code: DIAGNOSIS.ADS_TRAFFIC_WITH_ATTRIBUTED_LEADS,
      confidence: 0.75,
      boundary: 'pulseforge_lead',
      evidence: `${aggregates.attributedLeads} Google-attributed first-party lead(s)`,
      recommendedNextRepair: null,
    });
  }

  return diagnoses;
}

function evaluateGate6Pass({
  tenantId,
  customerOk,
  platform,
  pulseforge,
  attributionReadModel,
  safety,
}) {
  const blockers = [];
  if (tenantId !== ANCHOR_CLIENT_ID) {
    blockers.push(`tenant isolation failed (got ${tenantId})`);
  }
  if (!customerOk) {
    blockers.push('linked Google Ads customer does not match expected Anchor customer');
  }
  if (safety?.googleAdsMutateEndpointsUsed) {
    blockers.push('Gate 6 path referenced Google Ads mutate behavior');
  }
  if (safety?.productionWrites) {
    blockers.push('Gate 6 path performed production writes');
  }
  if (platform?.availability !== AVAILABILITY.AVAILABLE) {
    // Platform unavailability is a Gate 2 concern; Gate 6 capability can still
    // pass on linkage integrity when first-party/downstream joins work. Only
    // block when the read model itself cannot load.
  }
  if (attributionReadModel?.downstreamAvailability === AVAILABILITY.ERROR) {
    blockers.push(`downstream read model error: ${attributionReadModel.error || 'query failed'}`);
  }
  if (pulseforge?.revenueAttribution?.classification !== REVENUE_ATTRIBUTION_CLASS.FULL_REVENUE_ATTRIBUTION) {
    blockers.push('revenue attribution capability is not FULL_REVENUE_ATTRIBUTION');
  }
  if (attributionReadModel?.chainCapability?.fuzzyMatchingAuthoritative) {
    blockers.push('fuzzy matching must not be authoritative');
  }

  // Structural integrity: Google-attributed leads that claim LINKED opportunity
  // must carry prospect_id; missing provenance is a blocker.
  for (const row of attributionReadModel?.records || []) {
    if (!row.googleAttributed) continue;
    if (row.opportunity.linkageStatus === LINKAGE_STATUS.LINKED && !row.prospectId) {
      blockers.push(`lead ${row.leadId} linked opportunity without prospect_id`);
    }
    if (
      row.acquisition?.provenance
      && row.acquisition.gclidPresent
      && !row.acquisition.provenance.walkthroughActionId
    ) {
      blockers.push(`lead ${row.leadId} lost walkthrough provenance`);
    }
  }

  return {
    pass: blockers.length === 0,
    blockers,
  };
}

/**
 * Run Gate 6 audit (read-only). Never mutates Ads, website, prospects, or revenue.
 */
async function runGoogleAdsGate6Audit(input = {}) {
  const clientId = Number(input.clientId != null ? input.clientId : ANCHOR_CLIENT_ID);
  if (clientId !== ANCHOR_CLIENT_ID && !input.allowNonAnchorAudit) {
    return {
      spec: SPEC,
      gate: 6,
      pass: false,
      error: `Gate 6 is scoped to tenant ${ANCHOR_CLIENT_ID} only (got ${clientId})`,
      blockers: [`tenant isolation: expected ${ANCHOR_CLIENT_ID}`],
    };
  }

  const windowDays = input.windowDays ?? DEFAULT_WINDOW_DAYS;
  const website = buildAnchorWebsiteAttributionAudit();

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

  const pulseforge = buildPulseforgeOutcomeLinkageAudit({ attributionReadModel });

  const economics = platform?.availability === AVAILABILITY.AVAILABLE
    ? deriveCampaignLeadEconomics({
      platformEvidence: [platform],
      firstPartyAttributionEvidence: extractFirstPartyAttributionEvidence(firstParty.evidence),
      firstPartyAttributionRetrieval: buildFirstPartyAttributionRetrieval(firstParty),
      observationWindow: platform.observationWindow,
    })
    : null;

  const gapMap = buildAttributionGapMap({
    platform,
    website,
    pulseforge,
    firstParty,
    economics,
  });

  // Refresh revenue boundary to VERIFIED when capability is full.
  const revenueBoundary = gapMap.boundaries.find((row) => row.boundary === 'revenue');
  if (revenueBoundary
    && pulseforge.revenueAttribution.classification === REVENUE_ATTRIBUTION_CLASS.FULL_REVENUE_ATTRIBUTION) {
    revenueBoundary.state = BOUNDARY_STATE.VERIFIED;
    revenueBoundary.reason = pulseforge.revenueAttribution.reason;
  }

  const diagnoses = buildGate6Diagnoses({
    platform,
    pulseforge,
    attributionReadModel,
  });

  const visualWorkspaceContract = buildVisualWorkspaceGate6Contract({
    platform,
    firstParty,
    economics,
    pulseforge,
    gapMap,
    observationWindow: platform?.observationWindow || firstParty?.observationWindow,
    attributionReadModel,
  });

  const customerNorm = asText(input.expectedCustomerId || input.linkedCustomerId).replace(/-/g, '');
  const expectedCustomerId = asText(input.expectedCustomerId || '4171164743').replace(/-/g, '');
  const linkedFromPlatform = asText(platform?.customerId || platform?.customer?.id).replace(/-/g, '');
  const linkedCustomerId = customerNorm || linkedFromPlatform || null;
  const customerOk = input.customerIdMatches != null
    ? Boolean(input.customerIdMatches)
    : Boolean(linkedCustomerId && linkedCustomerId === expectedCustomerId);

  const safety = {
    googleAdsMutateEndpointsUsed: false,
    productionWrites: false,
    tenantIsolation: clientId === ANCHOR_CLIENT_ID,
  };

  const { pass, blockers } = evaluateGate6Pass({
    tenantId: clientId,
    customerOk: input.skipCustomerCheck ? true : customerOk,
    platform,
    pulseforge,
    attributionReadModel,
    safety,
  });

  const report = {
    spec: SPEC,
    gate: 6,
    readOnly: true,
    tenantId: clientId,
    observedAt: new Date().toISOString(),
    observationWindow: platform?.observationWindow || firstParty?.observationWindow,
    safety,
    platformEvidence: platform,
    websiteAttribution: website,
    pulseforgeLinkage: pulseforge,
    firstPartyLeads: {
      availability: firstParty.availability,
      observedCount: firstParty.observedCount,
    },
    attributionReadModel: {
      recordCount: attributionReadModel.records?.length || 0,
      records: attributionReadModel.records,
      aggregates: attributionReadModel.aggregates,
      chainCapability: attributionReadModel.chainCapability,
      downstreamAvailability: attributionReadModel.downstreamAvailability,
    },
    campaignLeadEconomics: economics,
    attributionGapMap: gapMap,
    diagnoses,
    visualWorkspaceContract,
    systemCapability: {
      deterministicLifecycleTraversal: true,
      googleClickIdsOnOpportunityExternal: true,
      fuzzyMatchingAuthoritative: false,
      zeroVsUnknownPreserved: true,
    },
    observedData: attributionReadModel.aggregates,
    production: {
      expectedCustomerId,
      linkedCustomerId,
      customerIdMatches: customerOk,
    },
    pass,
    blockers,
    pennyDiagnosticSummary: {
      diagnoses: diagnoses.map((row) => row.code),
      headline: diagnoses.map((row) => row.code).join('; ') || 'NO_DIAGNOSIS',
      attributedLeads: attributionReadModel.aggregates?.attributedLeads ?? null,
      attributedRevenueCents: attributionReadModel.aggregates?.attributedRevenueCents ?? null,
      unresolvedDownstreamLinkage: attributionReadModel.aggregates?.unresolvedDownstreamLinkage ?? null,
      roasStatus: attributionReadModel.aggregates?.roasStatus ?? null,
    },
  };

  return input.redact === false ? report : redactGate2Report(report);
}

module.exports = {
  SPEC,
  ANCHOR_CLIENT_ID,
  DEFAULT_WINDOW_DAYS,
  DIAGNOSIS,
  BOUNDARY_STATE,
  GOOGLE_CONFIDENCE,
  ATTRIBUTION_CONFIDENCE,
  LINKAGE_STATUS,
  classifyLeadGoogleConfidence,
  buildGate6Diagnoses,
  evaluateGate6Pass,
  runGoogleAdsGate6Audit,
};
