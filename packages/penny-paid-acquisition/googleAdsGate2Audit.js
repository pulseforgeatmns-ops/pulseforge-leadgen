'use strict';

/**
 * SPEC-PENNY-GADS-005 Gate 2 — Read-only live evidence + attribution audit orchestrator.
 */

const { PLATFORM, AVAILABILITY } = require('./types');
const { resolveAdAccountsForClient } = require('./accountResolution');
const { loadFirstPartyAttributionEvidence } = require('./FirstPartyAttributionEvidence');
const {
  deriveCampaignLeadEconomics,
  buildFirstPartyAttributionRetrieval,
  extractFirstPartyAttributionEvidence,
} = require('./CampaignLeadEconomics');
const { classifyLeadSource, sanitizeAttributionFields } = require('../../lib/walkthroughAttribution');
const {
  readGoogleAdsGate2PlatformEvidence,
  DEFAULT_WINDOW_DAYS,
  CONVERSION_TRACKING_STATE,
} = require('./adapters/googleAdsGate2Evidence');
const { buildAnchorWebsiteAttributionAudit } = require('./anchorAttributionCaptureAudit');
const {
  buildPulseforgeOutcomeLinkageAudit,
  REVENUE_ATTRIBUTION_CLASS,
} = require('./pulseforgeOutcomeLinkageAudit');
const { buildVisualWorkspaceGate2Contract } = require('./visualWorkspaceGate2Contract');
const { redactGate2Report } = require('./gate2Redaction');

const SPEC = 'SPEC-PENNY-GADS-005';
const ANCHOR_CLIENT_ID = 10;

const BOUNDARY_STATE = Object.freeze({
  VERIFIED: 'VERIFIED',
  PARTIAL: 'PARTIAL',
  BROKEN: 'BROKEN',
  NOT_IMPLEMENTED: 'NOT_IMPLEMENTED',
  UNKNOWN: 'UNKNOWN',
});

const GOOGLE_CONFIDENCE = Object.freeze({
  GOOGLE_CONFIRMED: 'GOOGLE_CONFIRMED',
  GOOGLE_PROBABLE: 'GOOGLE_PROBABLE',
  NON_GOOGLE: 'NON_GOOGLE',
  UNATTRIBUTED: 'UNATTRIBUTED',
  INSUFFICIENT_EVIDENCE: 'INSUFFICIENT_EVIDENCE',
});

const DIAGNOSIS = Object.freeze({
  ADS_TRAFFIC_WITH_BROKEN_ATTRIBUTION: 'ADS_TRAFFIC_WITH_BROKEN_ATTRIBUTION',
  ADS_TRAFFIC_WITH_TRACKING_FAILURE: 'ADS_TRAFFIC_WITH_TRACKING_FAILURE',
  ADS_TRAFFIC_NO_OBSERVED_LEADS: 'ADS_TRAFFIC_NO_OBSERVED_LEADS',
  ADS_TRAFFIC_WITH_ATTRIBUTED_LEADS: 'ADS_TRAFFIC_WITH_ATTRIBUTED_LEADS',
  CONVERSION_ACTION_MISCONFIGURED: 'CONVERSION_ACTION_MISCONFIGURED',
  WEBSITE_ATTRIBUTION_CAPTURE_MISSING: 'WEBSITE_ATTRIBUTION_CAPTURE_MISSING',
  DOWNSTREAM_REVENUE_LINKAGE_MISSING: 'DOWNSTREAM_REVENUE_LINKAGE_MISSING',
  HEALTHY_ATTRIBUTION_CHAIN: 'HEALTHY_ATTRIBUTION_CHAIN',
});

function asText(value) {
  return value == null ? '' : String(value).trim();
}

function classifyLeadGoogleConfidence(evidenceRow) {
  const raw = sanitizeAttributionFields(evidenceRow?.attribution?.raw || evidenceRow?.attribution) || {};
  const normalized = evidenceRow?.attribution?.normalized || classifyLeadSource(raw);
  const leadSource = asText(normalized.lead_source || evidenceRow.leadSource);
  const status = asText(normalized.attribution_status || evidenceRow.attributionStatus);

  if (!Object.keys(raw).length && !leadSource) {
    return GOOGLE_CONFIDENCE.INSUFFICIENT_EVIDENCE;
  }
  if (leadSource === 'google_ads' && status === 'deterministic') {
    return GOOGLE_CONFIDENCE.GOOGLE_CONFIRMED;
  }
  if (leadSource === 'google_ads') {
    return GOOGLE_CONFIDENCE.GOOGLE_PROBABLE;
  }
  if (leadSource === 'unknown' || leadSource === 'direct' || status === 'unattributed') {
    return GOOGLE_CONFIDENCE.UNATTRIBUTED;
  }
  if (!leadSource) return GOOGLE_CONFIDENCE.INSUFFICIENT_EVIDENCE;
  return GOOGLE_CONFIDENCE.NON_GOOGLE;
}

function reconcileLeads(firstParty) {
  const evidence = firstParty?.evidence || [];
  return evidence.map((row) => {
    const raw = row.attribution?.raw || {};
    const confidence = classifyLeadGoogleConfidence(row);
    return {
      evidenceId: row.evidenceId,
      timestamp: row.observedAt,
      leadSource: row.leadSource,
      landingPage: raw.landing_page_url || null,
      referrer: raw.referrer || null,
      utm: {
        source: raw.utm_source || null,
        medium: raw.utm_medium || null,
        campaign: raw.utm_campaign || null,
        term: raw.utm_term || null,
        content: raw.utm_content || null,
      },
      googleClickIds: {
        gclid: raw.gclid || null,
        gbraid: raw.gbraid || null,
        wbraid: raw.wbraid || null,
      },
      campaignId: raw.campaign_id || null,
      googleAttributionConfidence: confidence,
      attributionStatus: row.attributionStatus,
      downstream: {
        prospectLinkage: 'UNKNOWN_UNTIL_PRODUCTION_JOIN',
        qualificationReview: 'UNKNOWN_UNTIL_PRODUCTION_JOIN',
        opportunity: 'UNKNOWN_UNTIL_PRODUCTION_JOIN',
      },
    };
  });
}

function buildAttributionGapMap({ platform, website, pulseforge, firstParty, economics }) {
  const hasClicks = (platform?.aggregates?.clicks || 0) > 0;
  const hasSpend = (platform?.aggregates?.spend || 0) > 0;
  const platformConversions = platform?.aggregates?.platformConversions;
  const leadCount = firstParty?.observedCount || 0;
  const googleLeads = (firstParty?.evidence || []).filter(
    (row) => asText(row.leadSource) === 'google_ads'
  ).length;
  const websiteGclidOk = website?.fields?.find((f) => f.field === 'gclid')?.backendAccept
    === 'CAPTURED_AND_PERSISTED';

  return {
    boundaries: [
      {
        boundary: 'google_ads_impression',
        state: hasSpend || hasClicks ? BOUNDARY_STATE.VERIFIED : BOUNDARY_STATE.UNKNOWN,
        reason: platform?.availability === AVAILABILITY.AVAILABLE
          ? 'Impressions/clicks read from Google Ads API'
          : 'Platform evidence unavailable in this run',
      },
      {
        boundary: 'google_ads_click',
        state: hasClicks ? BOUNDARY_STATE.VERIFIED : BOUNDARY_STATE.UNKNOWN,
        reason: hasClicks ? 'Clicks observed in platform aggregates' : 'No clicks in observation window or unreadable',
      },
      {
        boundary: 'anchor_landing_page',
        state: BOUNDARY_STATE.PARTIAL,
        reason: 'Landing URLs captured on submissions when website sends attribution; live site not verified in CI',
      },
      {
        boundary: 'attribution_capture',
        state: websiteGclidOk ? BOUNDARY_STATE.VERIFIED : BOUNDARY_STATE.BROKEN,
        reason: websiteGclidOk
          ? 'Repository implements gclid session capture → walkthrough payload'
          : 'gclid pipeline not implemented in repo',
      },
      {
        boundary: 'quote_submission',
        state: leadCount > 0 ? BOUNDARY_STATE.VERIFIED : BOUNDARY_STATE.UNKNOWN,
        reason: leadCount > 0
          ? 'First-party walkthrough_request rows present in window'
          : 'No walkthrough leads in window (production may differ)',
      },
      {
        boundary: 'pulseforge_lead',
        state: leadCount > 0 ? BOUNDARY_STATE.VERIFIED : BOUNDARY_STATE.UNKNOWN,
        reason: 'agent_actions walkthrough_request is canonical inbound lead',
      },
      {
        boundary: 'qualified_opportunity',
        state: BOUNDARY_STATE.PARTIAL,
        reason: 'Qualification review exists; opportunity requires explicit operator admission',
      },
      {
        boundary: 'quote_estimate',
        state: BOUNDARY_STATE.PARTIAL,
        reason: 'Opportunity estimated_value_cents when admitted; not auto-linked to Ads',
      },
      {
        boundary: 'won_booked',
        state: BOUNDARY_STATE.PARTIAL,
        reason: 'prospects.setter_status/booked_at and opportunities.stage; no Ads join',
      },
      {
        boundary: 'revenue',
        state: pulseforge?.revenueAttribution?.classification === REVENUE_ATTRIBUTION_CLASS.FULL_REVENUE_ATTRIBUTION
          ? BOUNDARY_STATE.VERIFIED
          : BOUNDARY_STATE.NOT_IMPLEMENTED,
        reason: pulseforge?.revenueAttribution?.reason || 'Revenue schema not fully attributed to Ads',
      },
    ],
    platformZeroConversionsSemantics: {
      platformConversions,
      aggregatesZeroVsUnknown: platform?.aggregates?.zeroVsUnknown || 'UNKNOWN',
      firstPartyGoogleLeads: googleLeads,
      interpretZero: platformConversions === 0 && googleLeads > 0
        ? 'ZERO_PLATFORM_CONVERSIONS_WITH_FIRST_PARTY_GOOGLE_LEADS'
        : platformConversions === 0
          ? 'OBSERVED_ZERO_OR_NO_CONVERSION_READ'
          : 'NON_ZERO_OR_UNKNOWN',
    },
    economics: economics || null,
  };
}

function buildDiagnoses({ platform, website, pulseforge, firstParty, gapMap }) {
  const diagnoses = [];
  const clicks = platform?.aggregates?.clicks;
  const googleLeads = (firstParty?.evidence || []).filter((row) => {
    const c = classifyLeadGoogleConfidence(row);
    return c === GOOGLE_CONFIDENCE.GOOGLE_CONFIRMED || c === GOOGLE_CONFIDENCE.GOOGLE_PROBABLE;
  }).length;

  if (platform?.availability === AVAILABILITY.AVAILABLE && (clicks || 0) > 0) {
    const gclidField = website.fields.find((f) => f.field === 'gclid');
    if (gclidField?.websiteSession !== 'CAPTURED_AND_PERSISTED') {
      diagnoses.push({
        code: DIAGNOSIS.WEBSITE_ATTRIBUTION_CAPTURE_MISSING,
        confidence: 0.85,
        boundary: 'attribution_capture',
        evidence: 'Repository gclid capture state is not CAPTURED_AND_PERSISTED',
        recommendedNextRepair: 'Restore landing query + sessionStorage capture on all Anchor form paths',
      });
    } else if (googleLeads === 0 && (firstParty?.observedCount || 0) > 0) {
      diagnoses.push({
        code: DIAGNOSIS.ADS_TRAFFIC_WITH_BROKEN_ATTRIBUTION,
        confidence: 0.75,
        boundary: 'attribution_capture',
        evidence: 'Paid clicks present; walkthrough leads exist but none classified as Google',
        recommendedNextRepair: 'Validate live gclid on production submissions against Ads click window',
      });
    } else if (googleLeads > 0) {
      diagnoses.push({
        code: DIAGNOSIS.ADS_TRAFFIC_WITH_ATTRIBUTED_LEADS,
        confidence: 0.7,
        boundary: 'pulseforge_lead',
        evidence: `${googleLeads} first-party lead(s) classified google_ads in observation window`,
        recommendedNextRepair: 'Reconcile campaign_id alignment and opportunity admission for CPL/ROAS',
      });
    } else if ((firstParty?.observedCount || 0) === 0) {
      diagnoses.push({
        code: DIAGNOSIS.ADS_TRAFFIC_NO_OBSERVED_LEADS,
        confidence: 0.55,
        boundary: 'quote_submission',
        evidence: 'No walkthrough_request attribution rows in observation window for this run',
        recommendedNextRepair: 'Confirm production lead intake window and form endpoint health',
      });
    }

    if (platform.conversionTrackingState === CONVERSION_TRACKING_STATE.CONFIGURED_BUT_INCOMPLETE
      || platform.conversionTrackingState === CONVERSION_TRACKING_STATE.NOT_CONFIGURED) {
      diagnoses.push({
        code: DIAGNOSIS.CONVERSION_ACTION_MISCONFIGURED,
        confidence: 0.8,
        boundary: 'google_ads_impression',
        evidence: `conversionTrackingState=${platform.conversionTrackingState}`,
        recommendedNextRepair: 'Configure ENABLED conversion action for walkthrough/quote; verify tag fires',
      });
    }

    if (platform.aggregates?.platformConversions === 0
      && gapMap.platformZeroConversionsSemantics.interpretZero === 'ZERO_PLATFORM_CONVERSIONS_WITH_FIRST_PARTY_GOOGLE_LEADS') {
      diagnoses.push({
        code: DIAGNOSIS.ADS_TRAFFIC_WITH_TRACKING_FAILURE,
        confidence: 0.82,
        boundary: 'google_ads_click',
        evidence: 'Platform reports 0 conversions while first-party Google leads exist',
        recommendedNextRepair: 'Align gtag conversion send_to with active conversion actions; import offline if needed',
      });
    }
  }

  if (pulseforge.revenueAttribution.classification !== REVENUE_ATTRIBUTION_CLASS.FULL_REVENUE_ATTRIBUTION) {
    diagnoses.push({
      code: DIAGNOSIS.DOWNSTREAM_REVENUE_LINKAGE_MISSING,
      confidence: 0.9,
      boundary: 'revenue',
      evidence: pulseforge.revenueAttribution.dollarToRevenueQuestion,
      recommendedNextRepair: 'Extend opportunity/revenue lineage with click ids and spend keys before ROAS',
    });
  }

  if (
    diagnoses.length === 1
    && diagnoses[0].code === DIAGNOSIS.ADS_TRAFFIC_WITH_ATTRIBUTED_LEADS
    && platform.conversionTrackingState === CONVERSION_TRACKING_STATE.CONFIGURED_AND_REPORTING
    && pulseforge.revenueAttribution.classification === REVENUE_ATTRIBUTION_CLASS.FULL_REVENUE_ATTRIBUTION
  ) {
    diagnoses.push({
      code: DIAGNOSIS.HEALTHY_ATTRIBUTION_CHAIN,
      confidence: 0.5,
      boundary: 'revenue',
      evidence: 'All segments nominal in this run',
      recommendedNextRepair: 'Continue monitoring; no repair required',
    });
  }

  return diagnoses;
}

/**
 * Run Gate 2 audit (read-only). Never mutates Ads, website, or DB.
 */
async function runGoogleAdsGate2Audit(input = {}) {
  const clientId = Number(input.clientId != null ? input.clientId : ANCHOR_CLIENT_ID);
  if (clientId !== ANCHOR_CLIENT_ID && !input.allowNonAnchorAudit) {
    return {
      spec: SPEC,
      pass: false,
      error: `Gate 2 is scoped to tenant ${ANCHOR_CLIENT_ID} only (got ${clientId})`,
    };
  }

  const windowDays = input.windowDays ?? DEFAULT_WINDOW_DAYS;
  const website = buildAnchorWebsiteAttributionAudit();
  const pulseforge = buildPulseforgeOutcomeLinkageAudit();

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

  const economics = platform?.availability === AVAILABILITY.AVAILABLE
    ? deriveCampaignLeadEconomics({
      platformEvidence: [platform],
      firstPartyAttributionEvidence: extractFirstPartyAttributionEvidence(firstParty.evidence),
      firstPartyAttributionRetrieval: buildFirstPartyAttributionRetrieval(firstParty),
      observationWindow: platform.observationWindow,
    })
    : null;

  const leadReconciliation = reconcileLeads(firstParty);
  const gapMap = buildAttributionGapMap({
    platform, website, pulseforge, firstParty, economics,
  });
  const diagnoses = buildDiagnoses({
    platform, website, pulseforge, firstParty, gapMap,
  });

  const visualWorkspaceContract = buildVisualWorkspaceGate2Contract({
    platform,
    firstParty,
    economics,
    pulseforge,
    gapMap,
    observationWindow: platform?.observationWindow || firstParty?.observationWindow,
  });

  const report = {
    spec: SPEC,
    gate: 2,
    readOnly: true,
    tenantId: clientId,
    observedAt: new Date().toISOString(),
    observationWindow: platform?.observationWindow || firstParty?.observationWindow,
    safety: {
      googleAdsMutateEndpointsUsed: false,
      productionWrites: false,
      tenantIsolation: clientId === ANCHOR_CLIENT_ID,
    },
    platformEvidence: platform,
    websiteAttribution: website,
    pulseforgeLinkage: pulseforge,
    firstPartyLeads: {
      availability: firstParty.availability,
      observedCount: firstParty.observedCount,
      reconciliation: leadReconciliation,
    },
    campaignLeadEconomics: economics,
    attributionGapMap: gapMap,
    diagnoses,
    visualWorkspaceContract,
    pennyDiagnosticSummary: {
      diagnoses: diagnoses.map((row) => row.code),
      headline: diagnoses.map((row) => row.code).join('; ') || 'NO_DIAGNOSIS',
    },
  };

  return input.redact === false ? report : redactGate2Report(report);
}

module.exports = {
  SPEC,
  ANCHOR_CLIENT_ID,
  DEFAULT_WINDOW_DAYS,
  BOUNDARY_STATE,
  GOOGLE_CONFIDENCE,
  DIAGNOSIS,
  classifyLeadGoogleConfidence,
  reconcileLeads,
  buildAttributionGapMap,
  buildDiagnoses,
  runGoogleAdsGate2Audit,
};