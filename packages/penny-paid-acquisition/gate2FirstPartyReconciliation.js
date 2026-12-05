'use strict';

/**
 * SPEC-PENNY-GADS-005 — First-party lead reconciliation aggregates (read-only).
 */

const { GOOGLE_CONFIDENCE } = require('./googleAdsGate2Audit');

const HOP_STATUS = Object.freeze({
  AVAILABLE: 'AVAILABLE',
  PARTIAL: 'PARTIAL',
  MISSING: 'MISSING',
  UNKNOWN: 'UNKNOWN',
});

function asText(value) {
  return value == null ? '' : String(value).trim();
}

function summarizeLeadReconciliation(reconciliation = []) {
  const byConfidence = {};
  for (const key of Object.values(GOOGLE_CONFIDENCE)) {
    byConfidence[key] = 0;
  }
  let clickIdLeads = 0;
  let utmOnlyGoogle = 0;
  let unattributed = 0;

  const sourceBreakdown = {};

  for (const row of reconciliation || []) {
    const conf = row.googleAttributionConfidence || GOOGLE_CONFIDENCE.INSUFFICIENT_EVIDENCE;
    byConfidence[conf] = (byConfidence[conf] || 0) + 1;
    const src = row.leadSource || 'unknown';
    sourceBreakdown[src] = (sourceBreakdown[src] || 0) + 1;

    const ids = row.googleClickIds || {};
    if (ids.gclid || ids.gbraid || ids.wbraid) clickIdLeads += 1;

    const utm = row.utm || {};
    const isGoogleUtm = asText(utm.source).toLowerCase() === 'google'
      && asText(utm.medium).toLowerCase() === 'cpc';
    if (isGoogleUtm && !(ids.gclid || ids.gbraid || ids.wbraid)) utmOnlyGoogle += 1;

    if (conf === GOOGLE_CONFIDENCE.UNATTRIBUTED || conf === GOOGLE_CONFIDENCE.INSUFFICIENT_EVIDENCE) {
      unattributed += 1;
    }
  }

  return {
    totalInboundLeads: reconciliation.length,
    googleAttributedLeads: (byConfidence[GOOGLE_CONFIDENCE.GOOGLE_CONFIRMED] || 0)
      + (byConfidence[GOOGLE_CONFIDENCE.GOOGLE_PROBABLE] || 0),
    attributionSourceBreakdown: sourceBreakdown,
    googleAttributionConfidenceBreakdown: byConfidence,
    clickIdBearingLeads: clickIdLeads,
    utmOnlyGoogleLeads: utmOnlyGoogle,
    unattributedLeads: unattributed,
  };
}

function buildAttributionPipelineHops(input = {}) {
  const {
    platform,
    website,
    firstParty,
    pulseforge,
    downstreamSummary,
  } = input;

  const hasClicks = (platform?.aggregates?.clicks || 0) > 0;
  const leadCount = firstParty?.observedCount || 0;
  const websiteGclidOk = website?.fields?.find((f) => f.field === 'gclid')?.backendAccept
    === 'CAPTURED_AND_PERSISTED';
  const revenueFull = pulseforge?.revenueAttribution?.classification === 'FULL_REVENUE_ATTRIBUTION';
  const ds = downstreamSummary || {};

  const hops = [
    {
      hop: 'google_click',
      status: hasClicks ? HOP_STATUS.AVAILABLE : HOP_STATUS.UNKNOWN,
      note: hasClicks ? 'Clicks observed in Google Ads aggregates' : 'No clicks or unreadable',
    },
    {
      hop: 'website_attribution_capture',
      status: websiteGclidOk ? HOP_STATUS.AVAILABLE : HOP_STATUS.MISSING,
      note: websiteGclidOk ? 'Repository implements session capture' : 'gclid pipeline incomplete in repo audit',
    },
    {
      hop: 'walkthrough_submission',
      status: leadCount > 0 ? HOP_STATUS.AVAILABLE : HOP_STATUS.UNKNOWN,
      note: leadCount > 0 ? 'walkthrough_request rows in window' : 'No leads in window',
    },
    {
      hop: 'agent_actions_persistence',
      status: firstParty?.availability === 'AVAILABLE' ? HOP_STATUS.AVAILABLE : HOP_STATUS.UNKNOWN,
      note: 'agent_actions.payload.attribution',
    },
    {
      hop: 'prospects_acquisition_metadata',
      status: ds.prospectLinkageAvailable != null
        ? (ds.prospectLinkageAvailable ? HOP_STATUS.AVAILABLE : HOP_STATUS.PARTIAL)
        : HOP_STATUS.UNKNOWN,
      note: ds.prospectLinkageNote || 'Requires production join',
    },
    {
      hop: 'qualification',
      status: ds.qualificationReviews != null
        ? (ds.qualificationReviews > 0 ? HOP_STATUS.AVAILABLE : HOP_STATUS.PARTIAL)
        : HOP_STATUS.UNKNOWN,
      note: ds.qualificationNote || null,
    },
    {
      hop: 'opportunity',
      status: ds.opportunities != null
        ? (ds.opportunities > 0 ? HOP_STATUS.AVAILABLE : HOP_STATUS.PARTIAL)
        : HOP_STATUS.PARTIAL,
      note: ds.opportunityNote || 'Operator admission required',
    },
    {
      hop: 'booked_won',
      status: ds.bookedOrWon != null
        ? (ds.bookedOrWon > 0 ? HOP_STATUS.AVAILABLE : HOP_STATUS.PARTIAL)
        : HOP_STATUS.PARTIAL,
      note: ds.bookedNote || null,
    },
    {
      hop: 'revenue',
      status: revenueFull ? HOP_STATUS.AVAILABLE : HOP_STATUS.MISSING,
      note: pulseforge?.revenueAttribution?.reason || null,
    },
  ];

  const firstBroken = hops.find((row) => row.status === HOP_STATUS.MISSING)
    || hops.find((row) => row.status === HOP_STATUS.PARTIAL)
    || null;

  return {
    hops,
    firstBrokenOrIncompleteHop: firstBroken ? firstBroken.hop : null,
    gapMapPlainLanguage: firstBroken
      ? `First incomplete hop: ${firstBroken.hop} (${firstBroken.status})`
      : 'All hops AVAILABLE or UNKNOWN only',
  };
}

async function loadDownstreamLinkageSummary(input = {}) {
  const clientId = Number(input.clientId);
  const pool = input.pool;
  const startAt = input.startAt;
  const endAt = input.endAt;
  if (!pool || !clientId || !startAt || !endAt) {
    return {
      availability: 'UNAVAILABLE',
      prospectLinkageAvailable: null,
      prospectLinkageNote: 'No DB pool/window for downstream joins',
    };
  }

  try {
    const qualRes = await pool.query(
      `SELECT COUNT(*)::int AS cnt
         FROM agent_actions
        WHERE client_id = $1
          AND action_type = 'lead_qualification_review'
          AND created_at >= $2
          AND created_at < $3`,
      [clientId, startAt, endAt]
    );
    const oppRes = await pool.query(
      `SELECT COUNT(*)::int AS cnt
         FROM opportunities
        WHERE client_id = $1
          AND created_at >= $2
          AND created_at < $3`,
      [clientId, startAt, endAt]
    );
    const bookedRes = await pool.query(
      `SELECT COUNT(*)::int AS cnt
         FROM prospects
        WHERE client_id = $1
          AND booked_at >= $2
          AND booked_at < $3`,
      [clientId, startAt, endAt]
    );
    const prospectMirrorRes = await pool.query(
      `SELECT COUNT(*)::int AS cnt
         FROM agent_actions
        WHERE client_id = $1
          AND action_type = 'walkthrough_request'
          AND created_at >= $2
          AND created_at < $3
          AND NULLIF(payload->>'prospect_id', '') IS NOT NULL`,
      [clientId, startAt, endAt]
    );

    const qualificationReviews = qualRes.rows[0]?.cnt || 0;
    const opportunities = oppRes.rows[0]?.cnt || 0;
    const bookedOrWon = bookedRes.rows[0]?.cnt || 0;
    const prospectLinked = prospectMirrorRes.rows[0]?.cnt || 0;

    return {
      availability: 'AVAILABLE',
      qualificationReviews,
      opportunities,
      bookedOrWon,
      prospectsWithAcquisitionMetadataLinked: prospectLinked,
      prospectLinkageAvailable: prospectLinked > 0,
      prospectLinkageNote: prospectLinked > 0
        ? 'walkthrough_request rows joined to prospects with acquisition_metadata'
        : 'No prospect_id join in window (may still exist outside window)',
      qualificationNote: qualificationReviews > 0
        ? 'lead_qualification_review rows in window'
        : 'No qualification reviews in window',
      opportunityNote: opportunities > 0
        ? 'opportunities created in window'
        : 'No opportunities in window',
      bookedNote: bookedOrWon > 0
        ? 'prospects.booked_at in window'
        : 'No booked_at in window',
      revenueLinkage: 'MISSING',
      revenueNote: 'revenue_jobs/payments not keyed to Google Ads in model',
    };
  } catch (err) {
    return {
      availability: 'ERROR',
      error: asText(err.message),
      prospectLinkageAvailable: null,
    };
  }
}

module.exports = {
  HOP_STATUS,
  summarizeLeadReconciliation,
  buildAttributionPipelineHops,
  loadDownstreamLinkageSummary,
};