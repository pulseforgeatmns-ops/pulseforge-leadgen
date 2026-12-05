'use strict';

/**
 * SPEC-PENNY-GADS-006 — Deterministic Google Ads → revenue attribution read model.
 *
 * Read-only. Traverses existing durable IDs only:
 *   walkthrough_request → prospect_id → lead_qualification_review → opportunities
 *   → revenue_jobs → revenue_payments / revenue_outcomes
 *
 * Never fabricates Google attribution. Never uses fuzzy name/email matching
 * as authoritative linkage.
 */

const { AVAILABILITY } = require('./types');
const {
  loadFirstPartyAttributionEvidence,
  mapAgentActionToEvidence,
} = require('./FirstPartyAttributionEvidence');
const { classifyLeadSource, sanitizeAttributionFields } = require('../../lib/walkthroughAttribution');
const { QUALIFICATION_STATUS } = require('../../lib/leadQualificationReview');

const SPEC = 'SPEC-PENNY-GADS-006';
const ANCHOR_CLIENT_ID = 10;
const REVIEW_ACTION_TYPE = 'lead_qualification_review';
const WON_BOOKED_STAGES = Object.freeze(new Set(['booked', 'won']));

const LINKAGE_STATUS = Object.freeze({
  LINKED: 'LINKED',
  ABSENT: 'ABSENT',
  UNRESOLVED: 'UNRESOLVED',
  NOT_APPLICABLE: 'NOT_APPLICABLE',
});

const REVENUE_EVIDENCE_STATUS = Object.freeze({
  KNOWN: 'KNOWN',
  KNOWN_ZERO: 'KNOWN_ZERO',
  UNKNOWN: 'UNKNOWN',
  NOT_APPLICABLE: 'NOT_APPLICABLE',
});

const ATTRIBUTION_CONFIDENCE = Object.freeze({
  GOOGLE_CONFIRMED: 'GOOGLE_CONFIRMED',
  GOOGLE_PROBABLE: 'GOOGLE_PROBABLE',
  NON_GOOGLE: 'NON_GOOGLE',
  UNATTRIBUTED: 'UNATTRIBUTED',
  INSUFFICIENT_EVIDENCE: 'INSUFFICIENT_EVIDENCE',
});

function asText(value) {
  return value == null ? '' : String(value).trim();
}

function asNumber(value) {
  if (value == null || value === '') return null;
  const n = Number(value);
  return Number.isFinite(n) ? n : null;
}

function iso(value) {
  if (!value) return null;
  if (value instanceof Date) return value.toISOString();
  const text = asText(value);
  return text || null;
}

function classifyGoogleConfidence(evidenceRow) {
  const raw = sanitizeAttributionFields(evidenceRow?.attribution?.raw || evidenceRow?.attribution) || {};
  const normalized = evidenceRow?.attribution?.normalized || classifyLeadSource(raw);
  const leadSource = asText(normalized.lead_source || evidenceRow.leadSource);
  const status = asText(normalized.attribution_status || evidenceRow.attributionStatus);

  if (!Object.keys(raw).length && !leadSource) {
    return ATTRIBUTION_CONFIDENCE.INSUFFICIENT_EVIDENCE;
  }
  if (leadSource === 'google_ads' && status === 'deterministic') {
    return ATTRIBUTION_CONFIDENCE.GOOGLE_CONFIRMED;
  }
  if (leadSource === 'google_ads') {
    return ATTRIBUTION_CONFIDENCE.GOOGLE_PROBABLE;
  }
  if (leadSource === 'unknown' || leadSource === 'direct' || status === 'unattributed') {
    return ATTRIBUTION_CONFIDENCE.UNATTRIBUTED;
  }
  if (!leadSource) return ATTRIBUTION_CONFIDENCE.INSUFFICIENT_EVIDENCE;
  return ATTRIBUTION_CONFIDENCE.NON_GOOGLE;
}

function isGoogleAttributed(confidence) {
  return confidence === ATTRIBUTION_CONFIDENCE.GOOGLE_CONFIRMED
    || confidence === ATTRIBUTION_CONFIDENCE.GOOGLE_PROBABLE;
}

function uniqueTexts(values) {
  const out = [];
  const seen = new Set();
  for (const value of values || []) {
    const text = asText(value);
    if (!text || seen.has(text)) continue;
    seen.add(text);
    out.push(text);
  }
  return out;
}

function emptyDownstreamBundle() {
  return {
    reviews: [],
    opportunities: [],
    prospects: [],
    jobs: [],
    payments: [],
    outcomes: [],
    commissions: [],
    availability: AVAILABILITY.AVAILABLE,
    reason: null,
    error: null,
  };
}

async function defaultQueryDownstream(pool, { clientId, prospectIds, walkthroughActionIds }) {
  const reviews = await pool.query(
    `SELECT id, payload, status, created_at, executed_at
       FROM agent_actions
      WHERE client_id = $1
        AND action_type = $2
        AND (
          (payload->>'prospect_id') = ANY($3::text[])
          OR (payload->>'originating_agent_action_id') = ANY($4::text[])
        )`,
    [clientId, REVIEW_ACTION_TYPE, prospectIds, walkthroughActionIds]
  );

  const opportunities = prospectIds.length
    ? await pool.query(
      `SELECT id, prospect_id, customer_id, stage, source, lead_source_detail,
              attribution_status, attribution_metadata, estimated_value_cents,
              closed_at, closed_reason, created_at, updated_at
         FROM opportunities
        WHERE client_id = $1
          AND prospect_id = ANY($2::uuid[])`,
      [clientId, prospectIds]
    )
    : { rows: [] };

  const prospects = prospectIds.length
    ? await pool.query(
      `SELECT id, setter_status, booked_at, closed_at, closer_status,
              acquisition_source, acquisition_metadata, status
         FROM prospects
        WHERE client_id = $1
          AND id = ANY($2::uuid[])`,
      [clientId, prospectIds]
    )
    : { rows: [] };

  const opportunityIds = uniqueTexts((opportunities.rows || []).map((row) => row.id));

  const jobs = opportunityIds.length
    ? await pool.query(
      `SELECT id, opportunity_id, customer_id, status, quoted_amount_cents,
              final_amount_cents, created_at, updated_at
         FROM revenue_jobs
        WHERE client_id = $1
          AND opportunity_id = ANY($2::uuid[])`,
      [clientId, opportunityIds]
    )
    : { rows: [] };

  const jobIds = uniqueTexts((jobs.rows || []).map((row) => row.id));

  const payments = jobIds.length
    ? await pool.query(
      `SELECT id, job_id, customer_id, status, amount_cents, refunded_amount_cents,
              received_at, created_at
         FROM revenue_payments
        WHERE client_id = $1
          AND job_id = ANY($2::uuid[])`,
      [clientId, jobIds]
    )
    : { rows: [] };

  const outcomes = (opportunityIds.length || prospectIds.length)
    ? await pool.query(
      `SELECT id, prospect_id, opportunity_id, job_id, payment_id, lead_source,
              outcome_status, booked_revenue_cents, delivered_revenue_cents,
              collected_revenue_cents, refunded_revenue_cents, occurred_at, created_at
         FROM revenue_outcomes
        WHERE client_id = $1
          AND (
            ($2::uuid[] <> '{}'::uuid[] AND opportunity_id = ANY($2::uuid[]))
            OR ($3::uuid[] <> '{}'::uuid[] AND prospect_id = ANY($3::uuid[]))
          )`,
      [clientId, opportunityIds, prospectIds]
    )
    : { rows: [] };

  const commissions = prospectIds.length
    ? await pool.query(
      `SELECT id, prospect_id, mrr_amount, commission_amt, status, closed_at
         FROM commissions
        WHERE client_id = $1
          AND prospect_id = ANY($2::uuid[])`,
      [clientId, prospectIds]
    )
    : { rows: [] };

  return {
    reviews: reviews.rows || [],
    opportunities: opportunities.rows || [],
    prospects: prospects.rows || [],
    jobs: jobs.rows || [],
    payments: payments.rows || [],
    outcomes: outcomes.rows || [],
    commissions: commissions.rows || [],
    availability: AVAILABILITY.AVAILABLE,
    reason: null,
    error: null,
  };
}

/**
 * Load tenant-scoped downstream rows for the given lead identifiers.
 * Injectable queryDownstream for unit tests (no DB required).
 */
async function loadDownstreamAttributionBundle(input = {}) {
  const clientId = Number(input.clientId);
  const prospectIds = uniqueTexts(input.prospectIds);
  const walkthroughActionIds = uniqueTexts(input.walkthroughActionIds);

  if (!Number.isInteger(clientId) || clientId <= 0) {
    return {
      ...emptyDownstreamBundle(),
      availability: AVAILABILITY.UNAVAILABLE,
      reason: 'INVALID_CLIENT_ID',
      error: 'Valid clientId is required.',
    };
  }

  if (typeof input.queryDownstream === 'function') {
    try {
      const bundle = await input.queryDownstream({
        clientId,
        prospectIds,
        walkthroughActionIds,
      });
      return {
        ...emptyDownstreamBundle(),
        ...bundle,
        availability: bundle?.availability || AVAILABILITY.AVAILABLE,
      };
    } catch (err) {
      return {
        ...emptyDownstreamBundle(),
        availability: AVAILABILITY.ERROR,
        reason: 'QUERY_FAILED',
        error: asText(err.message) || 'Downstream attribution query failed.',
      };
    }
  }

  const pool = input.pool;
  if (!pool || typeof pool.query !== 'function') {
    return {
      ...emptyDownstreamBundle(),
      availability: AVAILABILITY.UNAVAILABLE,
      reason: 'POOL_UNAVAILABLE',
      error: 'Database pool is unavailable for downstream attribution retrieval.',
    };
  }

  if (!prospectIds.length && !walkthroughActionIds.length) {
    return emptyDownstreamBundle();
  }

  try {
    return await defaultQueryDownstream(pool, {
      clientId,
      prospectIds,
      walkthroughActionIds,
    });
  } catch (err) {
    const message = asText(err.message);
    const reason = /relation|column|does not exist|undefined/i.test(message)
      ? 'SCHEMA_UNSUPPORTED'
      : 'QUERY_FAILED';
    return {
      ...emptyDownstreamBundle(),
      availability: AVAILABILITY.ERROR,
      reason,
      error: message || 'Downstream attribution query failed.',
    };
  }
}

function indexBy(rows, keyFn) {
  const map = new Map();
  for (const row of rows || []) {
    const key = asText(keyFn(row));
    if (!key) continue;
    if (!map.has(key)) map.set(key, []);
    map.get(key).push(row);
  }
  return map;
}

function pickReviewForLead({ walkthroughActionId, prospectId, reviewsByWalkthrough, reviewsByProspect }) {
  const byWalkthrough = reviewsByWalkthrough.get(asText(walkthroughActionId)) || [];
  if (byWalkthrough.length === 1) {
    return { review: byWalkthrough[0], linkageStatus: LINKAGE_STATUS.LINKED };
  }
  if (byWalkthrough.length > 1) {
    return {
      review: null,
      linkageStatus: LINKAGE_STATUS.UNRESOLVED,
      unresolvedReason: 'multiple_qualification_reviews_for_walkthrough',
    };
  }

  const byProspect = reviewsByProspect.get(asText(prospectId)) || [];
  if (byProspect.length === 1) {
    return { review: byProspect[0], linkageStatus: LINKAGE_STATUS.LINKED };
  }
  if (byProspect.length > 1) {
    return {
      review: null,
      linkageStatus: LINKAGE_STATUS.UNRESOLVED,
      unresolvedReason: 'multiple_qualification_reviews_for_prospect',
    };
  }
  return { review: null, linkageStatus: LINKAGE_STATUS.ABSENT };
}

function opportunityLineageMatches(opportunity, { walkthroughActionId, reviewId, prospectId }) {
  const lineage = opportunity?.attribution_metadata?.lineage || {};
  const walkthroughMatch = asText(lineage.originating_walkthrough_action_id)
    && asText(lineage.originating_walkthrough_action_id) === asText(walkthroughActionId);
  const reviewMatch = asText(lineage.qualification_review_id)
    && asText(lineage.qualification_review_id) === asText(reviewId);
  const prospectMatch = asText(opportunity.prospect_id) === asText(prospectId);
  return { walkthroughMatch, reviewMatch, prospectMatch };
}

function pickOpportunityForLead({
  walkthroughActionId,
  reviewId,
  prospectId,
  opportunitiesByProspect,
}) {
  const candidates = opportunitiesByProspect.get(asText(prospectId)) || [];
  if (!candidates.length) {
    return { opportunity: null, linkageStatus: LINKAGE_STATUS.ABSENT };
  }

  const lineageMatched = candidates.filter((row) => {
    const { walkthroughMatch, reviewMatch } = opportunityLineageMatches(row, {
      walkthroughActionId,
      reviewId,
      prospectId,
    });
    return walkthroughMatch || reviewMatch;
  });

  if (lineageMatched.length === 1) {
    return { opportunity: lineageMatched[0], linkageStatus: LINKAGE_STATUS.LINKED };
  }
  if (lineageMatched.length > 1) {
    return {
      opportunity: null,
      linkageStatus: LINKAGE_STATUS.UNRESOLVED,
      unresolvedReason: 'multiple_lineage_matched_opportunities',
    };
  }

  // Historical opportunities may lack lineage; a single prospect opportunity is
  // still a deterministic FK join on opportunities.prospect_id.
  if (candidates.length === 1) {
    return { opportunity: candidates[0], linkageStatus: LINKAGE_STATUS.LINKED };
  }

  return {
    opportunity: null,
    linkageStatus: LINKAGE_STATUS.UNRESOLVED,
    unresolvedReason: 'multiple_opportunities_without_lineage',
  };
}

function sumCents(rows, field) {
  let total = 0;
  let saw = false;
  for (const row of rows || []) {
    const n = asNumber(row?.[field]);
    if (n == null) continue;
    saw = true;
    total += n;
  }
  return saw ? total : null;
}

function paymentCollectedCents(payments) {
  let total = 0;
  let saw = false;
  for (const payment of payments || []) {
    const status = asText(payment.status).toLowerCase();
    if (!['succeeded', 'partially_refunded', 'refunded'].includes(status)) continue;
    const amount = asNumber(payment.amount_cents);
    if (amount == null) continue;
    const refunded = asNumber(payment.refunded_amount_cents) || 0;
    total += Math.max(0, amount - refunded);
    saw = true;
  }
  return saw ? total : null;
}

function resolveRevenueForOpportunity({
  opportunity,
  jobs,
  payments,
  outcomes,
}) {
  if (!opportunity) {
    return {
      jobId: null,
      outcome: null,
      paymentStatus: null,
      recognizedRevenueCents: null,
      linkageStatus: LINKAGE_STATUS.NOT_APPLICABLE,
      evidenceStatus: REVENUE_EVIDENCE_STATUS.NOT_APPLICABLE,
    };
  }

  const stage = asText(opportunity.stage).toLowerCase();
  const linkedJobs = jobs || [];
  const linkedPayments = payments || [];
  const linkedOutcomes = outcomes || [];

  if (!linkedJobs.length) {
    if (WON_BOOKED_STAGES.has(stage)) {
      return {
        jobId: null,
        outcome: null,
        paymentStatus: null,
        recognizedRevenueCents: null,
        linkageStatus: LINKAGE_STATUS.UNRESOLVED,
        evidenceStatus: REVENUE_EVIDENCE_STATUS.UNKNOWN,
        unresolvedReason: 'won_or_booked_opportunity_missing_revenue_job',
      };
    }
    return {
      jobId: null,
      outcome: null,
      paymentStatus: null,
      recognizedRevenueCents: 0,
      linkageStatus: LINKAGE_STATUS.ABSENT,
      evidenceStatus: REVENUE_EVIDENCE_STATUS.KNOWN_ZERO,
    };
  }

  if (linkedJobs.length > 1) {
    // Multiple jobs under one opportunity are still deterministically linked via
    // opportunity_id; aggregate their payments/outcomes.
  }

  const jobId = linkedJobs.length === 1 ? linkedJobs[0].id : linkedJobs.map((j) => j.id);
  const outcomeCollected = sumCents(linkedOutcomes, 'collected_revenue_cents');
  const paymentCollected = paymentCollectedCents(linkedPayments);
  const recognized = outcomeCollected != null ? outcomeCollected : paymentCollected;

  if (recognized == null) {
    if (WON_BOOKED_STAGES.has(stage) || linkedJobs.some((j) => asText(j.status) === 'completed')) {
      return {
        jobId,
        outcome: linkedOutcomes[0]?.outcome_status || null,
        paymentStatus: linkedPayments[0]?.status || null,
        recognizedRevenueCents: null,
        linkageStatus: LINKAGE_STATUS.UNRESOLVED,
        evidenceStatus: REVENUE_EVIDENCE_STATUS.UNKNOWN,
        unresolvedReason: 'job_linked_but_revenue_amounts_unavailable',
      };
    }
    return {
      jobId,
      outcome: linkedOutcomes[0]?.outcome_status || null,
      paymentStatus: linkedPayments[0]?.status || null,
      recognizedRevenueCents: 0,
      linkageStatus: LINKAGE_STATUS.LINKED,
      evidenceStatus: REVENUE_EVIDENCE_STATUS.KNOWN_ZERO,
    };
  }

  return {
    jobId,
    outcome: linkedOutcomes[0]?.outcome_status || null,
    paymentStatus: linkedPayments[0]?.status || null,
    recognizedRevenueCents: recognized,
    linkageStatus: LINKAGE_STATUS.LINKED,
    evidenceStatus: recognized === 0
      ? REVENUE_EVIDENCE_STATUS.KNOWN_ZERO
      : REVENUE_EVIDENCE_STATUS.KNOWN,
  };
}

function buildAcquisitionBlock(evidenceRow, confidence) {
  const raw = evidenceRow?.attribution?.raw || {};
  return {
    source: asText(raw.utm_source) || evidenceRow.leadSource || null,
    medium: asText(raw.utm_medium) || null,
    campaign: asText(raw.utm_campaign) || null,
    campaignId: asText(raw.campaign_id) || evidenceRow.campaignId || null,
    gclidPresent: Boolean(asText(raw.gclid)),
    gbraidPresent: Boolean(asText(raw.gbraid)),
    wbraidPresent: Boolean(asText(raw.wbraid)),
    leadSource: evidenceRow.leadSource || null,
    attributionStatus: evidenceRow.attributionStatus || null,
    provenance: {
      sourceKind: evidenceRow.sourceKind || evidenceRow.provenance?.sourceKind || null,
      walkthroughActionId: evidenceRow.walkthroughActionId || evidenceRow.evidenceId || null,
      prospectId: evidenceRow.prospectId || null,
      retrievalSource: 'agent_actions.walkthrough_request',
      immutable: true,
    },
    googleAttributionConfidence: confidence,
  };
}

function buildAttributionRecord({
  evidenceRow,
  reviewPick,
  opportunityPick,
  prospect,
  jobs,
  payments,
  outcomes,
}) {
  const confidence = classifyGoogleConfidence(evidenceRow);
  const unresolvedReasons = [];
  const walkthroughActionId = evidenceRow.walkthroughActionId || evidenceRow.evidenceId;
  const prospectId = asText(evidenceRow.prospectId) || null;

  let prospectLinkage = LINKAGE_STATUS.LINKED;
  if (!prospectId) {
    prospectLinkage = LINKAGE_STATUS.UNRESOLVED;
    unresolvedReasons.push('walkthrough_missing_prospect_id');
  } else if (!prospect) {
    // Prospect id present on walkthrough but row not returned — treat as unresolved.
    prospectLinkage = LINKAGE_STATUS.UNRESOLVED;
    unresolvedReasons.push('prospect_row_not_found_for_tenant');
  }

  if (reviewPick.unresolvedReason) unresolvedReasons.push(reviewPick.unresolvedReason);
  if (opportunityPick.unresolvedReason) unresolvedReasons.push(opportunityPick.unresolvedReason);

  const review = reviewPick.review;
  const opportunity = opportunityPick.opportunity;
  const revenue = resolveRevenueForOpportunity({
    opportunity,
    jobs,
    payments,
    outcomes,
  });
  if (revenue.unresolvedReason) unresolvedReasons.push(revenue.unresolvedReason);

  const qualificationStatus = review?.payload?.qualification_status
    || (reviewPick.linkageStatus === LINKAGE_STATUS.ABSENT ? 'NO_REVIEW' : null);

  const bookedViaOpportunity = opportunity
    ? WON_BOOKED_STAGES.has(asText(opportunity.stage).toLowerCase())
    : false;
  const bookedViaProspect = Boolean(
    prospect?.booked_at
    || asText(prospect?.setter_status).toLowerCase() === 'booked'
    || asText(prospect?.closer_status).toLowerCase() === 'closed'
  );

  const wonBooked = bookedViaOpportunity || bookedViaProspect;
  const qualified = qualificationStatus === QUALIFICATION_STATUS.QUALIFIED_BY_OPERATOR
    || Boolean(opportunity);

  return {
    leadId: walkthroughActionId,
    walkthroughActionId,
    prospectId,
    acquisition: buildAcquisitionBlock(evidenceRow, confidence),
    qualification: {
      status: qualificationStatus,
      reviewId: review?.id || null,
      linkageStatus: reviewPick.linkageStatus,
      evidenceStatus: reviewPick.linkageStatus === LINKAGE_STATUS.UNRESOLVED
        ? 'UNKNOWN'
        : reviewPick.linkageStatus === LINKAGE_STATUS.ABSENT
          ? 'ABSENT'
          : 'KNOWN',
      opportunityCreationReady: review?.payload?.opportunityCreationReady === true,
    },
    opportunity: {
      opportunityId: opportunity?.id || null,
      stage: opportunity?.stage || null,
      linkageStatus: opportunityPick.linkageStatus,
      estimatedValueCents: asNumber(opportunity?.estimated_value_cents),
      attributionMetadataExternal: opportunity?.attribution_metadata?.external || null,
      lineage: opportunity?.attribution_metadata?.lineage || null,
    },
    lifecycle: {
      prospectLinkage,
      setterStatus: prospect?.setter_status || null,
      bookedAt: iso(prospect?.booked_at),
      wonBooked,
      qualified,
    },
    revenue: {
      jobId: revenue.jobId,
      outcome: revenue.outcome,
      paymentStatus: revenue.paymentStatus,
      recognizedRevenueCents: revenue.recognizedRevenueCents,
      linkageStatus: revenue.linkageStatus,
      evidenceStatus: revenue.evidenceStatus,
    },
    attributionConfidence: confidence,
    unresolvedReasons,
    googleAttributed: isGoogleAttributed(confidence),
  };
}

/**
 * Build record-level attribution chains from first-party leads + downstream bundle.
 */
function buildRevenueAttributionRecords({ firstPartyEvidence = [], downstream = emptyDownstreamBundle() } = {}) {
  const evidence = Array.isArray(firstPartyEvidence) ? firstPartyEvidence : [];
  const reviewsByWalkthrough = indexBy(
    downstream.reviews,
    (row) => row.payload?.originating_agent_action_id
  );
  const reviewsByProspect = indexBy(
    downstream.reviews,
    (row) => row.payload?.prospect_id
  );
  const opportunitiesByProspect = indexBy(downstream.opportunities, (row) => row.prospect_id);
  const prospectsById = new Map(
    (downstream.prospects || []).map((row) => [asText(row.id), row])
  );
  const jobsByOpportunity = indexBy(downstream.jobs, (row) => row.opportunity_id);
  const paymentsByJob = indexBy(downstream.payments, (row) => row.job_id);
  const outcomesByOpportunity = indexBy(downstream.outcomes, (row) => row.opportunity_id);

  return evidence.map((evidenceRow) => {
    const walkthroughActionId = evidenceRow.walkthroughActionId || evidenceRow.evidenceId;
    const prospectId = asText(evidenceRow.prospectId) || null;
    const reviewPick = pickReviewForLead({
      walkthroughActionId,
      prospectId,
      reviewsByWalkthrough,
      reviewsByProspect,
    });
    const opportunityPick = prospectId
      ? pickOpportunityForLead({
        walkthroughActionId,
        reviewId: reviewPick.review?.id,
        prospectId,
        opportunitiesByProspect,
      })
      : {
        opportunity: null,
        linkageStatus: LINKAGE_STATUS.UNRESOLVED,
        unresolvedReason: 'cannot_resolve_opportunity_without_prospect_id',
      };

    const opportunityId = asText(opportunityPick.opportunity?.id);
    const jobs = opportunityId ? (jobsByOpportunity.get(opportunityId) || []) : [];
    const jobIds = new Set(jobs.map((job) => asText(job.id)));
    const payments = [];
    for (const jobId of jobIds) {
      payments.push(...(paymentsByJob.get(jobId) || []));
    }
    const outcomes = opportunityId ? (outcomesByOpportunity.get(opportunityId) || []) : [];

    return buildAttributionRecord({
      evidenceRow,
      reviewPick,
      opportunityPick,
      prospect: prospectId ? prospectsById.get(prospectId) : null,
      jobs,
      payments,
      outcomes,
    });
  });
}

function aggregateRevenueAttributionMetrics(records = [], options = {}) {
  const spendCents = options.spendCents != null
    ? Math.round(Number(options.spendCents) * (options.spendAlreadyCents ? 1 : 100))
    : (options.spend != null ? Math.round(Number(options.spend) * 100) : null);

  let attributedLeads = 0;
  let unattributedLeads = 0;
  let attributedQualifiedOpportunities = 0;
  let attributedWonBooked = 0;
  let attributedRevenueCents = 0;
  let attributedRevenueKnown = true;
  let knownZeroRevenueLeads = 0;
  let unresolvedDownstreamLinkage = 0;
  let googleLeadsWithKnownRevenue = 0;
  let googleLeadsWithUnknownRevenue = 0;

  for (const row of records) {
    if (!row.googleAttributed) {
      unattributedLeads += 1;
      continue;
    }
    attributedLeads += 1;

    const hasUnresolved = (row.unresolvedReasons || []).length > 0
      || row.qualification.linkageStatus === LINKAGE_STATUS.UNRESOLVED
      || row.opportunity.linkageStatus === LINKAGE_STATUS.UNRESOLVED
      || row.revenue.linkageStatus === LINKAGE_STATUS.UNRESOLVED
      || row.lifecycle.prospectLinkage === LINKAGE_STATUS.UNRESOLVED;

    if (hasUnresolved) unresolvedDownstreamLinkage += 1;

    if (row.lifecycle.qualified || row.opportunity.linkageStatus === LINKAGE_STATUS.LINKED) {
      if (row.opportunity.linkageStatus === LINKAGE_STATUS.LINKED
        || row.qualification.status === QUALIFICATION_STATUS.QUALIFIED_BY_OPERATOR) {
        attributedQualifiedOpportunities += 1;
      }
    }

    if (row.lifecycle.wonBooked) attributedWonBooked += 1;

    if (row.revenue.evidenceStatus === REVENUE_EVIDENCE_STATUS.KNOWN
      || row.revenue.evidenceStatus === REVENUE_EVIDENCE_STATUS.KNOWN_ZERO) {
      googleLeadsWithKnownRevenue += 1;
      attributedRevenueCents += Number(row.revenue.recognizedRevenueCents || 0);
      if (row.revenue.evidenceStatus === REVENUE_EVIDENCE_STATUS.KNOWN_ZERO) {
        knownZeroRevenueLeads += 1;
      }
    } else if (row.revenue.evidenceStatus === REVENUE_EVIDENCE_STATUS.UNKNOWN) {
      googleLeadsWithUnknownRevenue += 1;
      attributedRevenueKnown = false;
    } else if (row.revenue.evidenceStatus === REVENUE_EVIDENCE_STATUS.NOT_APPLICABLE) {
      // No opportunity yet — does not invent $0 into ROAS numerator as "won revenue",
      // but also does not mark coverage unknown for open pipeline leads.
      googleLeadsWithKnownRevenue += 1;
    }
  }

  const costPerAttributedLead = spendCents != null && attributedLeads > 0
    ? spendCents / attributedLeads / 100
    : null;
  const costPerQualifiedOpportunity = spendCents != null && attributedQualifiedOpportunities > 0
    ? spendCents / attributedQualifiedOpportunities / 100
    : null;
  const costPerWonCustomer = spendCents != null && attributedWonBooked > 0
    ? spendCents / attributedWonBooked / 100
    : null;

  let roas = null;
  let roasStatus = 'UNKNOWN';
  if (spendCents == null) {
    roasStatus = 'UNKNOWN';
  } else if (!attributedRevenueKnown || googleLeadsWithUnknownRevenue > 0) {
    roasStatus = 'UNAVAILABLE';
    roas = null;
  } else if (spendCents === 0) {
    roasStatus = 'NOT_APPLICABLE';
    roas = null;
  } else {
    roas = (attributedRevenueCents / 100) / (spendCents / 100);
    roasStatus = 'AVAILABLE';
  }

  return {
    attributedLeads,
    unattributedLeads,
    attributedQualifiedOpportunities,
    attributedWonBooked,
    attributedRevenueCents,
    attributedRevenueDollars: attributedRevenueCents / 100,
    knownZeroRevenueLeads,
    unresolvedDownstreamLinkage,
    googleLeadsWithKnownRevenue,
    googleLeadsWithUnknownRevenue,
    attributedRevenueCoverage: attributedRevenueKnown && googleLeadsWithUnknownRevenue === 0
      ? 'COMPLETE'
      : googleLeadsWithUnknownRevenue > 0
        ? 'PARTIAL_UNKNOWN'
        : 'COMPLETE',
    costPerAttributedLead,
    costPerQualifiedOpportunity,
    costPerWonCustomer,
    roas,
    roasStatus,
    spendCents,
    rates: {
      attributionRate: records.length > 0 ? attributedLeads / records.length : null,
      opportunityConversionRate: attributedLeads > 0
        ? attributedQualifiedOpportunities / attributedLeads
        : null,
      leadToWinRate: attributedLeads > 0 ? attributedWonBooked / attributedLeads : null,
    },
  };
}

/**
 * Full read-model load for a tenant observation window.
 */
async function loadRevenueAttributionReadModel(input = {}) {
  const clientId = Number(input.clientId != null ? input.clientId : ANCHOR_CLIENT_ID);
  if (clientId !== ANCHOR_CLIENT_ID && !input.allowNonAnchor) {
    return {
      spec: SPEC,
      pass: false,
      error: `Gate 6 read model is scoped to tenant ${ANCHOR_CLIENT_ID} only (got ${clientId})`,
      records: [],
      aggregates: aggregateRevenueAttributionMetrics([]),
    };
  }

  const firstParty = input.firstPartyEvidence
    || await loadFirstPartyAttributionEvidence({
      clientId,
      pool: input.pool,
      window: input.window,
      windowDays: input.windowDays,
      queryRows: input.queryFirstPartyRows,
      limit: input.firstPartyLimit,
      now: input.now,
    });

  const evidence = (firstParty.evidence || []).map((row) => {
    if (row.prospectId != null || row.walkthroughActionId != null) return row;
    // Compatibility for older evidence shapes / fixtures.
    return {
      ...row,
      walkthroughActionId: row.walkthroughActionId || row.evidenceId,
      prospectId: row.prospectId || row.provenance?.prospectId || null,
    };
  });

  const prospectIds = uniqueTexts(evidence.map((row) => row.prospectId));
  const walkthroughActionIds = uniqueTexts(
    evidence.map((row) => row.walkthroughActionId || row.evidenceId)
  );

  const downstream = input.downstream
    || await loadDownstreamAttributionBundle({
      clientId,
      pool: input.pool,
      prospectIds,
      walkthroughActionIds,
      queryDownstream: input.queryDownstream,
    });

  const records = buildRevenueAttributionRecords({
    firstPartyEvidence: evidence,
    downstream,
  });

  const aggregates = aggregateRevenueAttributionMetrics(records, {
    spend: input.spend,
    spendCents: input.spendCents,
    spendAlreadyCents: input.spendAlreadyCents,
  });

  return {
    spec: SPEC,
    readOnly: true,
    tenantId: clientId,
    observationWindow: firstParty.observationWindow || null,
    firstPartyAvailability: firstParty.availability,
    downstreamAvailability: downstream.availability,
    records,
    aggregates,
    chainCapability: {
      walkthroughToProspect: 'YES',
      prospectToQualificationReview: 'YES',
      qualificationToOpportunity: 'YES',
      opportunityToRevenueJob: 'YES',
      revenueJobToPaymentOutcome: 'YES',
      googleClickIdentityPreservedOnOpportunity: 'YES',
      fuzzyMatchingAuthoritative: false,
    },
  };
}

module.exports = {
  SPEC,
  ANCHOR_CLIENT_ID,
  LINKAGE_STATUS,
  REVENUE_EVIDENCE_STATUS,
  ATTRIBUTION_CONFIDENCE,
  WON_BOOKED_STAGES,
  classifyGoogleConfidence,
  isGoogleAttributed,
  loadDownstreamAttributionBundle,
  buildRevenueAttributionRecords,
  aggregateRevenueAttributionMetrics,
  loadRevenueAttributionReadModel,
  mapAgentActionToEvidence,
};
