'use strict';

/**
 * Canonical outcome read model.
 * Answers lifecycle / revenue / attribution / known-vs-unknown questions.
 * ZERO != UNKNOWN.
 */

const {
  LIFECYCLE_STATE,
  MONEY_STATUS,
  PROVENANCE_KIND,
} = require('./types');
const { deriveCurrentLifecycle } = require('./LifecyclePlan');

function asNumber(value) {
  if (value == null || value === '') return null;
  const n = Number(value);
  return Number.isFinite(n) ? n : null;
}

function moneyFromCents(cents, { observed = false } = {}) {
  if (cents == null) {
    return {
      status: MONEY_STATUS.UNKNOWN,
      cents: null,
      provenance: null,
    };
  }
  const n = asNumber(cents);
  if (n == null) {
    return { status: MONEY_STATUS.UNKNOWN, cents: null, provenance: null };
  }
  return {
    status: n === 0 ? MONEY_STATUS.KNOWN_ZERO : MONEY_STATUS.KNOWN,
    cents: n,
    provenance: observed ? PROVENANCE_KIND.OBSERVED_BY_SYSTEM : PROVENANCE_KIND.OPERATOR_REPORTED,
  };
}

/**
 * @param {object} input
 *   {
 *     prospect?, opportunity?, job?, payments?, outcome?,
 *     qualification?, attribution?, receipt?, walkthrough?
 *   }
 */
function buildOutcomeReadModel(input = {}) {
  const opportunity = input.opportunity || null;
  const job = input.job || null;
  const payments = Array.isArray(input.payments) ? input.payments : [];
  const outcome = input.outcome || null;
  const prospect = input.prospect || null;

  const collectedFromPayments = sumCollected(payments);
  const collected = outcome?.collected_revenue_cents != null
    ? asNumber(outcome.collected_revenue_cents)
    : collectedFromPayments;

  const booked = outcome?.booked_revenue_cents != null
    ? asNumber(outcome.booked_revenue_cents)
    : (job?.quoted_amount_cents != null
      ? asNumber(job.quoted_amount_cents)
      : (opportunity?.estimated_value_cents != null
        ? asNumber(opportunity.estimated_value_cents)
        : null));

  const completed = outcome?.delivered_revenue_cents != null
    ? asNumber(outcome.delivered_revenue_cents)
    : (job?.final_amount_cents != null ? asNumber(job.final_amount_cents) : null);

  const quoted = opportunity?.estimated_value_cents != null
    ? asNumber(opportunity.estimated_value_cents)
    : null;

  const snapshot = {
    hasProspect: Boolean(prospect?.id || input.prospectId),
    opportunityStage: opportunity?.stage || null,
    jobStatus: job?.status || null,
    outcomeStatus: outcome?.outcome_status || null,
    qualificationStatus: input.qualification?.status || null,
    collectedRevenueCents: collected,
    bookedRevenueCents: booked,
    deliveredRevenueCents: completed,
    nurture: input.qualification?.status === 'NURTURE',
  };

  const lifecycle = deriveCurrentLifecycle(snapshot) || LIFECYCLE_STATE.LEAD;

  const attribution = input.attribution || opportunity?.attribution_metadata || null;

  return {
    subject: {
      prospectId: prospect?.id || input.prospectId || null,
      opportunityId: opportunity?.id || null,
      jobId: job?.id || null,
      walkthroughActionId: input.walkthrough?.id || input.walkthroughActionId || null,
      companyId: opportunity?.company_id || prospect?.company_id || null,
    },
    lifecycle: {
      state: lifecycle,
      isQualified: [
        LIFECYCLE_STATE.QUALIFIED,
        LIFECYCLE_STATE.QUOTED,
        LIFECYCLE_STATE.BOOKED,
        LIFECYCLE_STATE.COMPLETED,
        LIFECYCLE_STATE.PAID,
      ].includes(lifecycle),
      isQuoted: [
        LIFECYCLE_STATE.QUOTED,
        LIFECYCLE_STATE.BOOKED,
        LIFECYCLE_STATE.COMPLETED,
        LIFECYCLE_STATE.PAID,
      ].includes(lifecycle),
      isBooked: [
        LIFECYCLE_STATE.BOOKED,
        LIFECYCLE_STATE.COMPLETED,
        LIFECYCLE_STATE.PAID,
      ].includes(lifecycle),
      isCompleted: [
        LIFECYCLE_STATE.COMPLETED,
        LIFECYCLE_STATE.PAID,
      ].includes(lifecycle),
      isPaid: lifecycle === LIFECYCLE_STATE.PAID,
      isLost: lifecycle === LIFECYCLE_STATE.LOST,
      isCancelled: lifecycle === LIFECYCLE_STATE.CANCELLED,
      isNurture: lifecycle === LIFECYCLE_STATE.NURTURE,
      opportunityStage: opportunity?.stage || null,
      jobStatus: job?.status || null,
      outcomeStatus: outcome?.outcome_status || null,
    },
    revenue: {
      quotedValue: moneyFromCents(
        opportunity?.stage && ['quoted', 'booked', 'won'].includes(String(opportunity.stage))
          ? quoted
          : (quoted != null ? quoted : null),
        { observed: true }
      ),
      bookedValue: moneyFromCents(
        lifecycle === LIFECYCLE_STATE.LEAD || lifecycle === LIFECYCLE_STATE.QUALIFIED
          ? null
          : booked,
        { observed: true }
      ),
      completedValue: moneyFromCents(
        lifecycle === LIFECYCLE_STATE.COMPLETED || lifecycle === LIFECYCLE_STATE.PAID
          ? completed
          : null,
        { observed: true }
      ),
      collectedRevenue: moneyFromCents(
        // Absent payments/outcomes on a booked/completed job → UNKNOWN, not $0,
        // unless an outcome row explicitly projects collected=0.
        outcome
          ? collected
          : (payments.length ? collectedFromPayments : null),
        { observed: true }
      ),
      semantics: {
        bookedMeansPaid: false,
        completedMeansPaid: false,
        zeroEqualsUnknown: false,
      },
    },
    acquisition: {
      source: attribution?.normalized?.lead_source
        || opportunity?.source
        || prospect?.acquisition_source
        || prospect?.source
        || null,
      attributionStatus: attribution?.normalized?.attribution_status
        || opportunity?.attribution_status
        || null,
      metadata: attribution,
      preserved: true,
    },
    reporting: {
      reportedBy: input.receipt?.actorUserId || null,
      reportedAt: input.receipt?.confirmedAt || null,
      effectiveAt: input.receipt?.effectiveAt || null,
      source: input.receipt?.source || null,
      receiptId: input.receipt?.receiptId || null,
      provenanceKind: input.receipt?.provenance?.kind || null,
    },
    knownVsUnknown: {
      rule: 'ZERO != UNKNOWN',
      quotedValue: moneyFromCents(quoted, { observed: true }).status,
      bookedValue: moneyFromCents(
        lifecycle === LIFECYCLE_STATE.LEAD || lifecycle === LIFECYCLE_STATE.QUALIFIED ? null : booked,
        { observed: true }
      ).status,
      completedValue: moneyFromCents(
        lifecycle === LIFECYCLE_STATE.COMPLETED || lifecycle === LIFECYCLE_STATE.PAID ? completed : null,
        { observed: true }
      ).status,
      collectedRevenue: (outcome
        ? moneyFromCents(collected, { observed: true })
        : (payments.length
          ? moneyFromCents(collectedFromPayments, { observed: true })
          : { status: MONEY_STATUS.UNKNOWN })
      ).status,
    },
  };
}

function sumCollected(payments) {
  let total = 0;
  let saw = false;
  for (const payment of payments || []) {
    const status = String(payment.status || '').toLowerCase();
    if (!['succeeded', 'partially_refunded', 'refunded'].includes(status)) continue;
    const amount = asNumber(payment.amount_cents);
    if (amount == null) continue;
    const refunded = asNumber(payment.refunded_amount_cents) || 0;
    total += Math.max(0, amount - refunded);
    saw = true;
  }
  return saw ? total : null;
}

module.exports = {
  buildOutcomeReadModel,
  moneyFromCents,
  sumCollected,
};
