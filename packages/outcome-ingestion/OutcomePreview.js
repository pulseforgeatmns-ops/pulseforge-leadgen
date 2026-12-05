'use strict';

/**
 * Preview builder — states exactly what will change. No mutation.
 */

const { createHash, randomUUID } = require('crypto');
const { CONFIRMATION_STATUS, RESOLUTION_STATUS, PROVENANCE_KIND, MONEY_STATUS } = require('./types');
const { fingerprintIntent, defaultIdempotencyKey } = require('./OutcomeIntent');

function formatMoney(money) {
  if (!money || money.status === MONEY_STATUS.UNKNOWN) {
    return { display: 'UNKNOWN', status: MONEY_STATUS.UNKNOWN, cents: null };
  }
  if (money.status === MONEY_STATUS.KNOWN_ZERO) {
    return { display: '$0.00', status: MONEY_STATUS.KNOWN_ZERO, cents: 0 };
  }
  const dollars = (Number(money.cents) / 100).toFixed(2);
  return { display: `$${dollars}`, status: MONEY_STATUS.KNOWN, cents: money.cents };
}

function buildOutcomePreview({
  intent,
  resolution,
  plan,
  authority,
  previewId = null,
  createdAt = null,
}) {
  if (resolution.status !== RESOLUTION_STATUS.RESOLVED) {
    return {
      status: resolution.status,
      mutable: false,
      preview: null,
      resolution,
      reason: resolution.reason,
      candidates: resolution.candidates || [],
    };
  }

  const matched = resolution.matched;
  const id = previewId || randomUUID();
  const token = createHash('sha256')
    .update(`${intent.tenantId}:${id}:${fingerprintIntent(intent)}`)
    .digest('hex')
    .slice(0, 32);

  const pathLabel = (plan.platformPath || [plan.currentLifecycle, plan.targetLifecycle]).join(' → ');

  const preview = {
    previewId: id,
    confirmationToken: token,
    status: CONFIRMATION_STATUS.PENDING,
    mutable: false, // preview itself never mutates canonical records
    requiresConfirmation: true,
    tenantId: intent.tenantId,
    actorUserId: authority.actorUserId,
    idempotencyKey: defaultIdempotencyKey(intent),
    intentFingerprint: fingerprintIntent(intent),
    createdAt: createdAt || new Date().toISOString(),
    matched: {
      entityType: matched.entityType,
      entityId: matched.entityId,
      label: matched.label,
      prospectId: matched.prospectId,
      opportunityId: matched.opportunityId,
      walkthroughActionId: matched.walkthroughActionId,
      jobId: matched.jobId,
      location: matched.location,
      source: matched.source,
      attribution: matched.attribution,
    },
    current: {
      lifecycle: plan.currentLifecycle,
    },
    proposed: {
      lifecycle: plan.targetLifecycle,
      path: plan.platformPath,
      pathLabel,
      steps: plan.steps.map((step) => ({
        action: step.action,
        from: step.from || null,
        to: step.to || step.stage || null,
        provenance: step.provenance,
        amountCents: step.quotedAmountCents
          ?? step.finalAmountCents
          ?? step.amountCents
          ?? step.estimatedValueCents
          ?? null,
        date: step.scheduledStart || step.completionDate || step.receivedAt || null,
        datePrecision: step.scheduledStartPrecision
          || step.completionDatePrecision
          || step.receivedAtPrecision
          || null,
      })),
    },
    monetary: {
      quotedValue: formatMoney(plan.monetary.quotedValue),
      bookedValue: formatMoney(plan.monetary.bookedValue),
      completedValue: formatMoney(plan.monetary.completedValue),
      collectedRevenue: formatMoney(plan.monetary.collectedRevenue),
      semantics: plan.monetary.semantics,
    },
    attribution: plan.attribution,
    operatorStatement: intent.provenance?.operatorStatement || null,
    notes: intent.notes,
    summaryLines: buildSummaryLines({ intent, matched, plan }),
  };

  return {
    status: RESOLUTION_STATUS.RESOLVED,
    mutable: false,
    preview,
    resolution,
    plan,
  };
}

function buildSummaryLines({ intent, matched, plan }) {
  const lines = [];
  lines.push(`Matched: ${matched.entityType} ${matched.entityId}${matched.label ? ` (${matched.label})` : ''}`);
  if (matched.source || matched.attribution?.leadSource) {
    lines.push(`Source: ${matched.source || matched.attribution.leadSource}`);
  }
  if (matched.location) lines.push(`Service/location: ${matched.location}`);
  lines.push(`Current: ${plan.currentLifecycle}`);
  lines.push(`Proposed: ${(plan.platformPath || []).join(' → ') || `${plan.currentLifecycle} → ${plan.targetLifecycle}`}`);

  const completed = formatMoney(plan.monetary.completedValue);
  const collected = formatMoney(plan.monetary.collectedRevenue);
  const booked = formatMoney(plan.monetary.bookedValue);
  if (intent.requestedOutcome === 'COMPLETED' || completed.status !== MONEY_STATUS.UNKNOWN) {
    lines.push(`Completed value: ${completed.display}`);
  }
  if (intent.requestedOutcome === 'BOOKED' || booked.status !== MONEY_STATUS.UNKNOWN) {
    lines.push(`Booked value: ${booked.display}`);
  }
  lines.push(`Collected revenue: ${collected.display}`);
  lines.push('Attribution: Preserved from original acquisition record');

  const derived = (plan.steps || []).filter(
    (s) => s.provenance?.kind === PROVENANCE_KIND.DERIVED_FROM_CONFIRMED_OUTCOME
  );
  if (derived.length) {
    lines.push(
      `Note: ${derived.length} intermediate step(s) marked DERIVED_FROM_CONFIRMED_OUTCOME (not independently observed)`
    );
  }
  return lines;
}

module.exports = {
  buildOutcomePreview,
  formatMoney,
  buildSummaryLines,
};
