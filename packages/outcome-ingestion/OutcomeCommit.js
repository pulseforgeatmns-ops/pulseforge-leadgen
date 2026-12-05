'use strict';

/**
 * Confirm + commit. Mutations only after explicit confirmation.
 * Idempotent repeated confirmation returns existing receipt.
 * Conflicts surface rather than silently overwriting.
 */

const { createHash, randomUUID } = require('crypto');
const {
  CONFIRMATION_STATUS,
  PROVENANCE_KIND,
  SOURCE_SYSTEM,
  ERROR,
  SPEC,
} = require('./types');
const { assertConfirmationAuthority } = require('./Authorization');
const { defaultIdempotencyKey, fingerprintIntent } = require('./OutcomeIntent');

function commitError(code, message, status = 409) {
  const err = new Error(message);
  err.code = code;
  err.status = status;
  return err;
}

/**
 * Revenue port interface (injected):
 * {
 *   createCustomer, createOpportunity, updateOpportunity,
 *   createJob, completeJob, recordPayment, markNurture?
 * }
 *
 * Each method returns the revenueService-shaped result and must be
 * tenant-scoped by the caller-supplied clientId.
 */
async function executePlanSteps({
  tenantId,
  intent,
  plan,
  resolution,
  preview,
  revenuePort,
  baseIdempotencyKey,
  actor,
}) {
  const matched = resolution.matched;
  let prospectId = matched.prospectId || (matched.entityType === 'prospect' ? matched.entityId : null);
  let opportunityId = matched.opportunityId || null;
  let customerId = matched.customerId || null;
  let jobId = matched.jobId || null;
  const results = [];
  let stepIndex = 0;

  const ctx = (suffix) => ({
    idempotencyKey: `${baseIdempotencyKey}:${suffix}:${stepIndex}`,
    actorType: 'operator',
    actorId: String(actor.userId || actor.actorId || intent.actorUserId),
    sourceSystem: SOURCE_SYSTEM,
    correlationId: preview.previewId,
  });

  for (const step of plan.steps) {
    stepIndex += 1;
    if (step.action === 'create_customer_if_needed') {
      if (!customerId && prospectId) {
        const created = await revenuePort.createCustomer(tenantId, {
          prospectId,
          displayName: matched.label || undefined,
        }, ctx('customer'));
        customerId = created.customer?.id || customerId;
        results.push({ action: step.action, result: created, provenance: step.provenance });
      } else {
        results.push({ action: step.action, result: { skipped: true, customerId }, provenance: step.provenance });
      }
      continue;
    }

    if (step.action === 'create_opportunity') {
      if (opportunityId) {
        results.push({ action: step.action, result: { skipped: true, opportunityId }, provenance: step.provenance });
        continue;
      }
      const created = await revenuePort.createOpportunity(tenantId, {
        prospectId,
        customerId,
        companyId: matched.companyId || undefined,
        serviceType: intent.serviceType || 'operator_reported_service',
        estimatedValueCents: step.estimatedValueCents ?? 0,
        source: matched.attribution?.leadSource || matched.source || 'manual',
        attributionStatus: matched.attribution?.attributionStatus || (prospectId ? 'deterministic' : 'unattributed'),
        attributionMetadata: buildPreservedAttributionMetadata(matched, intent, preview),
        admissionProvenance: {
          spec: SPEC,
          kind: step.provenance.kind,
          previewId: preview.previewId,
          operatorStatement: intent.provenance?.operatorStatement || null,
        },
      }, ctx('opportunity'));
      opportunityId = created.opportunity?.id;
      results.push({ action: step.action, result: created, provenance: step.provenance });
      continue;
    }

    if (step.action === 'advance_opportunity') {
      if (!opportunityId) {
        throw commitError(ERROR.CONFLICTING_OUTCOME, 'Cannot advance opportunity without opportunityId');
      }
      const updated = await revenuePort.updateOpportunity(tenantId, opportunityId, {
        stage: step.to,
        closedReason: step.closedReason || null,
      }, ctx(`opp_${step.from}_${step.to}`));
      results.push({ action: step.action, result: updated, provenance: step.provenance });
      continue;
    }

    if (step.action === 'create_job') {
      if (jobId) {
        results.push({ action: step.action, result: { skipped: true, jobId }, provenance: step.provenance });
        continue;
      }
      if (!opportunityId) {
        throw commitError(ERROR.CONFLICTING_OUTCOME, 'Cannot create job without opportunityId');
      }
      // Jobs require quoted/booked/won. If still earlier, the plan should have advanced.
      const scheduledStart = step.scheduledStart || new Date().toISOString();
      const created = await revenuePort.createJob(tenantId, {
        opportunityId,
        customerId,
        quotedAmountCents: step.quotedAmountCents ?? 0,
        scheduledStart,
        scheduledStartPrecision: step.scheduledStartPrecision || null,
        serviceAddress: matched.location || null,
        serviceType: intent.serviceType || undefined,
      }, ctx('job'));
      jobId = created.job?.id;
      results.push({ action: step.action, result: created, provenance: step.provenance });
      continue;
    }

    if (step.action === 'complete_job') {
      if (!jobId) {
        throw commitError(ERROR.CONFLICTING_OUTCOME, 'Cannot complete job without jobId');
      }
      const completed = await revenuePort.completeJob(tenantId, jobId, {
        completionConfirmed: true,
        finalAmountCents: step.finalAmountCents,
        completionDate: step.completionDate || new Date().toISOString(),
        completionDatePrecision: step.completionDatePrecision || null,
        completionNotes: intent.notes || `operator_outcome:${intent.requestedOutcome}`,
        fullyCompleted: true,
      }, ctx('complete'));
      results.push({ action: step.action, result: completed, provenance: step.provenance });
      continue;
    }

    if (step.action === 'record_payment') {
      if (!jobId) {
        throw commitError(ERROR.CONFLICTING_OUTCOME, 'Cannot record payment without jobId');
      }
      const paid = await revenuePort.recordPayment(tenantId, {
        jobId,
        amountCents: step.amountCents,
        status: 'succeeded',
        receivedAt: step.receivedAt || new Date().toISOString(),
        receivedAtPrecision: step.receivedAtPrecision || null,
        paymentMethod: 'manual',
        provider: 'operator_outcome',
        externalPaymentId: `${baseIdempotencyKey}:payment`,
      }, ctx('payment'));
      results.push({ action: step.action, result: paid, provenance: step.provenance });
      continue;
    }

    if (step.action === 'mark_nurture') {
      if (typeof revenuePort.markNurture === 'function') {
        const nurtured = await revenuePort.markNurture(tenantId, {
          prospectId,
          notes: step.notes,
        }, ctx('nurture'));
        results.push({ action: step.action, result: nurtured, provenance: step.provenance });
      } else {
        results.push({
          action: step.action,
          result: { recorded: true, prospectId, notes: step.notes },
          provenance: step.provenance,
        });
      }
      continue;
    }

    throw commitError(ERROR.CONFLICTING_OUTCOME, `Unknown plan step ${step.action}`);
  }

  return {
    prospectId,
    opportunityId,
    customerId,
    jobId,
    results,
  };
}

function buildPreservedAttributionMetadata(matched, intent, preview) {
  const existing = matched.attribution?.metadata || matched.attribution || null;
  const external = existing?.external || {};
  return {
    sourceKind: existing?.sourceKind || 'OPERATOR_OUTCOME_PRESERVED',
    normalized: existing?.normalized || {
      lead_source: matched.attribution?.leadSource || matched.source || 'manual',
      attribution_status: matched.attribution?.attributionStatus || 'unattributed',
    },
    external,
    lineage: {
      ...(existing?.lineage || {}),
      prospect_id: matched.prospectId || null,
      originating_walkthrough_action_id: matched.walkthroughActionId || null,
      outcome_preview_id: preview.previewId,
    },
    outcomeIngestion: {
      spec: SPEC,
      preservedAcquisition: true,
      operatorStatement: intent.provenance?.operatorStatement || null,
    },
  };
}

function buildReceipt({
  intent,
  resolution,
  plan,
  preview,
  authority,
  execution,
  idempotentReplay = false,
}) {
  const receiptId = createHash('sha256')
    .update(`receipt:${preview.idempotencyKey}:${preview.previewId}`)
    .digest('hex')
    .slice(0, 32);

  return {
    receiptId,
    status: CONFIRMATION_STATUS.CONFIRMED,
    idempotentReplay,
    spec: SPEC,
    source: SOURCE_SYSTEM,
    tenantId: intent.tenantId,
    actorUserId: authority.actorUserId,
    confirmedAt: new Date().toISOString(),
    effectiveAt: intent.effectiveDate || null,
    requestedOutcome: intent.requestedOutcome,
    idempotencyKey: preview.idempotencyKey,
    intentFingerprint: preview.intentFingerprint,
    previewId: preview.previewId,
    operatorStatement: intent.provenance?.operatorStatement || null,
    resolution: {
      status: resolution.status,
      matched: resolution.matched,
      reason: resolution.reason,
    },
    before: {
      lifecycle: plan.currentLifecycle,
    },
    after: {
      lifecycle: plan.targetLifecycle,
      prospectId: execution.prospectId,
      opportunityId: execution.opportunityId,
      customerId: execution.customerId,
      jobId: execution.jobId,
    },
    steps: execution.results.map((row) => ({
      action: row.action,
      provenance: row.provenance,
      entityIds: {
        opportunityId: row.result?.opportunity?.id || null,
        jobId: row.result?.job?.id || null,
        paymentId: row.result?.payment?.id || null,
        customerId: row.result?.customer?.id || null,
      },
    })),
    monetary: preview.monetary,
    attribution: plan.attribution,
    provenance: {
      kind: PROVENANCE_KIND.OPERATOR_REPORTED,
      derivedIntermediateCount: (plan.steps || []).filter(
        (s) => s.provenance?.kind === PROVENANCE_KIND.DERIVED_FROM_CONFIRMED_OUTCOME
      ).length,
    },
  };
}

/**
 * Confirm a previously built preview. Mutates only when confirmation.confirmed === true.
 */
async function confirmOutcome({
  intent,
  resolution,
  plan,
  preview,
  confirmation,
  actor,
  revenuePort,
  receiptStore,
}) {
  if (!preview || !preview.previewId) {
    throw commitError(ERROR.PREVIEW_NOT_FOUND, 'Preview is required before confirmation', 404);
  }
  if (!confirmation || confirmation.confirmed !== true) {
    throw commitError(
      ERROR.CONFIRMATION_REQUIRED,
      'Operator confirmation is required before mutation',
      428
    );
  }
  if (confirmation.confirmationToken
    && confirmation.confirmationToken !== preview.confirmationToken) {
    throw commitError(ERROR.UNAUTHORIZED, 'confirmationToken mismatch', 403);
  }

  const authority = assertConfirmationAuthority({
    tenantId: intent.tenantId,
    actor: {
      ...actor,
      userId: actor?.userId || actor?.actorId || intent.actorUserId,
      activeClientId: actor?.activeClientId ?? intent.tenantId,
      clientId: actor?.clientId,
    },
  });

  if (Number(authority.tenantId) !== Number(intent.tenantId)) {
    throw commitError(ERROR.TENANT_MISMATCH, 'Confirmation tenant mismatch', 403);
  }

  const idempotencyKey = preview.idempotencyKey || defaultIdempotencyKey(intent);

  if (receiptStore && typeof receiptStore.findByIdempotencyKey === 'function') {
    const existing = await receiptStore.findByIdempotencyKey(intent.tenantId, idempotencyKey);
    if (existing) {
      if (existing.intentFingerprint
        && existing.intentFingerprint !== fingerprintIntent(intent)
        && existing.intentFingerprint !== preview.intentFingerprint) {
        throw commitError(
          ERROR.CONFLICTING_OUTCOME,
          'Idempotency key reused with a conflicting outcome intent'
        );
      }
      return {
        status: CONFIRMATION_STATUS.CONFIRMED,
        idempotentReplay: true,
        receipt: existing,
        mutated: false,
      };
    }
  }

  if (plan.kind === 'noop_already_at_target') {
    const receipt = buildReceipt({
      intent,
      resolution,
      plan,
      preview,
      authority,
      execution: {
        prospectId: resolution.matched.prospectId,
        opportunityId: resolution.matched.opportunityId,
        customerId: resolution.matched.customerId || null,
        jobId: resolution.matched.jobId,
        results: [],
      },
      idempotentReplay: true,
    });
    if (receiptStore?.save) await receiptStore.save(receipt);
    return {
      status: CONFIRMATION_STATUS.CONFIRMED,
      idempotentReplay: true,
      receipt,
      mutated: false,
    };
  }

  if (!revenuePort) {
    throw commitError(ERROR.CONFLICTING_OUTCOME, 'revenuePort is required to commit', 500);
  }

  const execution = await executePlanSteps({
    tenantId: intent.tenantId,
    intent,
    plan,
    resolution,
    preview,
    revenuePort,
    baseIdempotencyKey: idempotencyKey,
    actor: authority,
  });

  const receipt = buildReceipt({
    intent,
    resolution,
    plan,
    preview,
    authority,
    execution,
    idempotentReplay: false,
  });

  if (receiptStore?.save) await receiptStore.save(receipt);

  return {
    status: CONFIRMATION_STATUS.CONFIRMED,
    idempotentReplay: false,
    receipt,
    mutated: true,
    execution,
  };
}

/** Guard used by surfaces that might try to mutate without confirm. */
function assertNoMutationBeforeConfirmation(confirmation) {
  if (!confirmation || confirmation.confirmed !== true) {
    throw commitError(
      ERROR.MUTATION_BEFORE_CONFIRMATION,
      'No canonical mutation is permitted before operator confirmation',
      428
    );
  }
}

module.exports = {
  confirmOutcome,
  executePlanSteps,
  buildReceipt,
  assertNoMutationBeforeConfirmation,
  buildPreservedAttributionMetadata,
};
