'use strict';

/**
 * Composable Living Workspace objects for Max / operator surfaces.
 * Not a static CRM form — objects the workspace can render and manipulate.
 */

const { SPEC, MONEY_STATUS } = require('./types');
const { buildOutcomeReadModel } = require('./OutcomeReadModel');

function buildLifecycleTimeline({ plan, receipt, readModel }) {
  const events = [];
  if (plan?.currentLifecycle) {
    events.push({
      at: 'before',
      lifecycle: plan.currentLifecycle,
      kind: 'prior_state',
    });
  }
  for (const step of plan?.steps || []) {
    events.push({
      at: 'proposed_or_committed',
      action: step.action,
      from: step.from || null,
      to: step.to || step.stage || null,
      provenance: step.provenance,
    });
  }
  if (receipt?.after?.lifecycle) {
    events.push({
      at: receipt.confirmedAt || 'after',
      lifecycle: receipt.after.lifecycle,
      kind: 'resulting_state',
      receiptId: receipt.receiptId,
    });
  }
  return {
    object: 'lifecycle_timeline',
    spec: SPEC,
    current: readModel?.lifecycle?.state || plan?.targetLifecycle || null,
    events,
  };
}

function buildRevenueState(readModel, preview) {
  const monetary = readModel?.revenue || null;
  const fromPreview = preview?.monetary || null;
  return {
    object: 'revenue_state',
    spec: SPEC,
    quotedValue: monetary?.quotedValue || fromPreview?.quotedValue || { status: MONEY_STATUS.UNKNOWN, cents: null },
    bookedValue: monetary?.bookedValue || fromPreview?.bookedValue || { status: MONEY_STATUS.UNKNOWN, cents: null },
    completedValue: monetary?.completedValue || fromPreview?.completedValue || { status: MONEY_STATUS.UNKNOWN, cents: null },
    collectedRevenue: monetary?.collectedRevenue || fromPreview?.collectedRevenue || { status: MONEY_STATUS.UNKNOWN, cents: null },
    semantics: {
      bookedMeansPaid: false,
      completedMeansPaid: false,
      zeroEqualsUnknown: false,
      roasUsesCollectedRevenueOnly: true,
    },
  };
}

function buildAttributionProvenance({ resolution, plan, readModel }) {
  return {
    object: 'attribution_provenance',
    spec: SPEC,
    preserved: true,
    replaceAcquisitionProvenance: false,
    acquisition: readModel?.acquisition || plan?.attribution?.attribution || resolution?.matched?.attribution || null,
    note: 'Outcome ingestion never replaces acquisition provenance',
  };
}

/**
 * Assemble the full Living Workspace contract bundle.
 */
function buildLivingWorkspaceOutcomeObjects({
  resolution = null,
  preview = null,
  confirmation = null,
  receipt = null,
  plan = null,
  records = null,
} = {}) {
  const readModel = records ? buildOutcomeReadModel(records) : null;

  return {
    spec: SPEC,
    outcome_resolution: {
      object: 'outcome_resolution',
      status: resolution?.status || null,
      reason: resolution?.reason || null,
      matched: resolution?.matched || null,
      candidates: resolution?.candidates || [],
      operatorPrompt: resolution?.operatorPrompt || null,
    },
    outcome_preview: preview
      ? {
        object: 'outcome_preview',
        ...preview,
        summaryLines: preview.summaryLines || [],
      }
      : {
        object: 'outcome_preview',
        status: null,
        requiresConfirmation: true,
      },
    outcome_confirmation: {
      object: 'outcome_confirmation',
      status: confirmation?.status || receipt?.status || null,
      confirmed: confirmation?.confirmed === true || Boolean(receipt),
      receiptId: receipt?.receiptId || null,
      idempotentReplay: confirmation?.idempotentReplay || receipt?.idempotentReplay || false,
      mutated: confirmation?.mutated === true,
      actorUserId: receipt?.actorUserId || null,
      confirmedAt: receipt?.confirmedAt || null,
    },
    lifecycle_timeline: buildLifecycleTimeline({ plan, receipt, readModel }),
    revenue_state: buildRevenueState(readModel, preview),
    attribution_provenance: buildAttributionProvenance({ resolution, plan, readModel }),
    outcome_read_model: readModel,
  };
}

module.exports = {
  buildLivingWorkspaceOutcomeObjects,
  buildLifecycleTimeline,
  buildRevenueState,
  buildAttributionProvenance,
};
