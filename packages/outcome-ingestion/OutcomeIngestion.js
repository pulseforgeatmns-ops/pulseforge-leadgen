'use strict';

/**
 * SPEC-OUTCOME-001 orchestrator.
 *
 * Sequence:
 * 1. PARSE / STRUCTURE INTENT
 * 2. RESOLVE ENTITY
 * 3. BUILD PROPOSED LIFECYCLE MUTATION
 * 4. SHOW PREVIEW
 * 5. OPERATOR CONFIRMS
 * 6. COMMIT
 * 7. RETURN DURABLE RECEIPT
 */

const { RESOLUTION_STATUS, CONFIRMATION_STATUS, ERROR, SPEC } = require('./types');
const { normalizeOutcomeIntent, defaultIdempotencyKey, fingerprintIntent } = require('./OutcomeIntent');
const { resolveSubject } = require('./EntityResolution');
const { buildLifecyclePlan, deriveCurrentLifecycle } = require('./LifecyclePlan');
const { buildOutcomePreview } = require('./OutcomePreview');
const { confirmOutcome, assertNoMutationBeforeConfirmation } = require('./OutcomeCommit');
const { assertOutcomeAuthority } = require('./Authorization');
const { buildLivingWorkspaceOutcomeObjects } = require('./LivingWorkspaceContract');
const { buildOutcomeReadModel } = require('./OutcomeReadModel');

function ingestionError(code, message, status = 400) {
  const err = new Error(message);
  err.code = code;
  err.status = status;
  return err;
}

/**
 * Steps 1–4: structure intent → resolve → plan → preview.
 * Never mutates canonical revenue records.
 */
function previewOperatorOutcome({
  rawIntent,
  catalog,
  snapshot = null,
  actor = null,
}) {
  const intent = normalizeOutcomeIntent(rawIntent);
  const authority = assertOutcomeAuthority({
    tenantId: intent.tenantId,
    actor: {
      userId: actor?.userId || actor?.actorId || intent.actorUserId,
      role: actor?.role || 'manager',
      clientId: actor?.clientId,
      activeClientId: actor?.activeClientId ?? intent.tenantId,
      actorType: actor?.actorType || 'user',
      impersonating: actor?.impersonating === true,
    },
  });

  if (Number(authority.tenantId) !== Number(intent.tenantId)) {
    throw ingestionError(ERROR.TENANT_MISMATCH, 'Authority tenant mismatch', 403);
  }

  const resolution = resolveSubject(intent, catalog || { tenantId: intent.tenantId, entities: [] });

  if (resolution.status === RESOLUTION_STATUS.AMBIGUOUS
    || resolution.status === RESOLUTION_STATUS.NOT_FOUND) {
    return {
      spec: SPEC,
      phase: 'preview',
      mutable: false,
      resolution,
      preview: null,
      plan: null,
      livingWorkspace: buildLivingWorkspaceOutcomeObjects({ resolution }),
    };
  }

  const matchedSnapshot = buildSnapshotForMatch(resolution.matched, snapshot);
  const plan = buildLifecyclePlan({
    intent,
    resolution,
    snapshot: matchedSnapshot,
  });

  const previewBundle = buildOutcomePreview({
    intent,
    resolution,
    plan,
    authority,
  });

  return {
    spec: SPEC,
    phase: 'preview',
    mutable: false,
    intent,
    authority,
    resolution,
    plan,
    preview: previewBundle.preview,
    livingWorkspace: buildLivingWorkspaceOutcomeObjects({
      resolution,
      preview: previewBundle.preview,
      plan,
      records: matchedSnapshot.records || null,
    }),
  };
}

function buildSnapshotForMatch(matched, snapshot) {
  if (snapshot) {
    return {
      ...snapshot,
      currentLifecycle: snapshot.currentLifecycle
        || matched.currentLifecycle
        || deriveCurrentLifecycle(snapshot),
    };
  }
  return {
    hasProspect: Boolean(matched.prospectId || matched.entityType === 'prospect'),
    opportunityId: matched.opportunityId || null,
    opportunityStage: matched.opportunityStage || null,
    jobId: matched.jobId || null,
    jobStatus: matched.jobStatus || null,
    attribution: matched.attribution || null,
    currentLifecycle: matched.currentLifecycle || null,
    estimatedValueCents: matched.estimatedValueCents ?? null,
    bookedRevenueCents: matched.bookedRevenueCents ?? null,
    deliveredRevenueCents: matched.deliveredRevenueCents ?? null,
    collectedRevenueCents: matched.collectedRevenueCents ?? null,
  };
}

/**
 * Steps 5–7: confirm → commit → receipt.
 */
async function confirmOperatorOutcome({
  previewSession,
  confirmation,
  actor,
  revenuePort,
  receiptStore,
}) {
  if (!previewSession || !previewSession.preview) {
    throw ingestionError(ERROR.PREVIEW_NOT_FOUND, 'A preview session is required', 404);
  }

  assertNoMutationBeforeConfirmation(confirmation);

  const result = await confirmOutcome({
    intent: previewSession.intent,
    resolution: previewSession.resolution,
    plan: previewSession.plan,
    preview: previewSession.preview,
    confirmation,
    actor: {
      userId: actor?.userId || actor?.actorId || previewSession.intent.actorUserId,
      role: actor?.role || previewSession.authority?.role || 'manager',
      clientId: actor?.clientId,
      activeClientId: actor?.activeClientId ?? previewSession.intent.tenantId,
      actorType: actor?.actorType || 'user',
      impersonating: actor?.impersonating === true,
    },
    revenuePort,
    receiptStore,
  });

  return {
    spec: SPEC,
    phase: 'confirmed',
    mutable: result.mutated === true,
    ...result,
    livingWorkspace: buildLivingWorkspaceOutcomeObjects({
      resolution: previewSession.resolution,
      preview: previewSession.preview,
      confirmation: result,
      receipt: result.receipt,
      plan: previewSession.plan,
    }),
  };
}

/**
 * Convenience: preview only when unresolved; otherwise returns preview session.
 * Still never mutates.
 */
function ingestOutcomeIntent(input) {
  return previewOperatorOutcome(input);
}

module.exports = {
  previewOperatorOutcome,
  confirmOperatorOutcome,
  ingestOutcomeIntent,
  buildSnapshotForMatch,
  defaultIdempotencyKey,
  fingerprintIntent,
  buildOutcomeReadModel,
  CONFIRMATION_STATUS,
};
