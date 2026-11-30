'use strict';

/**
 * MAX-P0-005 Package C -- pure correction eligibility and deterministic
 * correction-child derivation. Nothing here authorizes anything: eligibility
 * needs a TRUSTED failure classification and a TRUSTED budget decision, both
 * resolved by the store from objectiveProgressionAuthority (default-deny in
 * production). A specialist-authored resultRef.failureClass is data, never a
 * classification, and is not read here.
 */
const crypto = require('crypto');

// Closed set of failure classes a trusted classifier may call correctable.
const CORRECTABLE_CLASSES = Object.freeze(['transient_provider_error', 'rate_limited', 'verification_contradicted']);
const CLASSIFICATION_KEYS = Object.freeze(['trusted', 'failureClass', 'correctable', 'sourceId']);
const MAX_CORRECTIONS_PER_STEP = 3;

class ObjectiveCorrectionError extends Error {
  constructor(code, message) { super(message); this.name = 'ObjectiveCorrectionError'; this.code = code; }
}
const bad = (code, message) => new ObjectiveCorrectionError(code, message);
const plain = (v) => !!v && typeof v === 'object' && !Array.isArray(v);

/** Only a classification with trusted === true, from a named source, in the closed class set, can be correctable. */
function normalizeClassification(raw) {
  if (!plain(raw) || raw.trusted !== true || typeof raw.sourceId !== 'string' || !raw.sourceId) return { trusted: false, failureClass: null, correctable: false, sourceId: null };
  for (const k of Object.keys(raw)) if (!CLASSIFICATION_KEYS.includes(k)) return { trusted: false, failureClass: null, correctable: false, sourceId: null };
  const failureClass = typeof raw.failureClass === 'string' ? raw.failureClass : null;
  return { trusted: true, failureClass, correctable: raw.correctable === true && CORRECTABLE_CLASSES.includes(failureClass), sourceId: raw.sourceId };
}

/**
 * Pure eligibility. Inputs are facts the store itself read under lock.
 *   task            the failed effective step
 *   classification  raw result of the trusted classifier (normalized here)
 *   budget          raw result of the trusted correction gate ({ allowed: true } is the only allow)
 *   chain           { ordinal: number of corrections already made for this step }
 *   family          { activeChildren, lifetimeChildren, maxChildren, maxRetries, maxSteps, maxReplans, replansUsed }
 *                   activeChildren = children in a NON-terminal state (maxChildren is the ACTIVE-child limit, C-R2 F-1);
 *                   lifetimeChildren = every child ever materialised (bounded by maxSteps + maxReplans, verifier included).
 *   actions         external action state counts for the task (must be empty/clean)
 */
function evaluateEligibility({ task, classification, budget, chain, family, actions = {} }) {
  const c = normalizeClassification(classification);
  if (!task || task.state !== 'failed') return { eligible: false, decision: 'ineligible', reason: 'step_not_failed', classification: c };
  if (Object.values(actions).some((n) => n > 0)) return { eligible: false, decision: 'ineligible', reason: 'external_action_present', classification: c };
  if (!c.trusted) return { eligible: false, decision: 'ineligible_untrusted', reason: 'classification_untrusted', classification: c };
  if (!c.correctable) return { eligible: false, decision: 'ineligible', reason: 'failure_class_not_correctable', classification: c };
  if (chain.ordinal >= MAX_CORRECTIONS_PER_STEP || chain.ordinal >= family.maxRetries) return { eligible: false, decision: 'ineligible', reason: 'correction_limit_reached', classification: c };
  // R1-B (C-8): replans are counted from the durable supersession rows, never from caller input. maxReplans = 0 forbids any correction.
  if (!Number.isSafeInteger(family.maxReplans) || !Number.isSafeInteger(family.replansUsed) || family.replansUsed >= family.maxReplans) return { eligible: false, decision: 'ineligible', reason: 'replan_limit_reached', classification: c };
  // Lifetime task bound: maxSteps (which counts the verifier child) + maxReplans.
  if (!Number.isSafeInteger(family.maxSteps) || family.lifetimeChildren >= family.maxSteps + family.maxReplans) return { eligible: false, decision: 'ineligible', reason: 'task_limit_reached', classification: c };
  // C-R2 F-1: maxChildren bounds the children that may be ACTIVE at once. The failed step being superseded is terminal and is
  // not counted; the replacement would be one more active child. Terminal (completed/failed/cancelled/escalated) children never count.
  if (!Number.isSafeInteger(family.activeChildren) || family.activeChildren + 1 > family.maxChildren) return { eligible: false, decision: 'ineligible', reason: 'active_child_limit_reached', classification: c };
  if (!plain(budget) || budget.allowed !== true) return { eligible: false, decision: 'ineligible', reason: 'correction_budget_denied', classification: c };
  return { eligible: true, decision: 'eligible', reason: 'eligible', classification: c };
}

/** Deterministic identity of the n-th correction (n >= 1) of a step. */
function correctionIdentity({ originalLogicalKey, ordinal }) {
  if (!Number.isSafeInteger(ordinal) || ordinal < 1) throw bad('objective_correction_invalid', 'ordinal must be a positive integer.');
  return { logicalKey: `${originalLogicalKey}#correction-${ordinal}` };
}
function correctionDelegationId({ deterministicUuid, tenantId, rootTaskId, planRevision, stepId, ordinal }) {
  return deterministicUuid('objective-step-delegation:v1', tenantId, rootTaskId, String(planRevision), stepId, 'correction', String(ordinal));
}
/** The step id a logical key addresses is part of the original; the head of the chain is the original task. */
function chainOrdinalOf({ headId, supersessions }) {
  const next = new Map(supersessions.map((s) => [String(s.supersededTaskId), String(s.replacementTaskId)]));
  let n = 0; let cur = String(headId);
  while (next.has(cur) && n < 64) { cur = next.get(cur); n += 1; }
  return { ordinal: n, tailId: cur };
}

/**
 * `original` is the chain HEAD (the admitted child); `tail` the failed task being superseded.
 * The replacement is a copy of the ORIGINAL admitted child with exactly these
 * differences: logical key, delegation binding and a `correction` marker.
 * Authority, capability, provider, specialist, scope, budget, deadline and
 * retry budget are unchanged by construction.
 */
function deriveCorrectionInput({ original, tail, rootTaskId, planIdentity, ordinal, delegationId, deterministicUuid, tenantId, planRevision }) {
  const identity = correctionIdentity({ originalLogicalKey: original.logicalKey, ordinal });
  const superseded = tail || original;
  const isVerifier = original.executionScope.role === 'verifier';
  const delegation = isVerifier ? null : (delegationId || correctionDelegationId({ deterministicUuid, tenantId, rootTaskId, planRevision, stepId: original.executionScope.stepId, ordinal }));
  const immutableInput = { ...original.immutableInput };
  delete immutableInput.delegationId; delete immutableInput.delegationFingerprint;
  return {
    logicalKey: identity.logicalKey,
    specialist: original.specialist,
    executionScope: { ...original.executionScope },
    immutableInput: { ...immutableInput, ...(delegation ? { delegationId: delegation } : {}),
      correction: { ordinal, supersedesTaskId: String(superseded.id), supersedesLogicalKey: superseded.logicalKey, rootTaskId: String(rootTaskId), planIdentity } },
    deadlineAt: original.deadlineAt, retryBudget: original.retryBudget, delegationId: delegation,
  };
}
function decisionDigest(detail) { return crypto.createHash('sha256').update(JSON.stringify(detail)).digest('hex'); }

module.exports = {
  CORRECTABLE_CLASSES, MAX_CORRECTIONS_PER_STEP, ObjectiveCorrectionError,
  normalizeClassification, evaluateEligibility, correctionIdentity, correctionDelegationId, chainOrdinalOf, deriveCorrectionInput, decisionDigest,
};
