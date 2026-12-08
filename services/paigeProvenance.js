'use strict';

/**
 * PAIGE-P0-004 Workstream A: pure provenance classification for Paige social
 * artifacts. No I/O. The investigation script feeds it rows; tests feed it
 * synthetic rows. It never returns or retains communication bodies: it accepts
 * precomputed copy hashes only.
 */

const REASONS = Object.freeze({
  MIRROR_MISSING: 'mirror_missing',                 // pending artifact with no pending_comments row behind it
  MIRROR_STATE_MISMATCH: 'mirror_state_mismatch',   // artifact and mirror disagree on the decision state
  MIRROR_COPY_MISMATCH: 'mirror_copy_mismatch',     // artifact body hash differs from the mirrored copy hash
  STALE_PENDING: 'stale_pending',                   // pending beyond the review window
  APPROVED_WITHOUT_BINDING: 'approved_without_binding',
  APPROVED_BINDING_CONTENT_DRIFT: 'approved_binding_content_drift',
  PUBLISH_STATE_WITHOUT_APPROVAL: 'publish_state_without_approval',
  LEGACY_PUBLISHED_APPROVAL_STATE: 'legacy_published_approval_state',
  DUPLICATE_COPY: 'duplicate_copy_in_queue',
  ORPHAN_PENDING_COMMENT: 'pending_comment_without_artifact',
  BACKLOG_ARTIFACT_MISSING: 'backlog_points_to_missing_artifact',
});

const STALE_PENDING_DAYS = 14;
const STUCK_PUBLISHING_MS = 60 * 60 * 1000;

function queueExceptionReasons(a, ctx = {}) {
  const now = ctx.now || new Date();
  const reasons = [];
  const pending = a.approval_state === 'PENDING_APPROVAL';
  const mirror = ctx.mirror || null;
  if (pending) {
    if (!a.pending_comment_id || !mirror) reasons.push(REASONS.MIRROR_MISSING);
    else if (mirror.status !== 'pending') reasons.push(REASONS.MIRROR_STATE_MISMATCH);
    if (now - new Date(a.created_at) > STALE_PENDING_DAYS * 86_400_000) reasons.push(REASONS.STALE_PENDING);
  }
  if (mirror && a.body_sha256 && mirror.copy_sha256 && a.body_sha256 !== mirror.copy_sha256) reasons.push(REASONS.MIRROR_COPY_MISMATCH);
  if (a.approval_state === 'APPROVED') {
    if (!a.approval_binding) reasons.push(REASONS.APPROVED_WITHOUT_BINDING);
    else if (a.approval_binding.contentHash && ctx.currentContentHash && a.approval_binding.contentHash !== ctx.currentContentHash) reasons.push(REASONS.APPROVED_BINDING_CONTENT_DRIFT);
  }
  if (a.approval_state !== 'APPROVED' && a.approval_state !== 'PUBLISHED' && ['PUBLISHING', 'PUBLISHED', 'VERIFYING', 'UNKNOWN'].includes(a.publish_state)) reasons.push(REASONS.PUBLISH_STATE_WITHOUT_APPROVAL);
  if (a.approval_state === 'PUBLISHED') reasons.push(REASONS.LEGACY_PUBLISHED_APPROVAL_STATE);
  if (ctx.duplicateOf && ctx.duplicateOf.length) reasons.push(REASONS.DUPLICATE_COPY);
  return reasons;
}

/**
 * Publication classes. Only `verified_published` is a clean terminal state.
 * `unclassified_*` means the stored evidence cannot establish what happened.
 */
function classifyPublication(a, ctx = {}) {
  const now = ctx.now || new Date();
  const pub = a.publication && typeof a.publication === 'object' ? a.publication : {};
  const receipt = pub.receipt || null;
  const postId = pub.providerPostId || (receipt && receipt.externalPostId) || null;
  const touched = a.publish_state !== 'NOT_PUBLISHED' || a.published_at || a.published_url || a.approval_state === 'PUBLISHED' || Object.keys(pub).length > 0;
  if (!touched) return { relevant: false };
  const base = { relevant: true, hasReceipt: !!postId, hasUrl: !!a.published_url, hasBinding: !!a.approval_binding, verified: !!pub.verificationContentHash };
  if (a.publish_state === 'PUBLISHED' && postId && a.published_url && base.verified && base.hasBinding) return { ...base, class: 'verified_published' };
  if (a.publish_state === 'PUBLISHED' && !postId && !Object.keys(pub).length) return { ...base, class: 'unclassified_legacy_published_no_evidence' };
  if (a.publish_state === 'PUBLISHED') return { ...base, class: 'unclassified_published_incomplete_evidence' };
  if (a.publish_state === 'VERIFYING' && postId) return { ...base, class: 'accepted_unverified' };
  if (a.publish_state === 'UNKNOWN') return { ...base, class: 'outcome_unknown' };
  if (a.publish_state === 'PUBLISHING') return { ...base, class: now - new Date(a.updated_at) > STUCK_PUBLISHING_MS ? 'outcome_unknown' : 'in_flight' };
  if (a.publish_state === 'FAILED') return { ...base, class: 'failed' };
  return { ...base, class: 'unclassified_residue_on_unpublished' }; // e.g. NOT_PUBLISHED but url/timestamp/legacy state present
}

function actionableStatus(a, reasons, pubClass) {
  if (a.approval_state === 'REJECTED') return { status: 'terminal', why: 'rejected' };
  if (pubClass && pubClass.class === 'verified_published') return { status: 'terminal', why: 'verified_published' };
  if (pubClass && (pubClass.class === 'outcome_unknown' || pubClass.class === 'accepted_unverified')) return { status: 'blocked', why: `reconcile_before_any_new_post:${pubClass.class}` };
  const hard = reasons.filter((r) => [REASONS.MIRROR_MISSING, REASONS.MIRROR_STATE_MISMATCH, REASONS.MIRROR_COPY_MISMATCH, REASONS.APPROVED_BINDING_CONTENT_DRIFT, REASONS.APPROVED_WITHOUT_BINDING, REASONS.PUBLISH_STATE_WITHOUT_APPROVAL].includes(r));
  if (hard.length) return { status: 'blocked', why: hard.join(',') };
  if (a.approval_state === 'PENDING_APPROVAL') return { status: 'actionable_now', why: 'awaiting_operator_decision' };
  if (a.approval_state === 'APPROVED' && a.publish_state === 'NOT_PUBLISHED') return { status: 'actionable_now', why: 'approved_awaiting_publication' };
  return { status: 'review', why: 'no_rule_matched' };
}

// Only identifier-like lineage keys are surfaced; values must be short id-shaped scalars (never prose).
const LINEAGE_KEY = /(revis|supersed|parent|origin|lineage|delegation|mission|backlog|artifact|source_?id|previous|replace)/i;
const ID_VALUE = /^[A-Za-z0-9_.:-]{1,80}$/;
function lineageRefs(...objs) {
  const out = {};
  const walk = (o, prefix, depth) => {
    if (!o || typeof o !== 'object' || depth > 3) return;
    for (const [k, v] of Object.entries(o)) {
      const key = prefix ? `${prefix}.${k}` : k;
      if (LINEAGE_KEY.test(k) && (typeof v === 'string' || typeof v === 'number') && ID_VALUE.test(String(v))) out[key] = v;
      else if (v && typeof v === 'object' && !Array.isArray(v)) walk(v, key, depth + 1);
    }
  };
  objs.forEach((o, i) => walk(o, ['meta', 'provenance', 'publication'][i] || `o${i}`, 0));
  return out;
}

module.exports = { REASONS, queueExceptionReasons, classifyPublication, actionableStatus, lineageRefs, STALE_PENDING_DAYS };
