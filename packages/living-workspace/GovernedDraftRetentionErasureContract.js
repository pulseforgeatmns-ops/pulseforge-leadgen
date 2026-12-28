'use strict';

// 004I: pure planning contract. No DB, provider, clock, mutation, or execution.
const { createHash } = require('node:crypto');
const { canonicalJson } = require('./GovernedDraftContract');

const REQUEST_KIND = 'living_workspace_erasure_request.v1';
const PLAN_KIND = 'living_workspace_erasure_plan.v1';
const ID = /^[A-Za-z0-9][A-Za-z0-9._:-]{0,159}$/;
const HEX = /^[0-9a-f]{64}$/;
const DISPOSITIONS = Object.freeze(['redaction', 'erasure']);
const STATES = Object.freeze({ ELIGIBLE: 'eligible', BLOCKED: 'blocked',
  LEGAL_REVIEW: 'requires_legal_review', EVIDENCE: 'requires_additional_evidence' });
const freeze = value => {
  if (value && typeof value === 'object') {
    for (const child of Object.values(value)) freeze(child);
    Object.freeze(value);
  }
  return value;
};
const copy = value => JSON.parse(JSON.stringify(value));
const exact = (value, names) => value && typeof value === 'object' && !Array.isArray(value)
  && Object.keys(value).sort().join('|') === names.slice().sort().join('|');
const validId = value => typeof value === 'string' && ID.test(value);
const validTime = value => typeof value === 'string' && !Number.isNaN(Date.parse(value))
  && new Date(value).toISOString() === value;
const digest = value => createHash('sha256').update(canonicalJson(value), 'utf8').digest('hex');

const CATEGORY_DETAILS = [
  ['active_draft', 'living_workspace_governed_draft', 'explicit_closure',
    ['actor_and_tenant_identity', 'current_revision_binding'], ['redaction', 'erasure'],
    'quarantine_and_integrity_check_before_reopen'],
  ['abandoned_draft', 'living_workspace_governed_draft', 'explicit_abandonment_decision',
    ['decision_identity', 'linked_history_if_lawful'], ['redaction', 'erasure'],
    'no_inferred_reactivation'],
  ['superseded_revision', 'living_workspace_governed_draft', 'supersession_timestamp',
    ['original_revision_id', 'original_content_digest_if_lawful'], ['redaction', 'erasure'],
    'historical_only_after_disposition'],
  ['current_revision', 'living_workspace_governed_draft', 'explicit_closure_or_approved_subject_request',
    ['original_revision_id', 'review_binding_if_lawful'], ['redaction', 'erasure'],
    'new_drafting_requires_new_artifact'],
  ['review_receipt', 'living_workspace_governed_draft', 'human_decision_timestamp',
    ['minimum_lawful_decision_evidence'], ['redaction', 'erasure'],
    'never_restore_approval_applicability'],
  ['audit_record', 'living_workspace_governed_draft', 'audit_event_timestamp',
    ['minimum_lawful_action_and_outcome_evidence'], ['redaction', 'erasure'],
    'privacy_outcome_reconciled_after_restore'],
  ['recipient_evidence_snapshot', 'living_workspace_governed_draft', 'revision_timestamp',
    ['source_and_version_if_lawful'], ['redaction', 'erasure'],
    'fresh_crm_read_and_new_revision_required'],
  ['tenant_closure_record', 'existing_tenant_lifecycle_owner', 'verified_tenant_closure',
    ['closure_authority', 'hold_and_export_decision'], [],
    'reopening_never_recreates_disposed_content'],
];

const RETENTION_POLICY = freeze({ version: 'living_workspace_retention_interim_004g',
  automaticExpiry: false, automaticDeletion: false,
  categories: Object.fromEntries(CATEGORY_DETAILS.map(([name, owner, trigger,
    minimumEvidence, futureCandidateDispositions, recoveryRequirement]) => [name, {
    owner, trigger, durationDays: null, durationStatus: 'unresolved',
    policyState: 'blocked_pending_final_policy', legalHold: 'clearance_required_unknown_blocks',
    currentlyPermittedDispositions: [], futureCandidateDispositions,
    minimumEvidence, recoveryRequirement,
  }])) });

function createErasureRequest({ principal, intent, requestedAt } = {}) {
  if (!principal || principal.source !== 'server_session'
    || principal.authenticated !== true || principal.impersonation?.active === true
    || principal.user?.active !== true || !validId(String(principal.user?.id || ''))
    || !['admin', 'manager'].includes(principal.user?.role)
    || !/^[1-9]\d*$/.test(String(principal.activeTenantId || ''))
    || (principal.user.role !== 'admin'
      && String(principal.user.client_id ?? '') !== String(principal.activeTenantId)))
    return { ok: false, code: 'untrusted_or_unauthorized_principal' };
  if (!exact(intent, ['target', 'disposition', 'scope', 'legalBasisRef',
    'governingAuthorizationRef', 'correlationId', 'idempotencyKey'])
    || !exact(intent.target, ['kind', 'id'])
    || !['artifact', 'recipient_subject'].includes(intent.target.kind)
    || !validId(intent.target.id) || !DISPOSITIONS.includes(intent.disposition)
    || !exact(intent.scope, ['artifacts', 'recipientRef'])
    || !Array.isArray(intent.scope.artifacts) || intent.scope.artifacts.length < 1
    || intent.scope.artifacts.length > 100
    || intent.scope.artifacts.some(item => !exact(item, ['artifactId', 'expectedRevisionId'])
      || !validId(item.artifactId)
      || !(item.expectedRevisionId === null || HEX.test(item.expectedRevisionId)))
    || new Set(intent.scope.artifacts.map(item => item.artifactId)).size !== intent.scope.artifacts.length
    || !(intent.scope.recipientRef === null || validId(intent.scope.recipientRef))
    || (intent.target.kind === 'artifact' && (intent.scope.artifacts.length !== 1
      || intent.scope.artifacts[0].artifactId !== intent.target.id))
    || (intent.target.kind === 'recipient_subject'
      && intent.scope.recipientRef !== intent.target.id)
    || !validId(intent.legalBasisRef) || !validId(intent.governingAuthorizationRef)
    || !validId(intent.correlationId) || !validId(intent.idempotencyKey)
    || !validTime(requestedAt)) return { ok: false, code: 'invalid_request_shape' };
  const request = { kind: REQUEST_KIND, tenantId: String(principal.activeTenantId),
    requestingActorId: String(principal.user.id), requestingRole: principal.user.role,
    target: copy(intent.target), disposition: intent.disposition,
    scope: copy(intent.scope), legalBasisRef: intent.legalBasisRef,
    governingAuthorizationRef: intent.governingAuthorizationRef,
    requestedAt, correlationId: intent.correlationId,
    idempotencyKey: intent.idempotencyKey,
    authority: 'none', executable: false };
  request.requestDigest = digest({ domain: REQUEST_KIND, request });
  return freeze({ ok: true, request });
}

const result = (state, reasons, integrity = null) => freeze({ kind: PLAN_KIND,
  state, reasons, quarantine: state === STATES.ELIGIBLE ? 'required_unapplied' : 'not_planned',
  integrity, authority: 'none', executable: false, mutationPermitted: false });

function historicalIntegrityPlan(request, records) {
  const commitments = records.flatMap(record => (record.revisions || []).map(revision => ({
    artifactId: record.artifactId, revisionId: revision.revisionId,
    originalContentDigest: revision.contentDigest,
  })));
  return freeze({ tenantId: request.tenantId, originalCommitments: copy(commitments),
    reviewReceiptIds: records.flatMap(record => (record.reviewReceiptIds || []).slice()),
    historicalDigestRecomputation: false, reviewApplicabilityAfterDisposition: 'none',
    currentReadinessAfterDisposition: 'unavailable', newApproval: false,
    sendAuthority: false, separatePrivacyOutcomeRequired: true });
}

function evaluateErasureEligibility({ request, evidence } = {}) {
  if (!exact(request, ['kind', 'tenantId', 'requestingActorId', 'requestingRole',
    'target', 'disposition', 'scope', 'legalBasisRef', 'governingAuthorizationRef',
    'requestedAt', 'correlationId', 'idempotencyKey', 'authority', 'executable',
    'requestDigest']) || request.kind !== REQUEST_KIND || request.authority !== 'none'
    || request.executable !== false || !HEX.test(request.requestDigest || '')
    || !exact(request.target, ['kind', 'id'])
    || !exact(request.scope, ['artifacts', 'recipientRef'])
    || !Array.isArray(request.scope.artifacts)
    || request.scope.artifacts.length < 1 || request.scope.artifacts.length > 100
    || request.scope.artifacts.some(item => !exact(item, ['artifactId', 'expectedRevisionId'])
      || !validId(item.artifactId)
      || !(item.expectedRevisionId === null || HEX.test(item.expectedRevisionId)))
    || !['artifact', 'recipient_subject'].includes(request.target.kind)
    || !validId(request.target.id) || !DISPOSITIONS.includes(request.disposition)
    || (request.target.kind === 'artifact' && (request.scope.artifacts.length !== 1
      || request.scope.artifacts[0].artifactId !== request.target.id))
    || (request.target.kind === 'recipient_subject'
      && request.scope.recipientRef !== request.target.id)
    || !validTime(request.requestedAt)
    || digest({ domain: REQUEST_KIND,
      request: Object.fromEntries(Object.entries(request).filter(([key]) => key !== 'requestDigest')) })
      !== request.requestDigest)
    return result(STATES.BLOCKED, ['invalid_request']);
  if (!evidence || evidence.source !== 'trusted_server_evidence')
    return result(STATES.EVIDENCE, ['trusted_evidence_required']);
  if (evidence.tenantId !== request.tenantId || evidence.actor?.id !== request.requestingActorId
    || evidence.actor?.role !== request.requestingRole || evidence.actor?.active !== true
    || !['admin', 'manager'].includes(evidence.actor.role)
    || (evidence.actor.role === 'manager'
      && String(evidence.actor.clientId ?? '') !== request.tenantId)
    || evidence.tenant?.active !== true || evidence.tenant?.operatorSwitchable !== true)
    return result(STATES.BLOCKED, ['tenant_or_actor_mismatch']);
  if (!Array.isArray(evidence.records)
    || evidence.records.length !== request.scope.artifacts.length)
    return result(STATES.EVIDENCE, ['record_inventory_incomplete']);
  const requested = new Map(request.scope.artifacts.map(item => [item.artifactId, item]));
  const seen = new Set();
  for (const record of evidence.records) {
    const expected = requested.get(record?.artifactId);
    if (!expected || seen.has(record.artifactId) || record.tenantId !== request.tenantId
      || (request.target.kind === 'recipient_subject'
        && record.recipientRef !== request.scope.recipientRef)
      || (request.scope.recipientRef !== null && record.recipientRef !== request.scope.recipientRef))
      return result(STATES.BLOCKED, ['record_or_recipient_scope_mismatch']);
    if (record.currentRevisionId !== expected.expectedRevisionId)
      return result(STATES.BLOCKED, ['stale_revision']);
    if (!Array.isArray(record.revisions) || !Array.isArray(record.reviewReceiptIds)
      || record.revisions.some(revision => !HEX.test(revision.revisionId || '')
        || !HEX.test(revision.contentDigest || ''))
      || record.reviewReceiptIds.some(id => !HEX.test(id))
      || new Set(record.revisions.map(revision => revision.revisionId)).size
        !== record.revisions.length
      || (record.currentRevisionId !== null
        && !record.revisions.some(revision => revision.revisionId === record.currentRevisionId)))
      return result(STATES.EVIDENCE, ['history_inventory_incomplete']);
    seen.add(record.artifactId);
  }
  if (evidence.legalHold?.status === 'active') return result(STATES.BLOCKED, ['legal_hold']);
  if (evidence.legalHold?.status !== 'clear')
    return result(STATES.EVIDENCE, ['legal_hold_status_unknown']);
  if (evidence.concurrency?.status === 'pending')
    return result(STATES.BLOCKED, ['concurrent_revision_or_review']);
  if (evidence.concurrency?.status !== 'clear')
    return result(STATES.EVIDENCE, ['concurrency_status_unknown']);
  if (evidence.legalDecision?.status === 'denied')
    return result(STATES.BLOCKED, ['legal_decision_denied']);
  if (evidence.legalDecision?.status !== 'approved')
    return result(STATES.LEGAL_REVIEW, ['legal_decision_required']);
  if (evidence.legalDecision.tenantId !== request.tenantId
    || evidence.legalDecision.requestDigest !== request.requestDigest
    || evidence.legalDecision.governingAuthorizationRef !== request.governingAuthorizationRef
    || evidence.legalDecision.legalBasisRef !== request.legalBasisRef)
    return result(STATES.BLOCKED, ['legal_decision_binding_mismatch']);
  // The interim 004G/004H policy permits no disposition. A future server owner
  // must supply a distinct, approved policy decision for this exact request.
  if (evidence.policy?.status !== 'approved'
    || !validId(evidence.policy.version)
    || evidence.policy.version === RETENTION_POLICY.version
    || evidence.policy.tenantId !== request.tenantId
    || evidence.policy.requestDigest !== request.requestDigest
    || !Array.isArray(evidence.policy.permittedDispositions)
    || !evidence.policy.permittedDispositions.includes(request.disposition))
    return result(STATES.BLOCKED, ['interim_policy_blocks_disposition']);
  if (evidence.retention?.status === 'required')
    return result(STATES.BLOCKED, ['retention_obligation']);
  if (evidence.retention?.status !== 'released'
    || evidence.retention.policyVersion !== evidence.policy.version)
    return result(STATES.LEGAL_REVIEW, ['retention_policy_unresolved']);
  if (evidence.backup?.status === 'blocked')
    return result(STATES.BLOCKED, ['backup_obligation_blocked']);
  if (evidence.backup?.status !== 'covered')
    return result(STATES.EVIDENCE, ['backup_recovery_plan_required']);
  if (evidence.audit?.status !== 'minimum_evidence_approved')
    return result(STATES.LEGAL_REVIEW, ['audit_evidence_decision_required']);
  return result(STATES.ELIGIBLE, [], historicalIntegrityPlan(request, evidence.records));
}

module.exports = { REQUEST_KIND, PLAN_KIND, STATES, RETENTION_POLICY,
  createErasureRequest, evaluateErasureEligibility };
