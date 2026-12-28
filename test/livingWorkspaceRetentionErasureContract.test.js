'use strict';

const { test } = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const { RETENTION_POLICY, STATES, createErasureRequest,
  evaluateErasureEligibility } = require('../packages/living-workspace/GovernedDraftRetentionErasureContract');

const revisionId = 'a'.repeat(64);
const contentDigest = 'b'.repeat(64);
const receiptId = 'c'.repeat(64);
const principal = { source: 'server_session', authenticated: true,
  activeTenantId: '10', user: { id: 2, role: 'manager', client_id: 10, active: true } };
const intent = { target: { kind: 'artifact', id: 'lwd:one' }, disposition: 'redaction',
  scope: { artifacts: [{ artifactId: 'lwd:one', expectedRevisionId: revisionId }],
    recipientRef: '30000000-0000-4000-8000-000000000001' },
  legalBasisRef: 'case-basis-1', governingAuthorizationRef: 'review-1',
  correlationId: 'case-1', idempotencyKey: 'request-1' };
const at = '2026-12-14T00:00:00.000Z';
const request = () => createErasureRequest({ principal, intent, requestedAt: at }).request;
function evidenceFor(req = request()) {
  return { source: 'trusted_server_evidence', tenantId: '10',
    actor: { id: '2', role: 'manager', active: true, clientId: 10 },
    tenant: { active: true, operatorSwitchable: true },
    records: [{ tenantId: '10', artifactId: 'lwd:one',
      recipientRef: intent.scope.recipientRef, currentRevisionId: revisionId,
      revisions: [{ revisionId, contentDigest }], reviewReceiptIds: [receiptId] }],
    legalHold: { status: 'clear' }, concurrency: { status: 'clear' },
    legalDecision: { status: 'approved', tenantId: '10',
      requestDigest: req.requestDigest, governingAuthorizationRef: req.governingAuthorizationRef,
      legalBasisRef: req.legalBasisRef },
    // Synthetic future policy evidence exercises planning; no approved policy exists in 004I.
    policy: { status: 'approved', version: 'future-reviewed-policy-1', tenantId: '10',
      requestDigest: req.requestDigest, permittedDispositions: ['redaction'] },
    retention: { status: 'released', policyVersion: 'future-reviewed-policy-1' },
    backup: { status: 'covered' },
    audit: { status: 'minimum_evidence_approved' } };
}
const check = (evidence, req = request()) => evaluateErasureEligibility({ request: req, evidence });

test('004I retention catalog contains all eight blocked, unresolved categories', () => {
  assert.deepEqual(Object.keys(RETENTION_POLICY.categories).sort(), [
    'active_draft', 'abandoned_draft', 'superseded_revision', 'current_revision',
    'review_receipt', 'audit_record', 'recipient_evidence_snapshot',
    'tenant_closure_record'].sort());
  assert.equal(RETENTION_POLICY.automaticExpiry, false);
  assert.equal(RETENTION_POLICY.automaticDeletion, false);
  for (const category of Object.values(RETENTION_POLICY.categories)) {
    assert.ok(category.owner && category.trigger && category.recoveryRequirement);
    assert.equal(category.durationDays, null);
    assert.equal(category.durationStatus, 'unresolved');
    assert.equal(category.policyState, 'blocked_pending_final_policy');
    assert.equal(category.legalHold, 'clearance_required_unknown_blocks');
    assert.deepEqual(category.currentlyPermittedDispositions, []);
    assert.ok(category.minimumEvidence.length);
  }
  assert.deepEqual(RETENTION_POLICY.categories.tenant_closure_record.futureCandidateDispositions, []);
  assert.ok(Object.isFrozen(RETENTION_POLICY.categories.current_revision));
});

test('004I request is a non-executing identity-bound intent, never legal authority', () => {
  const made = createErasureRequest({ principal, intent, requestedAt: at });
  assert.equal(made.ok, true);
  assert.equal(made.request.tenantId, '10');
  assert.equal(made.request.requestingActorId, '2');
  assert.equal(made.request.authority, 'none');
  assert.equal(made.request.executable, false);
  assert.ok(Object.isFrozen(made.request.scope.artifacts[0]));
  assert.equal(createErasureRequest({ principal,
    intent: { ...intent, tenantId: '11' }, requestedAt: at }).code, 'invalid_request_shape');
  assert.equal(createErasureRequest({ principal: { ...principal, source: 'client_body' },
    intent, requestedAt: at }).code, 'untrusted_or_unauthorized_principal');
  assert.equal(createErasureRequest({ principal: { ...principal, activeTenantId: '11' },
    intent, requestedAt: at }).code, 'untrusted_or_unauthorized_principal');
  assert.equal(createErasureRequest({ principal: { ...principal,
    user: { ...principal.user, role: 'viewer' } }, intent, requestedAt: at }).ok, false);
  assert.equal(createErasureRequest({ principal: { ...principal,
    impersonation: { active: true } }, intent, requestedAt: at }).ok, false);
  assert.equal(createErasureRequest({ principal, intent,
    requestedAt: 'tomorrow' }).code, 'invalid_request_shape');
});

test('004I unknown and mismatched evidence fail closed before planning', () => {
  assert.equal(evaluateErasureEligibility({ request: request() }).state, STATES.EVIDENCE);
  assert.equal(check({ ...evidenceFor(), source: 'client_body' }).state, STATES.EVIDENCE);
  assert.equal(check({ ...evidenceFor(), tenantId: '11' }).state, STATES.BLOCKED);
  assert.equal(check({ ...evidenceFor(), actor: { ...evidenceFor().actor, role: 'viewer' } }).state,
    STATES.BLOCKED);
  assert.equal(check({ ...evidenceFor(), records: [] }).state, STATES.EVIDENCE);
  assert.equal(check({ ...evidenceFor(), records: [{ ...evidenceFor().records[0],
    tenantId: '11' }] }).state, STATES.BLOCKED);
  assert.equal(check({ ...evidenceFor(), records: [{ ...evidenceFor().records[0],
    recipientRef: 'wrong' }] }).state, STATES.BLOCKED);
  assert.equal(check({ ...evidenceFor(), records: [{ ...evidenceFor().records[0],
    currentRevisionId: 'd'.repeat(64) }] }).reasons[0], 'stale_revision');
  assert.equal(check({ ...evidenceFor(), records: [{ ...evidenceFor().records[0],
    revisions: null }] }).state, STATES.EVIDENCE);
  assert.equal(check({ ...evidenceFor(), records: [{ ...evidenceFor().records[0],
    revisions: [] }] }).reasons[0], 'history_inventory_incomplete');
  assert.equal(check(evidenceFor(), { ...request(), authority: 'execution' }).state, STATES.BLOCKED);
});

test('004I legal hold, legal decision and retention obligations are distinct blockers', () => {
  assert.equal(check({ ...evidenceFor(), legalHold: { status: 'active' } }).reasons[0], 'legal_hold');
  assert.equal(check({ ...evidenceFor(), legalHold: { status: 'unknown' } }).state, STATES.EVIDENCE);
  assert.equal(check({ ...evidenceFor(), legalDecision: { status: 'pending' } }).state,
    STATES.LEGAL_REVIEW);
  assert.equal(check({ ...evidenceFor(), legalDecision: { status: 'denied' } }).state,
    STATES.BLOCKED);
  assert.equal(check({ ...evidenceFor(), legalDecision: { ...evidenceFor().legalDecision,
    requestDigest: 'd'.repeat(64) } }).reasons[0], 'legal_decision_binding_mismatch');
  assert.equal(check({ ...evidenceFor(), policy: undefined }).reasons[0],
    'interim_policy_blocks_disposition');
  assert.equal(check({ ...evidenceFor(), policy: { ...evidenceFor().policy,
    version: RETENTION_POLICY.version } }).state, STATES.BLOCKED);
  assert.equal(check({ ...evidenceFor(), policy: { ...evidenceFor().policy,
    permittedDispositions: ['erasure'] } }).state, STATES.BLOCKED);
  assert.equal(check({ ...evidenceFor(), retention: { status: 'required' } }).state,
    STATES.BLOCKED);
  assert.equal(check({ ...evidenceFor(), retention: { status: 'unknown' } }).state,
    STATES.LEGAL_REVIEW);
});

test('004I backup, audit, tenant closure and concurrent work must be resolved', () => {
  assert.equal(check({ ...evidenceFor(), concurrency: { status: 'pending' } }).reasons[0],
    'concurrent_revision_or_review');
  assert.equal(check({ ...evidenceFor(), concurrency: { status: 'unknown' } }).state,
    STATES.EVIDENCE);
  assert.equal(check({ ...evidenceFor(), backup: { status: 'unresolved' } }).state,
    STATES.EVIDENCE);
  assert.equal(check({ ...evidenceFor(), backup: { status: 'blocked' } }).state,
    STATES.BLOCKED);
  assert.equal(check({ ...evidenceFor(), audit: { status: 'unresolved' } }).state,
    STATES.LEGAL_REVIEW);
  assert.equal(check({ ...evidenceFor(), tenant: { active: false,
    operatorSwitchable: false } }).state, STATES.BLOCKED);
});

test('004I eligible is still a non-executable quarantine plan with original digests', () => {
  const req = request(); const evidence = evidenceFor(req);
  const before = structuredClone(evidence);
  const plan = check(evidence, req);
  assert.equal(plan.state, STATES.ELIGIBLE);
  assert.equal(plan.quarantine, 'required_unapplied');
  assert.equal(plan.authority, 'none');
  assert.equal(plan.executable, false);
  assert.equal(plan.mutationPermitted, false);
  assert.equal(plan.integrity.historicalDigestRecomputation, false);
  assert.equal(plan.integrity.originalCommitments[0].originalContentDigest, contentDigest);
  assert.deepEqual(plan.integrity.reviewReceiptIds, [receiptId]);
  assert.equal(plan.integrity.reviewApplicabilityAfterDisposition, 'none');
  assert.equal(plan.integrity.currentReadinessAfterDisposition, 'unavailable');
  assert.equal(plan.integrity.newApproval, false);
  assert.equal(plan.integrity.sendAuthority, false);
  assert.deepEqual(evidence, before);
  assert.ok(Object.isFrozen(plan.integrity.originalCommitments[0]));
});

test('004I recipient-subject scope must enumerate exact same-tenant artifacts', () => {
  const subjectIntent = { ...intent,
    target: { kind: 'recipient_subject', id: intent.scope.recipientRef },
    scope: { recipientRef: intent.scope.recipientRef,
      artifacts: [{ artifactId: 'lwd:one', expectedRevisionId: revisionId },
        { artifactId: 'lwd:two', expectedRevisionId: null }] } };
  const made = createErasureRequest({ principal, intent: subjectIntent, requestedAt: at });
  assert.equal(made.ok, true);
  const records = [{ ...evidenceFor(made.request).records[0] },
    { tenantId: '10', artifactId: 'lwd:two', recipientRef: intent.scope.recipientRef,
      currentRevisionId: null, revisions: [], reviewReceiptIds: [] }];
  assert.equal(check({ ...evidenceFor(made.request), records }, made.request).state, STATES.ELIGIBLE);
  assert.equal(check({ ...evidenceFor(made.request), records: [records[0],
    { ...records[1], tenantId: '11' }] }, made.request).state, STATES.BLOCKED);
  assert.equal(check({ ...evidenceFor(made.request), records: [records[0], records[0]] },
    made.request).state, STATES.BLOCKED);
  assert.equal(createErasureRequest({ principal, intent: { ...subjectIntent,
    scope: { ...subjectIntent.scope, recipientRef: 'wrong' } }, requestedAt: at }).ok, false);
});

test('004I module has no database, network, AMO, outbound or mutation dependency', () => {
  const source = fs.readFileSync(path.join(__dirname, '../packages/living-workspace/',
    'GovernedDraftRetentionErasureContract.js'), 'utf8');
  assert.doesNotMatch(source, /require\(['"](?:pg|\.\.\/.*(?:db|Outbound|ExecutionApproval|Max))['"]\)/);
  assert.doesNotMatch(source, /\b(?:fetch|http\.request|https\.request|pool\.query|db\.query)\s*\(/);
  assert.equal(RETENTION_POLICY.automaticDeletion, false);
  assert.equal(check(evidenceFor()).mutationPermitted, false);
});
