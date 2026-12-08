'use strict';
const assert = require('node:assert/strict');
const test = require('node:test');
const { VERSION, hashStatement, evaluateEvidenceAuthority } = require('../evidence/authorityContract');

const SOURCE_HASH = 'a'.repeat(64);
const NOW = '2026-12-08T12:00:00.000Z';
function fixture() {
  return {
    version: VERSION, evidenceId: 'ev-1', tenantId: '10', candidateId: 'candidate-1',
    source: { system: 'scout', recordId: 'page-1', snapshotId: 'snapshot-1', contentSha256: SOURCE_HASH },
    claim: { statement: 'Example Manufacturing opened a facility.', statementSha256: hashStatement('Example Manufacturing opened a facility.') },
    verification: { status: 'verified', authority: 'scout-evidence-verifier', methodVersion: 'v1',
      verifiedAt: '2026-12-07T12:00:00.000Z', sourceSha256: SOURCE_HASH },
    freshness: { expiresAt: '2026-12-31T00:00:00.000Z' },
    event: { id: 'event-1', status: 'active', statusVerifiedAt: '2026-12-07T12:00:00.000Z' },
  };
}
const context = () => ({ tenantId: '10', candidateId: 'candidate-1', now: NOW,
  currentSourceSha256: SOURCE_HASH,
  currentVerification: { evidenceId: 'ev-1', tenantId: '10', candidateId: 'candidate-1',
    sourceSha256: SOURCE_HASH, status: 'verified', verifiedAt: '2026-12-07T12:00:00.000Z' },
  currentEvent: { id: 'event-1', tenantId: '10', candidateId: 'candidate-1',
    status: 'active', statusVerifiedAt: '2026-12-08T10:00:00.000Z' } });

test('accepts a bound verified source and current event', () => {
  assert.deepEqual(evaluateEvidenceAuthority(fixture(), context()), { ok: true, code: null });
});
test('rejects cross-tenant evidence', () => {
  const row = fixture(); row.tenantId = '11';
  assert.equal(evaluateEvidenceAuthority(row, context()).code, 'evidence_tenant_mismatch');
});
test('rejects a candidate identity mismatch', () => {
  const row = fixture(); row.candidateId = 'candidate-2';
  assert.equal(evaluateEvidenceAuthority(row, context()).code, 'evidence_candidate_mismatch');
});
test('rejects changed source content and modified claims', () => {
  assert.equal(evaluateEvidenceAuthority(fixture(), { ...context(), currentSourceSha256: 'b'.repeat(64) }).code,
    'evidence_source_changed');
  const row = fixture(); row.claim.statement = 'A different event happened.';
  assert.equal(evaluateEvidenceAuthority(row, context()).code, 'evidence_claim_integrity_invalid');
});
test('rejects revoked verification', () => {
  const row = fixture(); row.verification.revokedAt = '2026-12-08T09:00:00.000Z';
  assert.equal(evaluateEvidenceAuthority(row, context()).code, 'evidence_verification_not_current');
});
test('rejects a later revocation despite a stored verified verdict', () => {
  const ctx = context(); ctx.currentVerification.status = 'revoked';
  ctx.currentVerification.revokedAt = '2026-12-08T09:00:00.000Z';
  assert.equal(evaluateEvidenceAuthority(fixture(), ctx).code, 'evidence_verification_not_current');
});
test('rejects a verification authority resolved for another tenant', () => {
  const ctx = context(); ctx.currentVerification.tenantId = '11';
  assert.equal(evaluateEvidenceAuthority(fixture(), ctx).code, 'evidence_verification_authority_missing');
});
test('rejects cancelled authoritative event', () => {
  const ctx = context(); ctx.currentEvent.status = 'cancelled';
  assert.equal(evaluateEvidenceAuthority(fixture(), ctx).code, 'evidence_event_not_active');
});
test('rejects an event status resolved for another tenant', () => {
  const ctx = context(); ctx.currentEvent.tenantId = '11';
  assert.equal(evaluateEvidenceAuthority(fixture(), ctx).code, 'evidence_event_authority_missing');
});
test('rejects expired evidence', () => {
  const row = fixture(); row.freshness.expiresAt = '2026-12-08T11:59:59.000Z';
  assert.equal(evaluateEvidenceAuthority(row, context()).code, 'evidence_expired');
});
test('verified evidence makes no editorial inclusion decision', () => {
  const result = evaluateEvidenceAuthority(fixture(), context());
  assert.deepEqual(Object.keys(result), ['ok', 'code']);
});
