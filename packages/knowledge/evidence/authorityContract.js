'use strict';

// Shared, versioned evidence authority shape. This module is pure and has no
// persistence, provider, qualification, or publication capability.
const { createHash } = require('node:crypto');

const VERSION = 'pulseforge.evidence-authority.v1';
const SHA256 = /^[a-f0-9]{64}$/;
const text = value => typeof value === 'string' ? value.trim() : '';
const validTime = value => text(value) && Number.isFinite(Date.parse(value));
const hashStatement = statement => createHash('sha256').update(text(statement)).digest('hex');

function evaluateEvidenceAuthority(record, context = {}) {
  const fail = code => ({ ok: false, code });
  if (!record || record.version !== VERSION) return fail('evidence_contract_version_invalid');
  const tenantId = text(context.tenantId);
  const candidateId = text(context.candidateId);
  if (!tenantId || !candidateId) return fail('evidence_scope_required');
  if (text(record.tenantId) !== tenantId) return fail('evidence_tenant_mismatch');
  if (text(record.candidateId) !== candidateId) return fail('evidence_candidate_mismatch');
  if (!text(record.evidenceId) || !text(record.source?.system) ||
      !text(record.source?.recordId) || !text(record.source?.snapshotId) ||
      !SHA256.test(text(record.source?.contentSha256))) return fail('evidence_source_reference_invalid');
  if (!text(record.claim?.statement) || !SHA256.test(text(record.claim?.statementSha256)) ||
      hashStatement(record.claim.statement) !== record.claim.statementSha256) return fail('evidence_claim_integrity_invalid');
  if (record.verification?.status !== 'verified' || !text(record.verification?.authority) ||
      !text(record.verification?.methodVersion) || !validTime(record.verification?.verifiedAt) ||
      record.verification.revokedAt) return fail('evidence_verification_not_current');
  // Re-read authority: an old stored verdict cannot overrule a revocation.
  const currentVerification = context.currentVerification;
  if (!currentVerification || text(currentVerification.evidenceId) !== record.evidenceId ||
      text(currentVerification.tenantId) !== tenantId ||
      text(currentVerification.candidateId) !== candidateId ||
      currentVerification.sourceSha256 !== record.source.contentSha256 ||
      !validTime(currentVerification.verifiedAt))
    return fail('evidence_verification_authority_missing');
  if (currentVerification.status !== 'verified' || currentVerification.revokedAt)
    return fail('evidence_verification_not_current');
  if (record.verification.sourceSha256 !== record.source.contentSha256) return fail('evidence_source_changed');
  // This digest must come from the authorized snapshot resolver, not the claim.
  if (!SHA256.test(text(context.currentSourceSha256)) ||
      context.currentSourceSha256 !== record.source.contentSha256)
    return fail('evidence_source_changed');
  const now = Date.parse(context.now || new Date().toISOString());
  if (!Number.isFinite(now) || Date.parse(record.verification.verifiedAt) > now ||
      Date.parse(currentVerification.verifiedAt) > now ||
      !validTime(record.freshness?.expiresAt) || Date.parse(record.freshness.expiresAt) <= now)
    return fail('evidence_expired');
  if (record.event != null) {
    if (!text(record.event.id) || !validTime(record.event.statusVerifiedAt) ||
        Date.parse(record.event.statusVerifiedAt) > now) return fail('evidence_event_status_invalid');
    if (record.event.status !== 'active') return fail('evidence_event_not_active');
    // Callers must resolve the latest status from the authoritative event source.
    const current = context.currentEvent;
    if (!current || text(current.id) !== record.event.id ||
        text(current.tenantId) !== tenantId || text(current.candidateId) !== candidateId ||
        !validTime(current.statusVerifiedAt) || Date.parse(current.statusVerifiedAt) > now)
      return fail('evidence_event_authority_missing');
    if (current.status !== 'active') return fail('evidence_event_not_active');
    if (Date.parse(current.statusVerifiedAt) < Date.parse(record.event.statusVerifiedAt))
      return fail('evidence_event_authority_stale');
  }
  return { ok: true, code: null };
}

module.exports = { VERSION, hashStatement, evaluateEvidenceAuthority };
