'use strict';

const { withResearchProviderScope } = require('../utils/anchorResearchProviderPause');
const { evaluateEmailVerificationFreshness } = require('../utils/emailVerificationFreshness');

async function qualificationBlocksBouncerRefresh(pool, crm = {}, tenantId) {
  if (!pool) return false;
  const { latestDecision } = require('./acquisitionCandidateDecision');
  const candidateId = crm.candidate_id || crm.candidateId || crm.id;
  const decision = await latestDecision(pool, {
    tenantId: String(tenantId || crm.client_id || '10'),
    candidateId: candidateId != null ? String(candidateId) : null,
    prospectId: crm.id || crm.prospect_id,
  });
  return decision?.disposition === 'reject';
}

async function refreshEmailVerificationIfStale(pool, crm = {}, opts = {}) {
  const freshness = evaluateEmailVerificationFreshness(crm, opts);
  if (freshness.eligible) return { refreshed: false, freshness };
  if (!['verification_stale', 'verification_timestamp_missing', 'bouncer_provenance_missing'].includes(freshness.code)) {
    return { refreshed: false, freshness, skipped: true };
  }
  if (await qualificationBlocksBouncerRefresh(pool, crm, opts.tenantId)) {
    return { refreshed: false, freshness, skipped: true, code: 'qualification_rejected' };
  }
  const email = String(crm.email || '').trim().toLowerCase();
  if (!email || !pool) return { refreshed: false, freshness, reason: 'refresh_unavailable' };
  try {
    return await withResearchProviderScope(String(opts.tenantId || crm.client_id || '10'), async () => {
      const { verifyEmail } = require('../utils/emailVerifier');
      const prospectId = crm.id || crm.prospect_id || null;
      const result = await verifyEmail(email, {
        forceBouncer: true,
        tenantId: opts.tenantId || '10',
        prospectId,
      });
      if (!result?.valid) {
        return { refreshed: true, accepted: false, freshness, verifier: result };
      }
      const vendor = String(result.vendor || result.method || '').toLowerCase();
      if (!vendor.includes('bouncer')) {
        return { refreshed: true, accepted: false, freshness, verifier: result, reason: 'non_bouncer_verifier' };
      }
      const verifiedAt = new Date().toISOString();
      const bouncerMeta = {
        email_verification_provider: 'bouncer',
        bouncer_verified_at: verifiedAt,
      };
      const update = await pool.query(
        `UPDATE prospects SET email_verified = true, email_status = $2, email_verification_method = $3,
          verified_at = $4::timestamptz, verifier_checked_at = $4::timestamptz,
          acquisition_metadata = COALESCE(acquisition_metadata, '{}'::jsonb) || $6::jsonb
         WHERE id = $1 AND client_id = $5`,
        [
          prospectId,
          result.status === 'valid' || result.valid ? 'valid' : (result.status || 'valid'),
          'bouncer',
          verifiedAt,
          Number(opts.tenantId || crm.client_id || 10),
          JSON.stringify(bouncerMeta),
        ],
      );
      if (update.rowCount !== 1) {
        return { refreshed: false, accepted: false, freshness, reason: 'verification_update_not_applied' };
      }
      const updatedCrm = {
        ...crm,
        email_verified: true,
        email_status: result.status || 'valid',
        email_verification_provider: 'bouncer',
        email_verification_method: 'bouncer',
        verified_at: verifiedAt,
        verifier_checked_at: verifiedAt,
        email_verified_at: verifiedAt,
      };
      return {
        refreshed: true,
        accepted: true,
        freshness: evaluateEmailVerificationFreshness(updatedCrm, opts),
        verifier: result,
      };
    });
  } catch (error) {
    return { refreshed: false, freshness, error: error.code || error.message };
  }
}

module.exports = {
  refreshEmailVerificationIfStale,
  qualificationBlocksBouncerRefresh,
};