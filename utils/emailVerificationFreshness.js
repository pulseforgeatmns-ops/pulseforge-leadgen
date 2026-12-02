'use strict';

const DEFAULT_MAX_AGE_DAYS = 30;

function parseInstant(value) {
  if (!value) return null;
  const ts = Date.parse(value);
  return Number.isFinite(ts) ? ts : null;
}

function evaluateEmailVerificationFreshness(crm = {}, { now = Date.now(), maxAgeDays = DEFAULT_MAX_AGE_DAYS } = {}) {
  const provider = String(crm.email_verification_provider || crm.verification_provider || '').toLowerCase();
  const status = String(crm.email_status || crm.email_verified_status || '').toLowerCase();
  const verifiedAt = parseInstant(crm.email_verified_at || crm.verification_checked_at || crm.bouncer_verified_at);
  const mxOnly = status === 'mx' || provider === 'mx_only' || crm.email_verified_mx_only === true;
  const bouncerOk = provider.includes('bouncer') || status === 'valid' || status === 'deliverable';
  if (mxOnly && !bouncerOk) {
    return {
      eligible: false,
      code: 'mx_only_not_bouncer',
      provider: provider || 'mx_only',
      verifiedAt: verifiedAt ? new Date(verifiedAt).toISOString() : null,
    };
  }
  if (!verifiedAt) {
    return {
      eligible: false,
      code: 'verification_timestamp_missing',
      provider: provider || null,
      verifiedAt: null,
    };
  }
  const ageMs = now - verifiedAt;
  const maxMs = maxAgeDays * 86400000;
  if (ageMs > maxMs) {
    return {
      eligible: false,
      code: 'verification_stale',
      provider: provider || null,
      verifiedAt: new Date(verifiedAt).toISOString(),
      ageDays: Math.floor(ageMs / 86400000),
      maxAgeDays,
    };
  }
  if (!bouncerOk && status !== 'verified' && crm.email_verified !== true) {
    return {
      eligible: false,
      code: 'verification_not_confirmed',
      provider: provider || null,
      verifiedAt: new Date(verifiedAt).toISOString(),
    };
  }
  return {
    eligible: true,
    code: null,
    provider: provider || (bouncerOk ? 'bouncer' : 'unknown'),
    verifiedAt: new Date(verifiedAt).toISOString(),
    ageDays: Math.floor(ageMs / 86400000),
    maxAgeDays,
  };
}

module.exports = {
  DEFAULT_MAX_AGE_DAYS,
  evaluateEmailVerificationFreshness,
};