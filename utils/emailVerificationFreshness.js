'use strict';

const DEFAULT_MAX_AGE_DAYS = 30;
const BOUNCER_OK_STATUSES = new Set(['valid', 'deliverable', 'verified']);

function parseInstant(value) {
  if (!value) return null;
  const ts = value instanceof Date ? value.getTime() : Date.parse(value);
  return Number.isFinite(ts) ? ts : null;
}

function hasExplicitBouncerProvenance(crm = {}) {
  const provider = String(crm.email_verification_provider || crm.verification_provider || '').toLowerCase();
  const method = String(crm.email_verification_method || '').toLowerCase();
  if (provider.includes('bouncer') || method.includes('bouncer')) return true;
  if (crm.bouncer_verified_at || crm.bouncer_receipt) return true;
  const enrichment = crm.enrichment_provenance?.email || crm.enrichment_provenance?.verification;
  if (enrichment && String(enrichment.vendor || enrichment.provider || '').toLowerCase().includes('bouncer')) {
    return true;
  }
  return false;
}

function evaluateEmailVerificationFreshness(crm = {}, { now = Date.now(), maxAgeDays = DEFAULT_MAX_AGE_DAYS } = {}) {
  const status = String(crm.email_status || crm.email_verified_status || '').toLowerCase();
  const verifiedAt = parseInstant(crm.email_verified_at || crm.verification_checked_at || crm.bouncer_verified_at
    || crm.verified_at || crm.verifier_checked_at);
  const mxOnly = status === 'mx' || crm.email_verified_mx_only === true
    || String(crm.email_verification_method || '').toLowerCase() === 'mx_only';

  if (mxOnly) {
    return {
      eligible: false,
      code: 'mx_only_not_bouncer',
      provider: 'mx_only',
      verifiedAt: verifiedAt ? new Date(verifiedAt).toISOString() : null,
    };
  }

  if (!hasExplicitBouncerProvenance(crm)) {
    return {
      eligible: false,
      code: 'bouncer_provenance_missing',
      provider: null,
      verifiedAt: verifiedAt ? new Date(verifiedAt).toISOString() : null,
    };
  }

  if (!verifiedAt) {
    return {
      eligible: false,
      code: 'verification_timestamp_missing',
      provider: 'bouncer',
      verifiedAt: null,
    };
  }

  if (verifiedAt > now) {
    return {
      eligible: false,
      code: 'verification_timestamp_future',
      provider: 'bouncer',
      verifiedAt: new Date(verifiedAt).toISOString(),
    };
  }

  const ageMs = now - verifiedAt;
  const maxMs = maxAgeDays * 86400000;
  if (ageMs > maxMs) {
    return {
      eligible: false,
      code: 'verification_stale',
      provider: 'bouncer',
      verifiedAt: new Date(verifiedAt).toISOString(),
      ageDays: Math.floor(ageMs / 86400000),
      maxAgeDays,
    };
  }

  if (!BOUNCER_OK_STATUSES.has(status)) {
    return {
      eligible: false,
      code: 'verification_not_confirmed',
      provider: 'bouncer',
      verifiedAt: new Date(verifiedAt).toISOString(),
    };
  }

  if (crm.email_verified === false) {
    return {
      eligible: false,
      code: 'verification_rejected',
      provider: 'bouncer',
      verifiedAt: new Date(verifiedAt).toISOString(),
    };
  }

  return {
    eligible: true,
    code: null,
    provider: 'bouncer',
    verifiedAt: new Date(verifiedAt).toISOString(),
    ageDays: Math.floor(ageMs / 86400000),
    maxAgeDays,
  };
}

module.exports = {
  DEFAULT_MAX_AGE_DAYS,
  evaluateEmailVerificationFreshness,
  hasExplicitBouncerProvenance,
};