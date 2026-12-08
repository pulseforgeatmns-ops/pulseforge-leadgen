'use strict';

const fs = require('node:fs');
const path = require('node:path');
const { PRICING_MAX_AGE_DAYS } = require('./limits');

const DEFAULT_ATTESTATION = path.join(__dirname, 'config', 'pricing.attestation.json');

class PricingError extends Error {
  constructor(code, detail) { super(code); this.code = code; this.detail = detail || null; }
}

function loadAttestation(file = DEFAULT_ATTESTATION) {
  let raw;
  try { raw = JSON.parse(fs.readFileSync(file, 'utf8')); } catch { throw new PricingError('pricing_attestation_unreadable'); }
  if (!raw || typeof raw !== 'object' || !Array.isArray(raw.entries)) throw new PricingError('pricing_attestation_malformed');
  return raw;
}

/**
 * Pricing is never inferred. An entry must name the exact model id, carry a
 * https source, a verifier and a verification date inside the freshness window,
 * and give positive finite USD-per-million-token rates.
 */
function resolvePricing(cohort, { attestation = loadAttestation(), now = new Date() } = {}) {
  const entry = attestation.entries.find((e) => e && e.cohortId === cohort.cohortId && e.modelId === cohort.modelId);
  if (!cohort.modelId) throw new PricingError('model_id_missing', cohort.cohortId);
  if (!entry) throw new PricingError('pricing_not_attested', cohort.cohortId);
  const rates = [entry.inputUsdPerMTok, entry.outputUsdPerMTok];
  if (!rates.every((r) => typeof r === 'number' && Number.isFinite(r) && r > 0)) throw new PricingError('pricing_rates_invalid', cohort.cohortId);
  if (typeof entry.sourceUrl !== 'string' || !/^https:\/\//.test(entry.sourceUrl)) throw new PricingError('pricing_source_missing', cohort.cohortId);
  if (!entry.verifiedBy || typeof entry.verifiedBy !== 'string') throw new PricingError('pricing_verifier_missing', cohort.cohortId);
  const verified = Date.parse(entry.verifiedAt);
  if (!Number.isFinite(verified)) throw new PricingError('pricing_date_invalid', cohort.cohortId);
  const ageDays = (now.getTime() - verified) / 86_400_000;
  if (ageDays < 0 || ageDays > PRICING_MAX_AGE_DAYS) throw new PricingError('pricing_stale', `${cohort.cohortId}:${ageDays.toFixed(1)}d`);
  return Object.freeze({ cohortId: cohort.cohortId, modelId: cohort.modelId, inputUsdPerMTok: entry.inputUsdPerMTok,
    outputUsdPerMTok: entry.outputUsdPerMTok, sourceUrl: entry.sourceUrl, verifiedAt: entry.verifiedAt, verifiedBy: entry.verifiedBy });
}

function costUsd(pricing, inputTokens, outputTokens) {
  return (inputTokens * pricing.inputUsdPerMTok + outputTokens * pricing.outputUsdPerMTok) / 1e6;
}

module.exports = { PricingError, loadAttestation, resolvePricing, costUsd, DEFAULT_ATTESTATION };
