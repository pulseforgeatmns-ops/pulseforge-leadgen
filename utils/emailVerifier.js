const { withResearchProviderScope, assertResearchProviderAllowed, rethrowResearchProviderControl, resolveScopedTenantId } = require('./anchorResearchProviderPause');
const { ApiSpendError } = require('./apiSpendControl');
const { meteredBouncerEmailVerify } = require('./bouncerSpend');
const pool = require('../db');
const { validateEmail } = require('./emailValidation');
const CACHE_TTL_MS = 24 * 60 * 60 * 1000;
const TIMEOUT_MS = 5000;
const cache = new Map();

let fetchOverride = null;
let logOverride = null;

function normalizeEmail(email) {
  return String(email || '').trim().toLowerCase();
}

function getRawStatus(raw) {
  return String(raw?.status || '').trim().toLowerCase();
}

function getRawReason(raw) {
  return String(raw?.reason || raw?.reason_code || raw?.verdict_reason || '').trim().toLowerCase();
}

function mapBouncerResponse(raw) {
  const rawStatus = getRawStatus(raw);
  const reason = getRawReason(raw);

  if (rawStatus === 'deliverable') {
    return { status: 'valid', valid: true, reason: reason || 'deliverable', raw, vendor: 'bouncer' };
  }

  if (rawStatus === 'undeliverable') {
    return { status: 'invalid', valid: false, reason: reason || 'undeliverable', raw, vendor: 'bouncer' };
  }

  if (rawStatus === 'risky') {
    if (reason === 'accept_all' || reason === 'catch_all') {
      return { status: 'catchall', valid: false, reason: reason || 'accept_all', raw, vendor: 'bouncer' };
    }
    return { status: 'risky', valid: false, reason: reason || 'risky', raw, vendor: 'bouncer' };
  }

  return { status: 'unknown', valid: false, reason: reason || rawStatus || 'unknown', raw, vendor: 'bouncer' };
}

async function logVerifierCall({ email, status, raw, durationMs, prospectId = null }) {
  const method = raw?.method || raw?.vendor || 'unknown';
  console.log(`[EmailVerifier] method=${method} status=${status} email=${email} duration_ms=${durationMs}`);

  if (logOverride) return logOverride({ email, status, raw, durationMs, method, prospectId });

  try {
    await pool.query(`
      INSERT INTO verifier_call_log (vendor, email, status, response_payload, duration_ms, prospect_id)
      VALUES ($1, $2, $3, $4::jsonb, $5, $6)
    `, [method, email, status, JSON.stringify(raw || null), durationMs, prospectId || null]);
  } catch (err) {
    rethrowResearchProviderControl(err);
    console.error(`[EmailVerifier] verifier_call_log insert failed: ${err.message}`);
  }
}

function getCached(email) {
  const cached = cache.get(email);
  if (!cached) return null;
  if (Date.now() - cached.cachedAt > CACHE_TTL_MS) {
    cache.delete(email);
    return null;
  }
  return { ...cached.result, cached: true };
}

function setCached(email, result) {
  cache.set(email, { cachedAt: Date.now(), result });
}

function isBouncerEnabled() {
  return String(process.env.BOUNCER_ENABLED || '').toLowerCase() === 'true';
}

function mapMxResponse(validation) {
  const method = validation.isRole ? 'mx_lookup_role' : 'mx_lookup';
  const status = validation.valid ? (validation.isRole ? 'role' : 'valid') : 'invalid';
  const reason = validation.valid ? validation.reason : validation.reason || 'mx_lookup_failed';

  return {
    status,
    valid: validation.valid && !validation.isRole,
    reason,
    raw: {
      status,
      reason,
      method,
      is_role: validation.isRole,
    },
    vendor: method,
    method,
  };
}

async function verifyWithMx(normalizedEmail, startedAt) {
  const validation = await validateEmail(normalizedEmail);
  const result = mapMxResponse(validation);
  await logVerifierCall({
    email: normalizedEmail,
    status: result.status,
    raw: result.raw,
    durationMs: Date.now() - startedAt,
  });
  return result;
}

async function verifyEmail(email, options = {}) {
  const tenants = [options?.tenantId, options?.clientId, options?.client_id].filter(value => value != null);
  return withResearchProviderScope(tenants[0], () => {
    for (const tenant of tenants) assertResearchProviderAllowed('bouncer', tenant);
    return verifyEmailScoped(email, options);
  });
}

async function verifyEmailScoped(email, options = {}) {
  assertResearchProviderAllowed('bouncer');
  const prospectId = options.prospectId || options.prospect_id || null;
  const normalizedEmail = normalizeEmail(email);
  if (!normalizedEmail || !normalizedEmail.includes('@')) {
    const result = {
      status: 'invalid',
      valid: false,
      reason: 'invalid_format',
      raw: { status: 'invalid', reason: 'invalid_format', method: 'mx_lookup' },
      vendor: 'mx_lookup',
      method: 'mx_lookup',
    };
    await logVerifierCall({
      email: normalizedEmail || String(email || ''),
      status: result.status,
      raw: result.raw,
      durationMs: 0,
      prospectId,
    });
    return result;
  }

  const cached = getCached(normalizedEmail);
  if (cached) {
    await logVerifierCall({
      email: normalizedEmail,
      status: cached.status,
      raw: { ...(cached.raw || {}), cached: true },
      durationMs: 0,
      prospectId,
    });
    return cached;
  }

  const startedAt = Date.now();

  const paidGate = require('./replenishmentPaidVerification').replenishmentPaidVerificationGate(
    normalizedEmail,
    options,
  );
  if (!paidGate.allowed) {
    const blocked = require('./replenishmentPaidVerification').replenishmentVerificationBlockedResult(
      paidGate.reason,
      { method: 'bouncer' },
    );
    await logVerifierCall({
      email: normalizedEmail,
      status: blocked.status,
      raw: blocked.raw,
      durationMs: 0,
      prospectId,
    });
    return blocked;
  }

  if (!isBouncerEnabled()) {
    const result = await verifyWithMx(normalizedEmail, startedAt);
    setCached(normalizedEmail, result);
    return result;
  }

  const apiKey = process.env.BOUNCER_API_KEY;
  if (!apiKey) {
    const result = await verifyWithMx(normalizedEmail, startedAt);
    setCached(normalizedEmail, result);
    return result;
  }

  const controller = new AbortController();
  const timeout = setTimeout(() => controller.abort(), TIMEOUT_MS);
  let raw = null;

  try {
    const fetchImpl = fetchOverride || globalThis.fetch;
    assertResearchProviderAllowed('bouncer');
    const tenantId = resolveScopedTenantId(options.tenantId ?? options.clientId ?? options.client_id);
    const { response, raw: body } = await meteredBouncerEmailVerify({
      email: normalizedEmail,
      tenantId,
      apiKey,
      fetchImpl,
      signal: controller.signal,
    });
    raw = body;

    if (!response.ok) {
      raw = {
        ...raw,
        status: raw.status || 'unknown',
        reason: raw.reason || 'http_error',
        http_status: response.status,
      };
    }

    const result = response.ok
      ? mapBouncerResponse(raw)
      : { status: 'unknown', valid: false, reason: raw.reason || 'http_error', raw, vendor: 'bouncer' };

    result.method = result.vendor;
    await logVerifierCall({
      email: normalizedEmail,
      status: result.status,
      raw: { ...raw, method: result.method },
      durationMs: Date.now() - startedAt,
      prospectId,
    });
    setCached(normalizedEmail, result);
    return result;
  } catch (err) {
    rethrowResearchProviderControl(err);
    if (err instanceof ApiSpendError) {
      const reason = err.code || 'api_spend_denied';
      raw = { status: 'unknown', reason, method: 'bouncer', spend_denied: true };
      const result = { status: 'unknown', valid: false, reason, raw, vendor: 'bouncer', method: 'bouncer' };
      await logVerifierCall({
        email: normalizedEmail,
        status: result.status,
        raw,
        durationMs: Date.now() - startedAt,
        prospectId,
      });
      return result;
    }
    const reason = err?.name === 'AbortError' ? 'verifier_timeout' : 'verifier_timeout';
    raw = { status: 'unknown', reason, error: err?.message || reason, method: 'bouncer' };
    const result = { status: 'unknown', valid: false, reason, raw, vendor: 'bouncer', method: 'bouncer' };
    await logVerifierCall({
      email: normalizedEmail,
      status: result.status,
      raw,
      durationMs: Date.now() - startedAt,
      prospectId,
    });
    setCached(normalizedEmail, result);
    return result;
  } finally {
    clearTimeout(timeout);
  }
}

function clearVerifierCache() {
  cache.clear();
}

function setTestHooks({ fetchImpl, logImpl } = {}) {
  fetchOverride = fetchImpl || null;
  logOverride = logImpl || null;
}

module.exports = {
  verifyEmail,
  clearVerifierCache,
  mapBouncerResponse,
  _test: {
    setTestHooks,
  },
};
