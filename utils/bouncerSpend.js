'use strict';

const BOUNCER_VERIFY_URL = 'https://api.usebouncer.com/v1.1/email/verify';

async function meteredBouncerEmailVerify({
  email,
  tenantId,
  apiKey,
  fetchImpl,
  signal,
  spend,
} = {}) {
  require('../services/anchorTriggerEventResearchBudget').assertContactEnrichmentProviderAllowed('bouncer');
  const baseSpend = spend || require('./apiSpendControl');
  const budgetMod = require('../services/anchorTriggerEventResearchBudget');
  const { reserveApiCall, settleApiCall, ApiSpendError } = budgetMod.wrapSpendControl(baseSpend);
  const fetch = fetchImpl || globalThis.fetch;
  if (typeof fetch !== 'function') throw new Error('fetch_unavailable');
  const normalized = String(email || '').trim().toLowerCase();
  const reservationId = await reserveApiCall({
    provider: 'bouncer',
    agentName: 'email_verifier',
    tenantId,
    operation: 'email.verify',
    pricingBasis: 'bouncer_credit',
    requireRequestLimits: true,
  }, spend?.db ? { db: spend.db } : {});
  const verifyUrl = new URL(BOUNCER_VERIFY_URL);
  verifyUrl.searchParams.set('email', normalized);
  try {
    const response = await fetch(verifyUrl.toString(), {
      method: 'GET',
      headers: { 'x-api-key': apiKey },
      signal,
    });
    const raw = await response.json().catch(() => ({
      status: 'unknown',
      reason: 'invalid_json_response',
      http_status: response.status,
    }));
    await settleApiCall(reservationId, {
      status: response.ok ? 'ok' : 'error',
      httpStatus: response.status,
      usage: { email: normalized },
    }, spend?.db ? { db: spend.db } : {}).catch(() => {});
    return { response, raw };
  } catch (err) {
    const hasResponse = Boolean(err && err.response);
    await settleApiCall(reservationId, {
      status: hasResponse ? 'error' : 'uncertain',
      httpStatus: hasResponse ? err.response.status : undefined,
    }, spend?.db ? { db: spend.db } : {}).catch(() => {});
    if (err instanceof ApiSpendError) throw err;
    throw err;
  }
}

module.exports = { meteredBouncerEmailVerify, BOUNCER_VERIFY_URL };