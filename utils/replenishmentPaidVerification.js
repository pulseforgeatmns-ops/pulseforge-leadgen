'use strict';

const { invalidOutreachEmailReason } = require('./emailGuard');
const {
  deferPaidVerificationBeforeBouncer,
  blockPaidVerificationBeforeBouncer,
} = require('./scoutUnenrichedQueueHygiene');

/**
 * Shared gate before metered Bouncer (tenant replenishment paths).
 * Returns { allowed: true } or { allowed: false, reason }.
 */
function replenishmentPaidVerificationGate(email, context = {}) {
  const block = blockPaidVerificationBeforeBouncer(email);
  if (block) return { allowed: false, reason: block.reason, source: 'contact_guard' };

  const record = context.scoutUnenrichedRecord || context.record || null;
  const clientId = Number(context.clientId ?? context.client_id ?? record?.client_id);
  if (clientId === 10 && record) {
    const deferral = deferPaidVerificationBeforeBouncer(record);
    if (deferral) {
      return { allowed: false, reason: deferral.reason, source: 'qualification_gate', terminalize: deferral.terminalize === true };
    }
  }
  return { allowed: true };
}

function replenishmentVerificationBlockedResult(reason, { method = 'bouncer' } = {}) {
  return {
    status: 'unknown',
    valid: false,
    reason: reason || 'verification_blocked',
    raw: { status: 'unknown', reason, method, verification_blocked: true },
    vendor: method,
    method,
    verificationBlocked: true,
  };
}

module.exports = {
  invalidOutreachEmailReason,
  replenishmentPaidVerificationGate,
  replenishmentVerificationBlockedResult,
};