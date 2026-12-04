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
function replenishmentPolicyScopeActive(context = {}) {
  if (context.replenishmentPolicyScope === true) return true;
  const source = context.source;
  if (Array.isArray(source) && source.includes('verification_retry')) return true;
  return false;
}

function replenishmentPaidVerificationGate(email, context = {}) {
  const block = blockPaidVerificationBeforeBouncer(email);
  if (block) return { allowed: false, reason: block.reason, source: 'contact_guard' };

  const record = context.scoutUnenrichedRecord || context.record || null;
  const clientId = Number(context.clientId ?? context.client_id ?? record?.client_id);
  const policyScope = replenishmentPolicyScopeActive(context);
  if (clientId === 10 && policyScope && !record) {
    return { allowed: false, reason: 'replenishment_record_context_required', source: 'qualification_gate' };
  }
  if (clientId === 10 && record) {
    const deferral = deferPaidVerificationBeforeBouncer(record);
    if (deferral) {
      return { allowed: false, reason: deferral.reason, source: 'qualification_gate', terminalize: deferral.terminalize === true };
    }
  }
  return { allowed: true };
}

function replenishmentVerificationBlockedResult(reason, { method = 'verification_blocked' } = {}) {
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