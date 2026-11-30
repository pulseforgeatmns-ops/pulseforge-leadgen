'use strict';

/**
 * MAX-P0-005 Package D-B -- `provider_acceptance` and `inbound_effect`. Registered in TESTS ONLY: an objective-scoped task can never
 * dispatch an external action (ledger fence plus DB trigger), so no production plan produces a claim to verify. They exist so the
 * level model is real and exercised: a provider ACCEPTING a request (accepted), the message being DELIVERED (delivered) and the
 * customer's response (business_outcome) are different facts, and a lower level never satisfies a higher requirement.
 * Persisted evidence only; no provider status lookup (that is a later package).
 */
const E = require('./evidence');

const ACCEPT = 'provider_acceptance';
const INBOUND = 'inbound_effect';

/** Map the one external-action claim of the subject step to an outcome and level. Ambiguity is never resolved by picking one. */
async function claimOf(shared, requirement, kind) {
  const { ctx } = shared;
  const step = shared.stepFor(requirement.subjectStep);
  if (!step) return { early: E.unverifiable(kind, 'subject_step_missing') };
  const claims = await ctx.read('provider_claim', { taskId: step.taskId });
  if (claims.some((c) => !E.sameTenant(c.tenant_id, ctx.tenantId))) return { early: E.unverifiable(kind, 'tenant_mismatch') };
  if (!claims.length) return { early: E.unverifiable(kind, 'no_claim_found') };
  if (claims.length > 1) return { early: E.unverifiable(kind, 'ambiguous_claims') };
  return { claim: claims[0], step };
}

async function verifyAcceptance(predicateId, requirement, shared) {
  const got = await claimOf(shared, requirement, ACCEPT);
  if (got.early) return got.early;
  const c = got.claim; const refs = [E.ref('claim', `${c.task_id}:${c.provider_ref || c.state}`)];
  switch (c.state) {
    case 'failed_definitive': return E.contradicted(ACCEPT, 'provider_rejected', refs);
    case 'abandoned_not_dispatched': return E.contradicted(ACCEPT, 'never_dispatched', refs);
    case 'dispatch_attempted': case 'outcome_unknown': return E.unverifiable(ACCEPT, 'dispatch_unresolved'); // unreadable effect: intervention, never retried
    case 'claimed': return E.pending(ACCEPT, 'not_yet_dispatched');
    case 'provider_acknowledged':
      if (!c.provider_ref || E.toMs(c.acknowledged_at) === null) return E.unverifiable(ACCEPT, 'acknowledgement_unreadable');
      return requirement.requiredLevel === 'accepted' ? E.observation(ACCEPT, 'verified', 'accepted', refs) : E.pending(ACCEPT, 'awaiting_delivery_confirmation');
    case 'verified':
      if (!c.provider_ref || E.toMs(c.verified_at) === null) return E.unverifiable(ACCEPT, 'verification_unreadable');
      return E.observation(ACCEPT, 'verified', 'delivered', refs);
    default: return E.unverifiable(ACCEPT, 'claim_state_unknown');
  }
}

async function verifyInbound(predicateId, requirement, shared) {
  const got = await claimOf(shared, requirement, INBOUND);
  if (got.early) return got.early;
  const c = got.claim; const key = c.correlation_id || c.provider_ref;
  if (!key) return E.unverifiable(INBOUND, 'no_correlation');
  const obs = await shared.ctx.read('inbound_observation', { ref: String(key) });
  if (obs.some((o) => !E.sameTenant(o.tenant, shared.ctx.tenantId))) return E.unverifiable(INBOUND, 'tenant_mismatch');
  if (!obs.length) return E.pending(INBOUND, 'awaiting_inbound_observation');
  return E.observation(INBOUND, 'verified', 'business_outcome', obs.slice(0, 3).map((o) => E.ref('touchpoint', o.id)));
}

module.exports = { ACCEPT, INBOUND, verifyAcceptance, verifyInbound };
