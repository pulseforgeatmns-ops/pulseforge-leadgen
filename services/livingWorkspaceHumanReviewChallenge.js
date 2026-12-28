'use strict';

// Inactive, injected server-side control. No route mounts this component.
// The injected store must implement atomic take; test stores are disposable.
const { randomBytes, createHash, timingSafeEqual } = require('node:crypto');
const { canonicalJson } = require('../packages/living-workspace/GovernedDraftContract');
const { validScope } = require('../packages/living-workspace/GovernedDraftIssuerEvidenceContract');

const denial = code => Object.assign(new Error(code), { code });
const digest = value => createHash('sha256').update(value, 'utf8').digest();
const same = (a, b) => typeof b === 'string' && b.length === 64
  && /^[a-f0-9]{64}$/.test(b) && timingSafeEqual(a, Buffer.from(b, 'hex'));
function identity(value) {
  if (!value || value.source !== 'authenticated_server_session'
    || value.authenticated !== true || value.sessionActive !== true
    || value.actorActive !== true || value.tenantActive !== true
    || value.impersonating === true || !/^[a-f0-9]{64}$/.test(value.sessionHash || '')
    || !/^[1-9][0-9]*$/.test(String(value.actorId || ''))
    || !/^[1-9][0-9]*$/.test(String(value.tenantId || ''))
    || !['admin', 'manager'].includes(value.role)
    || (value.role === 'manager' && String(value.actorTenantId) !== String(value.tenantId)))
    throw denial('review_identity_denied');
  return value;
}
function binding(value) {
  if (!value || value.ready !== true
    || !value.scope || value.scope.idempotencyKey !== null
    || !validScope('submitContentReview',
      { ...value.scope, idempotencyKey: 'server-generated' })) throw denial('review_unavailable');
  return value.scope;
}

function createHumanReviewChallenge({ loadIdentity, resolveReviewScope, store,
  canonicalOrigin, clock = Date.now, random = randomBytes } = {}) {
  if (typeof loadIdentity !== 'function' || typeof resolveReviewScope !== 'function'
    || typeof store?.put !== 'function' || typeof store?.take !== 'function'
    || typeof canonicalOrigin !== 'string' || !/^https?:\/\//.test(canonicalOrigin))
    throw denial('review_boundary_unavailable');
  const origin = new URL(canonicalOrigin);
  if (origin.origin !== canonicalOrigin) throw denial('review_boundary_unavailable');
  const emitted = new WeakSet();

  async function issue({ sessionHandle, artifactId }) {
    const actor = identity(await loadIdentity(sessionHandle));
    const current = binding(await resolveReviewScope({ identity: actor, artifactId }));
    if (current.artifactId !== artifactId) throw denial('review_unavailable');
    const challengeId = random(24).toString('hex');
    const csrfToken = random(32).toString('hex');
    const key = random(24).toString('hex');
    const scope = Object.freeze({ ...current, idempotencyKey: key });
    if (!validScope('submitContentReview', scope)) throw denial('review_unavailable');
    const issuedAt = clock();
    if (!Number.isSafeInteger(issuedAt)) throw denial('review_boundary_unavailable');
    const record = Object.freeze({ challengeId, sessionHash: actor.sessionHash,
      actorId: String(actor.actorId), tenantId: String(actor.tenantId), role: actor.role,
      scope, csrfDigest: digest(csrfToken).toString('hex'), issuedAt,
      expiresAt: issuedAt + 5 * 60 * 1000 });
    await store.put(challengeId, record);
    return Object.freeze({ challengeId, csrfToken, scope, expiresAt: record.expiresAt });
  }

  async function confirm({ sessionHandle, challengeId, csrfToken, action, request }) {
    // Atomic take is mandatory: any attempt consumes the control event.
    const record = await store.take(challengeId);
    if (!record) throw denial('review_challenge_unavailable');
    try {
      const now = clock();
      if (!Number.isSafeInteger(now) || now < record.issuedAt || now >= record.expiresAt)
        throw denial('review_challenge_expired');
      if (action !== 'approve_content_review' || request?.method !== 'POST'
        || request.origin !== canonicalOrigin || request.host !== origin.host
        || request.secFetchSite === 'cross-site'
        || request.contentType !== 'application/json'
        || typeof csrfToken !== 'string' || !/^[a-f0-9]{64}$/.test(csrfToken)
        || !same(digest(csrfToken), record.csrfDigest))
        throw denial('review_control_denied');
      const actor = identity(await loadIdentity(sessionHandle));
      if (actor.sessionHash !== record.sessionHash
        || String(actor.actorId) !== record.actorId
        || String(actor.tenantId) !== record.tenantId || actor.role !== record.role)
        throw denial('review_identity_changed');
      const current = binding(await resolveReviewScope({ identity: actor,
        artifactId: record.scope.artifactId }));
      if (canonicalJson({ ...current, idempotencyKey: record.scope.idempotencyKey })
        !== canonicalJson(record.scope)) throw denial('review_binding_changed');
      await store.finalize?.(challengeId, 'control_confirmed');
      const event = Object.freeze({ id: challengeId, sessionHash: record.sessionHash,
        actorId: record.actorId, tenantId: record.tenantId, role: record.role,
        scope: record.scope });
      emitted.add(event);
      return event;
    } catch (cause) {
      const outcome = cause.code === 'review_challenge_expired' ? 'expired'
        : String(cause.code || '').startsWith('issuer_') ? 'issuer_refused'
          : 'control_refused';
      try { await store.finalize?.(challengeId, outcome); }
      catch { /* a consumed_pending row still cannot be reused */ }
      throw cause;
    }
  }

  function consumeEvent(event, actor, scope) {
    if (!event || !emitted.has(event)) return false;
    emitted.delete(event);
    return event.sessionHash === actor.sessionHash
      && event.actorId === String(actor.actorId)
      && event.tenantId === String(actor.tenantId) && event.role === actor.role
      && canonicalJson(event.scope) === canonicalJson(scope);
  }
  return Object.freeze({ issue, confirm, consumeEvent });
}

module.exports = Object.freeze({ createHumanReviewChallenge });
