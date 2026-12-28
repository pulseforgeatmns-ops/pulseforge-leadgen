'use strict';

// Inactive, injectable issuer. It never reads a browser actor/tenant/role,
// opens a DB connection, stores a private key, or mounts a route.
const { randomBytes } = require('node:crypto');
const { canonicalJson } = require('../packages/living-workspace/GovernedDraftContract');
const evidence = require('../packages/living-workspace/GovernedDraftIssuerEvidenceContract');

const deny = code => Object.assign(new Error(code), { code });
function actorFromAuthority(value) {
  if (!value || value.source !== 'authenticated_server_session'
    || value.authenticated !== true || value.sessionActive !== true
    || value.actorActive !== true || value.tenantActive !== true
    || value.impersonating === true
    || !/^[a-f0-9]{64}$/.test(value.sessionHash || '')
    || !/^[1-9][0-9]*$/.test(String(value.actorId || ''))
    || !/^[1-9][0-9]*$/.test(String(value.tenantId || ''))
    || !['admin', 'manager'].includes(value.role)
    || (value.role === 'manager' && String(value.actorTenantId) !== String(value.tenantId)))
    throw deny('issuer_identity_denied');
  return value;
}

function createGovernedDraftIssuer({ loadIdentity, resolveScope, signer,
  reviewChallenges, clock = Date.now, random = randomBytes } = {}) {
  if (typeof loadIdentity !== 'function' || typeof resolveScope !== 'function'
    || typeof signer?.currentKey !== 'function' || typeof signer?.sign !== 'function'
    || typeof reviewChallenges?.consumeEvent !== 'function')
    throw deny('issuer_boundary_unavailable');

  async function issue(input = {}) {
    if (!input || typeof input !== 'object' || Array.isArray(input)
      || Object.keys(input).some(key => !['sessionHandle', 'operation',
        'requestedScope', 'humanEvent'].includes(key))) throw deny('issuer_scope_denied');
    const { sessionHandle, operation, requestedScope, humanEvent = null } = input;
    if (!evidence.OPERATIONS.has(operation)
      || !evidence.validScope(operation, requestedScope)) throw deny('issuer_scope_denied');
    const actor = actorFromAuthority(await loadIdentity(sessionHandle));
    const authorized = await resolveScope({ identity: actor, operation, requestedScope });
    if (authorized?.verified !== true
      || !evidence.validScope(operation, authorized.scope)
      || canonicalJson(authorized.scope) !== canonicalJson(requestedScope))
      throw deny('issuer_binding_changed');
    if (operation === 'submitContentReview') {
      if (!reviewChallenges.consumeEvent(humanEvent, actor, authorized.scope))
        throw deny('issuer_human_control_required');
    } else if (humanEvent !== null) throw deny('issuer_scope_denied');

    const now = clock();
    let key;
    try { key = await signer.currentKey(); }
    catch { throw deny('issuer_signing_unavailable'); }
    if (!key || key.state !== 'active' || typeof key.kid !== 'string'
      || !Number.isSafeInteger(now) || !Number.isSafeInteger(key.notBefore)
      || !Number.isSafeInteger(key.signingNotAfter)
      || !Number.isSafeInteger(key.notAfter)
      || now < key.notBefore || now >= key.signingNotAfter
      || now + 15000 > key.notAfter) throw deny('issuer_signing_unavailable');
    const claim = { v: 1, issuer: 'pulseforge-session-authority', kid: key.kid,
      sessionHash: actor.sessionHash, requestId: random(24).toString('hex'),
      actorId: String(actor.actorId), tenantId: String(actor.tenantId),
      role: actor.role, operation, scope: authorized.scope,
      humanEventId: operation === 'submitContentReview' ? humanEvent.id : null,
      issuedAt: now, expiresAt: now + 15000,
      nonce: random(24).toString('hex') };
    if (!evidence.validClaim(claim, now)) throw deny('issuer_claim_invalid');
    const payload = Buffer.from(canonicalJson(claim), 'utf8').toString('base64url');
    if (payload.length > 8192) throw deny('issuer_claim_invalid');
    let signature;
    try {
      signature = await signer.sign({ kid: key.kid,
        message: Buffer.from(evidence.DOMAIN + payload, 'utf8') });
    } catch { throw deny('issuer_signing_unavailable'); }
    if (!Buffer.isBuffer(signature) || signature.length !== 64)
      throw deny('issuer_signing_unavailable');
    return Object.freeze({ payload, signature: signature.toString('base64url') });
  }
  return Object.freeze({ issue });
}

module.exports = Object.freeze({ createGovernedDraftIssuer });
