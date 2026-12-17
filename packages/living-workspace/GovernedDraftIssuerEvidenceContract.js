'use strict';

// 004N: pure, inactive wire contract. Only isolated issuer/tests consume it;
// no live runtime route or database imports it. The caller must supply independently trusted
// current facts and an atomic replay result before any operation can execute.
const { verify } = require('node:crypto');
const { canonicalJson } = require('./GovernedDraftContract');

const DOMAIN = 'pulseforge.living_workspace.governed_draft.authorization.v1\n';
const OPERATIONS = new Set(['listDrafts', 'getDraft', 'getReadiness',
  'createDraft', 'appendRevision', 'refreshRecipientEvidence',
  'listRevisions', 'listContentReviews', 'submitContentReview']);
const READ = new Set(['getDraft', 'getReadiness']);
const HISTORY = new Set(['listRevisions', 'listContentReviews']);
const HEX = /^[a-f0-9]{64}$/;
const TOKEN = /^[A-Za-z0-9._:-]{1,160}$/;
const B64URL = /^[A-Za-z0-9_-]+$/;
const CLAIM_KEYS = ['v', 'issuer', 'kid', 'sessionHash', 'requestId', 'actorId',
  'tenantId', 'role', 'operation', 'scope', 'humanEventId', 'issuedAt',
  'expiresAt', 'nonce'];
const SCOPE_KEYS = ['artifactId', 'missionRef', 'revisionId', 'contentDigest', 'recipientRef',
  'recipientEvidenceVersion', 'recipientEvidenceDigest', 'pageLimit',
  'pageBefore', 'idempotencyKey'];

function exactKeys(value, expected) {
  return value && typeof value === 'object' && !Array.isArray(value)
    && Object.keys(value).sort().join('|') === expected.slice().sort().join('|');
}
function id(value) { return typeof value === 'string' && TOKEN.test(value); }
function nullableId(value) { return value === null || id(value); }
function nullableHex(value) { return value === null || (typeof value === 'string' && HEX.test(value)); }
function validScope(operation, scope) {
  if (!exactKeys(scope, SCOPE_KEYS) || !nullableId(scope.artifactId)
    || !nullableId(scope.missionRef)
    || !nullableHex(scope.revisionId) || !nullableHex(scope.contentDigest)
    || !nullableId(scope.recipientRef) || !nullableId(scope.recipientEvidenceVersion)
    || !nullableHex(scope.recipientEvidenceDigest)
    || !(scope.pageLimit === null || (Number.isSafeInteger(scope.pageLimit)
      && scope.pageLimit >= 1 && scope.pageLimit <= 100))
    || !nullableId(scope.pageBefore) || !nullableId(scope.idempotencyKey)) return false;
  const noContent = scope.revisionId === null && scope.contentDigest === null
    && scope.recipientRef === null && scope.recipientEvidenceVersion === null
    && scope.recipientEvidenceDigest === null;
  if (operation === 'listDrafts') return scope.artifactId === null
    && scope.missionRef === null && noContent
    && scope.pageLimit !== null && scope.idempotencyKey === null;
  if (scope.artifactId === null) return false;
  if (HISTORY.has(operation)) return scope.missionRef === null && noContent
    && scope.pageLimit !== null && scope.idempotencyKey === null;
  if (scope.pageLimit !== null || scope.pageBefore !== null) return false;
  if (READ.has(operation)) return scope.missionRef === null && noContent
    && scope.idempotencyKey === null;
  if (operation === 'createDraft') return noContent && scope.idempotencyKey !== null;
  if (scope.missionRef !== null || scope.idempotencyKey === null) return false;
  if (operation === 'appendRevision') return scope.contentDigest !== null;
  if (operation === 'refreshRecipientEvidence') return scope.revisionId !== null
    && scope.recipientRef !== null && scope.recipientEvidenceVersion !== null
    && scope.recipientEvidenceDigest !== null;
  return operation === 'submitContentReview'
    && scope.revisionId !== null && scope.contentDigest !== null
    && scope.recipientRef !== null && scope.recipientEvidenceVersion !== null
    && scope.recipientEvidenceDigest !== null;
}
function validClaim(claim, now) {
  return exactKeys(claim, CLAIM_KEYS) && claim.v === 1
    && claim.issuer === 'pulseforge-session-authority'
    && id(claim.kid) && typeof claim.sessionHash === 'string'
    && HEX.test(claim.sessionHash) && id(claim.requestId)
    && id(claim.actorId) && id(claim.tenantId)
    && ['admin', 'manager'].includes(claim.role)
    && OPERATIONS.has(claim.operation)
    && validScope(claim.operation, claim.scope)
    && (claim.operation === 'submitContentReview'
      ? id(claim.humanEventId) : claim.humanEventId === null)
    && Number.isSafeInteger(claim.issuedAt)
    && Number.isSafeInteger(claim.expiresAt)
    && claim.issuedAt <= now && claim.expiresAt > now
    && claim.expiresAt - claim.issuedAt > 0
    && claim.expiresAt - claim.issuedAt <= 30000
    && id(claim.nonce);
}

function decodeCanonical(payload) {
  if (typeof payload !== 'string' || !B64URL.test(payload) || payload.length > 8192) return null;
  try {
    const bytes = Buffer.from(payload, 'base64url');
    const claim = JSON.parse(bytes.toString('utf8'));
    return bytes.toString('utf8') === canonicalJson(claim)
      && bytes.toString('base64url') === payload ? claim : null;
  } catch { return null; }
}

/** Verification alone never authorizes a write: the caller must consume nonce atomically. */
function verifyEnvelope(envelope, { keys, expected, now, usedNonces = new Set() } = {}) {
  if (!exactKeys(envelope, ['payload', 'signature'])
    || typeof envelope.signature !== 'string' || !B64URL.test(envelope.signature)
    || !Number.isSafeInteger(now) || !expected || !keys) return null;
  const claim = decodeCanonical(envelope.payload);
  if (!claim || !validClaim(claim, now)) return null;
  const key = keys[claim.kid];
  if (!key || !['active', 'verify_only'].includes(key.state) || !key.publicKey
    || !Number.isSafeInteger(key.notBefore) || !Number.isSafeInteger(key.notAfter)
    || !Number.isSafeInteger(key.signingNotAfter)
    || claim.issuedAt < key.notBefore || claim.issuedAt >= key.signingNotAfter
    || claim.expiresAt > key.notAfter
    || typeof usedNonces.has !== 'function' || usedNonces.has(claim.nonce)) return null;
  let signature;
  try { signature = Buffer.from(envelope.signature, 'base64url'); }
  catch { return null; }
  if (signature.toString('base64url') !== envelope.signature) return null;
  try {
    if (!verify(null, Buffer.from(DOMAIN + envelope.payload, 'utf8'),
      key.publicKey, signature)) return null;
  } catch { return null; }
  if (expected.sessionActive !== true || expected.actorActive !== true
    || expected.tenantActive !== true || expected.impersonating === true
    || expected.sessionHash !== claim.sessionHash
    || expected.actorId !== claim.actorId
    || expected.tenantId !== claim.tenantId
    || expected.role !== claim.role
    || expected.operation !== claim.operation
    || (claim.role === 'manager' && expected.actorTenantId !== claim.tenantId)
    || canonicalJson(expected.scope) !== canonicalJson(claim.scope)
    || (claim.operation === 'submitContentReview'
      && (expected.humanEventValid !== true
        || expected.humanEventId !== claim.humanEventId))) return null;
  return Object.freeze({ ...claim, scope: Object.freeze({ ...claim.scope }) });
}

module.exports = Object.freeze({ DOMAIN, OPERATIONS, SCOPE_KEYS,
  validScope, validClaim, decodeCanonical, verifyEnvelope });
