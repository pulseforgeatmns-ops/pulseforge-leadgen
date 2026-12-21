'use strict';

const { test } = require('node:test');
const assert = require('node:assert/strict');
const { generateKeyPairSync, sign } = require('node:crypto');
const { canonicalJson } = require('../packages/living-workspace/GovernedDraftContract');
const contract = require('../packages/living-workspace/GovernedDraftIssuerEvidenceContract');
const { findValidExecutionApproval } = require('../packages/acquisition-mission/ExecutionApproval');

const sessionHash = 'a'.repeat(64);
const revisionId = 'b'.repeat(64);
const contentDigest = 'c'.repeat(64);
const evidenceDigest = 'd'.repeat(64);
const now = Date.UTC(2026, 11, 15, 12);
const first = generateKeyPairSync('ed25519');
const second = generateKeyPairSync('ed25519');
let serial = 0;

function scope(changes = {}) {
  return { artifactId: 'draft-1', missionRef: null, revisionId: null, contentDigest: null,
    recipientRef: null, recipientEvidenceVersion: null,
    recipientEvidenceDigest: null, pageLimit: null, pageBefore: null,
    idempotencyKey: null, ...changes };
}
function claim(changes = {}) {
  return { v: 1, issuer: 'pulseforge-session-authority', kid: 'key-1',
    sessionHash, requestId: 'request-1', actorId: '2', tenantId: '10',
    role: 'manager', operation: 'getDraft', scope: scope(), humanEventId: null,
    issuedAt: now - 1000, expiresAt: now + 10000,
    nonce: `nonce-${++serial}`, ...changes };
}
function keys() {
  return { 'key-1': { state: 'active', publicKey: first.publicKey,
    notBefore: now - 60000, signingNotAfter: now + 30000,
    notAfter: now + 60000 } };
}
function envelope(value, privateKey = first.privateKey) {
  const payload = Buffer.from(canonicalJson(value), 'utf8').toString('base64url');
  return { payload, signature: sign(null, Buffer.from(contract.DOMAIN + payload, 'utf8'),
    privateKey).toString('base64url') };
}
function expected(value, changes = {}) {
  return { sessionActive: true, actorActive: true, tenantActive: true,
    impersonating: false, sessionHash: value.sessionHash,
    actorId: value.actorId, tenantId: value.tenantId, role: value.role,
    actorTenantId: value.role === 'admin' ? null : value.tenantId,
    operation: value.operation, scope: value.scope,
    humanEventValid: value.operation === 'submitContentReview',
    humanEventId: value.humanEventId, ...changes };
}
function check(value, options = {}) {
  return contract.verifyEnvelope(envelope(value), { keys: keys(),
    expected: expected(value), now, ...options });
}
function reviewClaim(changes = {}) {
  return claim({ operation: 'submitContentReview', humanEventId: 'confirm-1',
    scope: scope({ revisionId, contentDigest,
      recipientRef: '10000000-0000-4000-8000-000000000001',
      recipientEvidenceVersion: 'crm-v1', recipientEvidenceDigest: evidenceDigest,
      idempotencyKey: 'review-1' }), ...changes });
}

test('004N inactive issuer evidence contract with synthetic identities and keys', async t => {
  await t.test('authorized issuer and canonical encoding', () => {
    const value = claim();
    assert.equal(check(value).actorId, '2');
    const altered = claim({ issuer: 'unapproved-issuer' });
    assert.equal(check(altered), null);
    const uncanonical = envelope(value);
    const raw = JSON.stringify(value);
    uncanonical.payload = Buffer.from(raw).toString('base64url');
    assert.equal(contract.verifyEnvelope(uncanonical, { keys: keys(),
      expected: expected(value), now }), null);
  });
  await t.test('tenant, actor and request authority bind to trusted facts', () => {
    const value = claim();
    for (const change of [{ tenantId: '11' }, { actorId: '5' },
      { sessionHash: 'f'.repeat(64) }, { sessionActive: false },
      { tenantActive: false }, { actorActive: false }, { impersonating: true }]) {
      assert.equal(check(value, { expected: expected(value, change) }), null);
    }
    assert.equal(check(value, { expected: expected(value, { actorTenantId: '11' }) }), null);
  });
  await t.test('admin and bound manager allowed; viewer, client and other role denied', () => {
    assert.ok(check(claim()));
    const admin = claim({ actorId: '1', role: 'admin' });
    assert.ok(check(admin, { expected: expected(admin, { actorTenantId: null }) }));
    for (const role of ['viewer', 'client', 'other']) assert.equal(check(claim({ role })), null);
  });
  await t.test('all nine operations have an explicit bound scope', () => {
    for (const operation of contract.OPERATIONS) {
      const bound = operation === 'listDrafts'
        ? scope({ artifactId: null, pageLimit: 25 })
        : ['listRevisions', 'listContentReviews'].includes(operation)
          ? scope({ pageLimit: 50 })
          : operation === 'submitContentReview' ? reviewClaim().scope
            : operation === 'appendRevision'
              ? scope({ contentDigest, idempotencyKey: 'one-use-request' })
              : operation === 'refreshRecipientEvidence'
                ? scope({ revisionId, recipientRef: '10000000-0000-4000-8000-000000000001',
                  recipientEvidenceVersion: 'crm-v1', recipientEvidenceDigest: evidenceDigest,
                  idempotencyKey: 'one-use-request' })
                : operation === 'createDraft'
                  ? scope({ idempotencyKey: 'one-use-request' }) : scope();
      const value = claim({ operation, scope: bound,
        humanEventId: operation === 'submitContentReview' ? 'confirm-1' : null });
      assert.ok(check(value), operation);
    }
    assert.equal(check(claim({ operation: 'sendEmail' })), null);
  });
  await t.test('missing human control or conversational intent never reviews', () => {
    const value = reviewClaim();
    assert.equal(check(value, { expected: expected(value, { humanEventValid: false }) }), null);
    assert.equal(check(reviewClaim({ humanEventId: null })), null);
    assert.equal(check(reviewClaim({ humanEventId: '"yes, approve"' })), null);
    assert.ok(check(value));
  });
  await t.test('stale revision, content or CRM evidence fails exact binding', () => {
    const value = reviewClaim();
    for (const change of [{ revisionId: 'e'.repeat(64) },
      { contentDigest: 'e'.repeat(64) },
      { recipientEvidenceVersion: 'crm-v2' },
      { recipientEvidenceDigest: 'e'.repeat(64) },
      { recipientRef: '10000000-0000-4000-8000-000000000002' }]) {
      assert.equal(check(value, { expected: expected(value,
        { scope: scope({ ...value.scope, ...change }) }) }), null);
    }
  });
  await t.test('expiry, future issue time, malformed and unsigned evidence fail', () => {
    assert.equal(check(claim({ expiresAt: now })), null);
    assert.equal(check(claim({ issuedAt: now + 1 })), null);
    assert.equal(check(claim({ expiresAt: now + 60000 })), null);
    const value = claim();
    assert.equal(contract.verifyEnvelope({ payload: envelope(value).payload,
      signature: 'a'.repeat(86) }, { keys: keys(), expected: expected(value), now }), null);
    assert.equal(contract.verifyEnvelope({ payload: 'bad!', signature: 'bad!' },
      { keys: keys(), expected: expected(value), now }), null);
    assert.equal(contract.verifyEnvelope({ payload: envelope(value).payload,
      signature: envelope(value).signature, extra: true },
      { keys: keys(), expected: expected(value), now }), null);
  });
  await t.test('replay identity must be consumed by a separate atomic ledger', () => {
    const value = reviewClaim();
    const used = new Set();
    assert.ok(check(value, { usedNonces: used }));
    used.add(value.nonce); // Synthetic stand-in; production consumption is transactional.
    assert.equal(check(value, { usedNonces: used }), null);
  });
  await t.test('unknown, mismatched and retired signing credentials deny', () => {
    assert.equal(check(claim({ kid: 'missing' })), null);
    const value = claim();
    assert.equal(contract.verifyEnvelope(envelope(value, second.privateKey),
      { keys: keys(), expected: expected(value), now }), null);
    assert.equal(check(value, { keys: { 'key-1': { ...keys()['key-1'], state: 'revoked' } } }), null);
  });
  await t.test('rotation overlap and compromise revocation are explicit', () => {
    const old = claim();
    const next = claim({ kid: 'key-2' });
    const ring = { ...keys(), 'key-2': { state: 'active', publicKey: second.publicKey,
      notBefore: now - 1000, signingNotAfter: now + 30000,
      notAfter: now + 60000 } };
    ring['key-1'] = { ...ring['key-1'], state: 'verify_only', signingNotAfter: now };
    assert.ok(contract.verifyEnvelope(envelope(old),
      { keys: ring, expected: expected(old), now }));
    assert.ok(contract.verifyEnvelope(envelope(next, second.privateKey),
      { keys: ring, expected: expected(next), now }));
    const lateOld = claim({ issuedAt: now + 100, expiresAt: now + 10000 });
    assert.equal(contract.verifyEnvelope(envelope(lateOld),
      { keys: ring, expected: expected(lateOld), now: now + 1000 }), null);
    ring['key-1'].state = 'revoked';
    assert.equal(contract.verifyEnvelope(envelope(old),
      { keys: ring, expected: expected(old), now }), null);
    assert.ok(contract.verifyEnvelope(envelope(next, second.privateKey),
      { keys: ring, expected: expected(next), now }));
  });
  await t.test('database credential, draft review and conversation cannot confer execution', () => {
    const value = reviewClaim();
    assert.ok(check(value));
    assert.equal(findValidExecutionApproval([{ kind: 'content_review',
      artifactId: value.scope.artifactId, revisionId: value.scope.revisionId,
      sendAuthority: false, decision: 'approved' }], 'mission-1'), null);
    assert.equal(require.cache[require.resolve('../packages/acquisition-mission/OutboundExecution')], undefined);
    assert.equal(check(claim({ operation: 'executeOutbound' })), null);
    assert.equal(check(claim({ issuer: 'db-runtime-role' })), null);
  });
});
