'use strict';

const { test } = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const { generateKeyPairSync, sign } = require('node:crypto');
const { createGovernedDraftIssuer } = require('../services/livingWorkspaceGovernedDraftIssuer');
const { createHumanReviewChallenge } = require('../services/livingWorkspaceHumanReviewChallenge');
const { verifyEnvelope } = require('../packages/living-workspace/GovernedDraftIssuerEvidenceContract');
const { findValidExecutionApproval } = require('../packages/acquisition-mission/ExecutionApproval');

const clockStart = Date.UTC(2026, 11, 15, 12);
const contentDigest = 'a'.repeat(64);
const evidenceDigest = 'b'.repeat(64);
const revisionId = 'c'.repeat(64);
const recipientRef = '10000000-0000-4000-8000-000000000001';
const ORIGIN = 'https://pulseforge.example';
const validRequest = { method: 'POST', origin: ORIGIN, host: 'pulseforge.example',
  secFetchSite: 'same-origin', contentType: 'application/json' };
function scope(changes = {}) {
  return { artifactId: 'draft-1', missionRef: null, revisionId,
    contentDigest, recipientRef, recipientEvidenceVersion: 'crm-v1',
    recipientEvidenceDigest: evidenceDigest, pageLimit: null,
    pageBefore: null, idempotencyKey: null, ...changes };
}
function harness() {
  let now = clockStart;
  let activeKey = 'key-1';
  let signingAvailable = true;
  let ready = true;
  let current = scope();
  const keyOne = generateKeyPairSync('ed25519');
  const keyTwo = generateKeyPairSync('ed25519');
  const keypairs = { 'key-1': keyOne, 'key-2': keyTwo };
  const keys = {
    'key-1': { state: 'active', publicKey: keyOne.publicKey,
      notBefore: clockStart - 60000, signingNotAfter: clockStart + 600000,
      notAfter: clockStart + 600000 },
    'key-2': { state: 'active', publicKey: keyTwo.publicKey,
      notBefore: clockStart - 60000, signingNotAfter: clockStart + 600000,
      notAfter: clockStart + 600000 },
  };
  const sessions = new Map([
    ['admin', { source: 'authenticated_server_session', authenticated: true,
      sessionActive: true, actorActive: true, tenantActive: true,
      impersonating: false, sessionHash: '1'.repeat(64), actorId: '1',
      tenantId: '10', actorTenantId: null, role: 'admin' }],
    ['manager', { source: 'authenticated_server_session', authenticated: true,
      sessionActive: true, actorActive: true, tenantActive: true,
      impersonating: false, sessionHash: '2'.repeat(64), actorId: '2',
      tenantId: '10', actorTenantId: '10', role: 'manager' }],
    ['foreign', { source: 'authenticated_server_session', authenticated: true,
      sessionActive: true, actorActive: true, tenantActive: true,
      impersonating: false, sessionHash: '3'.repeat(64), actorId: '5',
      tenantId: '11', actorTenantId: '11', role: 'manager' }],
    ['viewer', { source: 'authenticated_server_session', authenticated: true,
      sessionActive: true, actorActive: true, tenantActive: true,
      impersonating: false, sessionHash: '4'.repeat(64), actorId: '3',
      tenantId: '10', actorTenantId: '10', role: 'viewer' }],
    ['client', { source: 'authenticated_server_session', authenticated: true,
      sessionActive: true, actorActive: true, tenantActive: true,
      impersonating: false, sessionHash: '5'.repeat(64), actorId: '4',
      tenantId: '10', actorTenantId: '10', role: 'client' }],
  ]);
  const loadIdentity = async handle => sessions.get(handle) || null;
  const records = new Map();
  const store = { put: async (id, record) => { records.set(id, record); },
    take: async id => { const row = records.get(id); records.delete(id); return row; } };
  const resolveReviewScope = async ({ identity, artifactId }) => ({ ready:
    ready && identity.tenantId === '10' && artifactId === current.artifactId,
    scope: { ...current } });
  const reviewChallenges = createHumanReviewChallenge({ loadIdentity,
    resolveReviewScope, store, canonicalOrigin: ORIGIN, clock: () => now });
  const resolveScope = async ({ identity, operation, requestedScope }) => {
    if (identity.tenantId !== '10' || requestedScope.artifactId !== current.artifactId)
      return { verified: false };
    if (operation === 'submitContentReview') {
      return { verified: ready, scope: { ...current,
        idempotencyKey: requestedScope.idempotencyKey } };
    }
    return { verified: true, scope: requestedScope };
  };
  const signer = { currentKey: async () => signingAvailable
    ? { kid: activeKey, ...keys[activeKey] } : null,
  sign: async ({ kid, message }) => {
    if (!signingAvailable || kid !== activeKey) throw new Error('unavailable');
    return sign(null, message, keypairs[kid].privateKey);
  } };
  const issuer = createGovernedDraftIssuer({ loadIdentity, resolveScope, signer,
    reviewChallenges, clock: () => now });
  const verify = (envelope, handle, operation, expectedScope, humanEvent) => {
    const identity = sessions.get(handle);
    return verifyEnvelope(envelope, { keys, now, expected: {
      sessionActive: identity?.sessionActive, actorActive: identity?.actorActive,
      tenantActive: identity?.tenantActive, impersonating: identity?.impersonating,
      sessionHash: identity?.sessionHash, actorId: identity?.actorId,
      tenantId: identity?.tenantId, actorTenantId: identity?.actorTenantId,
      role: identity?.role, operation, scope: expectedScope,
      humanEventValid: Boolean(humanEvent), humanEventId: humanEvent?.id || null,
    } });
  };
  return { issuer, reviewChallenges, sessions, keys, verify,
    setTime: value => { now = value; }, setCurrent: value => { current = value; },
    setReady: value => { ready = value; }, setKey: value => { activeKey = value; },
    setSigningAvailable: value => { signingAvailable = value; } };
}
const requestedRead = () => scope({ revisionId: null, contentDigest: null,
  recipientRef: null, recipientEvidenceVersion: null,
  recipientEvidenceDigest: null });
const issueRead = (h, sessionHandle = 'manager', requestedScope = requestedRead()) =>
  h.issuer.issue({ sessionHandle, operation: 'getDraft', requestedScope });

test('004O isolated Ed25519 issuer and one-use human review challenge', async t => {
  await t.test('authenticated admin and tenant-bound manager issue verifiable evidence', async () => {
    const h = harness();
    for (const handle of ['admin', 'manager']) {
      const bound = requestedRead();
      const envelope = await issueRead(h, handle, bound);
      assert.equal(h.verify(envelope, handle, 'getDraft', bound).tenantId, '10');
      assert.equal(Object.keys(envelope).sort().join(','), 'payload,signature');
    }
  });
  await t.test('viewer, client, missing, forged and foreign actors deny', async () => {
    const h = harness();
    for (const handle of ['viewer', 'client', 'missing', 'foreign'])
      await assert.rejects(issueRead(h, handle), /issuer_identity_denied|issuer_binding_changed/);
    h.sessions.set('forged', { ...h.sessions.get('manager'), source: 'client_body' });
    await assert.rejects(issueRead(h, 'forged'), /issuer_identity_denied/);
    h.sessions.set('changed', { ...h.sessions.get('manager'), actorTenantId: '11' });
    await assert.rejects(issueRead(h, 'changed'), /issuer_identity_denied/);
  });
  await t.test('issuer rejects caller actor and tenant claims, binds current session', async () => {
    const h = harness();
    const bound = requestedRead();
    await assert.rejects(h.issuer.issue({ sessionHandle: 'manager', operation: 'getDraft',
      requestedScope: bound, actorId: '1', tenantId: '11', role: 'admin' }), /issuer_scope_denied/);
    const envelope = await issueRead(h);
    assert.equal(h.verify(envelope, 'manager', 'getDraft', bound).actorId, '2');
    assert.equal(h.verify(envelope, 'admin', 'getDraft', bound), null);
  });
  await t.test('unsupported scope and stale canonical binding deny', async () => {
    const h = harness();
    await assert.rejects(h.issuer.issue({ sessionHandle: 'manager', operation: 'sendEmail',
      requestedScope: requestedRead() }), /issuer_scope_denied/);
    await assert.rejects(h.issuer.issue({ sessionHandle: 'manager', operation: 'getDraft',
      requestedScope: { ...requestedRead(), artifactId: 'foreign-draft' } }), /issuer_binding_changed/);
  });
  await t.test('review challenge requires exact human action, origin and CSRF', async () => {
    const h = harness();
    await assert.rejects(h.issuer.issue({ sessionHandle: 'manager',
      operation: 'submitContentReview', requestedScope: scope({ idempotencyKey: 'review-1' }) }),
    /issuer_human_control_required/);
    const challenge = await h.reviewChallenges.issue({ sessionHandle: 'manager', artifactId: 'draft-1' });
    await assert.rejects(h.reviewChallenges.confirm({ sessionHandle: 'manager',
      challengeId: challenge.challengeId, csrfToken: challenge.csrfToken,
      action: 'approve through conversation', request: validRequest }), /review_control_denied/);
    await assert.rejects(h.reviewChallenges.confirm({ sessionHandle: 'manager',
      challengeId: challenge.challengeId, csrfToken: challenge.csrfToken,
      action: 'approve_content_review', request: validRequest }), /review_challenge_unavailable/);
    const next = await h.reviewChallenges.issue({ sessionHandle: 'manager', artifactId: 'draft-1' });
    await assert.rejects(h.reviewChallenges.confirm({ sessionHandle: 'manager',
      challengeId: next.challengeId, csrfToken: '0'.repeat(64),
      action: 'approve_content_review', request: validRequest }), /review_control_denied/);
    const another = await h.reviewChallenges.issue({ sessionHandle: 'manager', artifactId: 'draft-1' });
    await assert.rejects(h.reviewChallenges.confirm({ sessionHandle: 'manager',
      challengeId: another.challengeId, csrfToken: another.csrfToken,
      action: 'approve_content_review', request: { ...validRequest, origin: 'https://foreign.example' } }),
    /review_control_denied/);
  });
  await t.test('valid exact-revision confirmation signs review and cannot be reused', async () => {
    const h = harness();
    const challenge = await h.reviewChallenges.issue({ sessionHandle: 'manager', artifactId: 'draft-1' });
    const event = await h.reviewChallenges.confirm({ sessionHandle: 'manager',
      challengeId: challenge.challengeId, csrfToken: challenge.csrfToken,
      action: 'approve_content_review', request: validRequest });
    const envelope = await h.issuer.issue({ sessionHandle: 'manager',
      operation: 'submitContentReview', requestedScope: challenge.scope, humanEvent: event });
    const verified = h.verify(envelope, 'manager', 'submitContentReview', challenge.scope, event);
    assert.equal(verified.humanEventId, challenge.challengeId);
    assert.equal(verified.scope.contentDigest, contentDigest);
    assert.equal(verified.scope.recipientEvidenceVersion, 'crm-v1');
    await assert.rejects(h.issuer.issue({ sessionHandle: 'manager',
      operation: 'submitContentReview', requestedScope: challenge.scope, humanEvent: event }),
    /issuer_human_control_required/);
  });
  await t.test('session, content, recipient and tenant changes invalidate challenge', async () => {
    for (const mode of ['session', 'content', 'recipient', 'tenant']) {
      const h = harness();
      const challenge = await h.reviewChallenges.issue({ sessionHandle: 'manager', artifactId: 'draft-1' });
      if (mode === 'session') h.sessions.set('manager', { ...h.sessions.get('manager'), sessionHash: 'f'.repeat(64) });
      if (mode === 'content') h.setCurrent(scope({ contentDigest: 'e'.repeat(64) }));
      if (mode === 'recipient') h.setCurrent(scope({ recipientEvidenceVersion: 'crm-v2' }));
      if (mode === 'tenant') h.sessions.set('manager', { ...h.sessions.get('manager'), tenantId: '11' });
      await assert.rejects(h.reviewChallenges.confirm({ sessionHandle: 'manager',
        challengeId: challenge.challengeId, csrfToken: challenge.csrfToken,
        action: 'approve_content_review', request: validRequest }),
      /review_identity_denied|review_identity_changed|review_binding_changed|review_unavailable/);
    }
  });
  await t.test('issuer rechecks session and draft after a valid confirmation', async () => {
    for (const mode of ['session', 'content']) {
      const h = harness();
      const challenge = await h.reviewChallenges.issue({ sessionHandle: 'manager', artifactId: 'draft-1' });
      const event = await h.reviewChallenges.confirm({ sessionHandle: 'manager',
        challengeId: challenge.challengeId, csrfToken: challenge.csrfToken,
        action: 'approve_content_review', request: validRequest });
      if (mode === 'session') h.sessions.set('manager',
        { ...h.sessions.get('manager'), sessionHash: 'f'.repeat(64) });
      if (mode === 'content') h.setCurrent(scope({ contentDigest: 'e'.repeat(64) }));
      await assert.rejects(h.issuer.issue({ sessionHandle: 'manager',
        operation: 'submitContentReview', requestedScope: challenge.scope,
        humanEvent: event }), /issuer_human_control_required|issuer_binding_changed/);
    }
  });
  await t.test('expired and replayed challenges deny', async () => {
    const h = harness();
    const challenge = await h.reviewChallenges.issue({ sessionHandle: 'manager', artifactId: 'draft-1' });
    h.setTime(clockStart + 5 * 60 * 1000);
    await assert.rejects(h.reviewChallenges.confirm({ sessionHandle: 'manager',
      challengeId: challenge.challengeId, csrfToken: challenge.csrfToken,
      action: 'approve_content_review', request: validRequest }), /review_challenge_expired/);
    await assert.rejects(h.reviewChallenges.confirm({ sessionHandle: 'manager',
      challengeId: challenge.challengeId, csrfToken: challenge.csrfToken,
      action: 'approve_content_review', request: validRequest }), /review_challenge_unavailable/);
  });
  await t.test('invalid signature, key revocation and rotation fail closed', async () => {
    const h = harness();
    const bound = requestedRead();
    const old = await issueRead(h);
    assert.ok(h.verify(old, 'manager', 'getDraft', bound));
    assert.equal(h.verify({ ...old, signature: 'a'.repeat(86) }, 'manager', 'getDraft', bound), null);
    h.setKey('key-2');
    const fresh = await issueRead(h);
    assert.equal(h.verify(fresh, 'manager', 'getDraft', bound).kid, 'key-2');
    h.keys['key-1'].state = 'verify_only';
    assert.ok(h.verify(old, 'manager', 'getDraft', bound));
    h.keys['key-1'].state = 'revoked';
    assert.equal(h.verify(old, 'manager', 'getDraft', bound), null);
    h.keys['key-2'].state = 'revoked';
    assert.equal(h.verify(fresh, 'manager', 'getDraft', bound), null);
  });
  await t.test('signer outage and claim expiration deny without fallback', async () => {
    const h = harness();
    const envelope = await issueRead(h);
    h.setSigningAvailable(false);
    await assert.rejects(issueRead(h), /issuer_signing_unavailable/);
    h.setTime(clockStart + 15000);
    assert.equal(h.verify(envelope, 'manager', 'getDraft', requestedRead()), null);
  });
  await t.test('review evidence has no AMO or outbound execution authority', async () => {
    const h = harness();
    const challenge = await h.reviewChallenges.issue({ sessionHandle: 'manager', artifactId: 'draft-1' });
    const event = await h.reviewChallenges.confirm({ sessionHandle: 'manager',
      challengeId: challenge.challengeId, csrfToken: challenge.csrfToken,
      action: 'approve_content_review', request: validRequest });
    const envelope = await h.issuer.issue({ sessionHandle: 'manager',
      operation: 'submitContentReview', requestedScope: challenge.scope, humanEvent: event });
    assert.ok(h.verify(envelope, 'manager', 'submitContentReview', challenge.scope, event));
    assert.equal(findValidExecutionApproval([{ kind: 'content_review',
      sendAuthority: false, artifactId: 'draft-1', revisionId }], 'mission-1'), null);
    assert.equal(require.cache[require.resolve('../packages/acquisition-mission/OutboundExecution')], undefined);
  });
  await t.test('no private key or runtime mount is exposed', () => {
    const h = harness();
    assert.deepEqual(Object.keys(h.issuer), ['issue']);
    const root = path.join(__dirname, '..');
    for (const file of ['server.js', 'db.js', 'routes/api.js',
      'services/livingWorkspaceGovernedDraftService.js']) {
      const source = fs.readFileSync(path.join(root, file), 'utf8');
      assert.doesNotMatch(source, /livingWorkspaceGovernedDraftIssuer|livingWorkspaceHumanReviewChallenge/);
    }
  });
});
