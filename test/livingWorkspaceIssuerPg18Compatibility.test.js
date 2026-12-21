'use strict';

// Wire and role compatibility only. PostgreSQL does not verify Ed25519 here.
const { test } = require('node:test');
const assert = require('node:assert/strict');
const { generateKeyPairSync, sign } = require('node:crypto');
const { Client } = require('pg');
const { startDisposablePostgres } = require('./helpers/disposablePostgres');
const { canonicalJson } = require('../packages/living-workspace/GovernedDraftContract');
const { DOMAIN, verifyEnvelope } = require('../packages/living-workspace/GovernedDraftIssuerEvidenceContract');

test('004O signed evidence wire compatibility in disposable PostgreSQL 18.7', async t => {
  const pg = await startDisposablePostgres('lw-004o-');
  assert.match(pg.serverVersion, /^18\.7\b/);
  const admin = new Client({ connectionString: pg.connectionString });
  const runtime = new Client({ connectionString: pg.connectionString.replace('postgres@', 'lw_004o_runtime@') });
  t.after(async () => { await runtime.end(); await admin.end(); await pg.stop(); });
  await admin.connect();
  await admin.query(`CREATE ROLE lw_004o_runtime LOGIN;
    CREATE SCHEMA lw_004o;
    REVOKE ALL ON SCHEMA lw_004o FROM PUBLIC;
    CREATE TABLE lw_004o.public_keys(kid text PRIMARY KEY, public_pem text NOT NULL);
    CREATE TABLE lw_004o.used_nonce(nonce text PRIMARY KEY);
    REVOKE ALL ON ALL TABLES IN SCHEMA lw_004o FROM PUBLIC;
    GRANT USAGE ON SCHEMA lw_004o TO lw_004o_runtime;
    GRANT SELECT ON lw_004o.public_keys TO lw_004o_runtime;`);
  await runtime.connect();
  const pair = generateKeyPairSync('ed25519');
  const publicPem = pair.publicKey.export({ type: 'spki', format: 'pem' });
  const now = Date.UTC(2026, 11, 15, 12);
  const scope = { artifactId: 'synthetic-draft', missionRef: null, revisionId: null,
    contentDigest: null, recipientRef: null, recipientEvidenceVersion: null,
    recipientEvidenceDigest: null, pageLimit: null, pageBefore: null,
    idempotencyKey: null };
  const claim = { v: 1, issuer: 'pulseforge-session-authority', kid: 'synthetic-1',
    sessionHash: 'a'.repeat(64), requestId: 'request-1', actorId: '2',
    tenantId: '10', role: 'manager', operation: 'getDraft', scope,
    humanEventId: null, issuedAt: now, expiresAt: now + 15000,
    nonce: 'synthetic-once' };
  const payload = Buffer.from(canonicalJson(claim), 'utf8').toString('base64url');
  const signature = sign(null, Buffer.from(DOMAIN + payload), pair.privateKey).toString('base64url');
  const envelope = { payload, signature };
  await admin.query('INSERT INTO lw_004o.public_keys VALUES ($1,$2)', [claim.kid, publicPem]);

  await t.test('public key and canonical bytes round trip without private material', async () => {
    const result = await runtime.query(`SELECT p.public_pem, $2::text AS payload, $3::text AS signature
      FROM lw_004o.public_keys p WHERE p.kid=$1`, [claim.kid, payload, signature]);
    assert.equal(result.rows[0].payload, payload);
    assert.equal(result.rows[0].signature, signature);
    assert.equal(result.rows[0].public_pem, publicPem);
    assert.equal(result.rows[0].public_pem.includes('PRIVATE KEY'), false);
    const verified = verifyEnvelope(envelope, { keys: { [claim.kid]: {
      state: 'active', publicKey: result.rows[0].public_pem,
      notBefore: now - 1000, signingNotAfter: now + 30000,
      notAfter: now + 60000 } }, expected: {
      sessionActive: true, actorActive: true, tenantActive: true,
      impersonating: false, sessionHash: claim.sessionHash,
      actorId: claim.actorId, tenantId: claim.tenantId,
      actorTenantId: '10', role: claim.role, operation: claim.operation,
      scope }, now });
    assert.equal(verified.nonce, claim.nonce);
  });
  await t.test('nonce uniqueness and ordinary runtime privilege catalog', async () => {
    await admin.query('INSERT INTO lw_004o.used_nonce VALUES ($1)', [claim.nonce]);
    await assert.rejects(admin.query('INSERT INTO lw_004o.used_nonce VALUES ($1)',
      [claim.nonce]), error => error.code === '23505');
    const grants = await runtime.query(`SELECT
      has_table_privilege(current_user,'lw_004o.public_keys','SELECT') AS public_read,
      has_table_privilege(current_user,'lw_004o.public_keys','UPDATE') AS public_update,
      has_table_privilege(current_user,'lw_004o.used_nonce','INSERT') AS nonce_insert,
      has_schema_privilege(current_user,'lw_004o','CREATE') AS schema_create`);
    assert.deepEqual(grants.rows, [{ public_read: true, public_update: false,
      nonce_insert: false, schema_create: false }]);
  });
});
