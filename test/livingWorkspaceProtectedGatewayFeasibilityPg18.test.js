'use strict';

// 004Q synthetic feasibility harness. This is not a gateway, migration, or
// production credential design. All SQL runs on disposable PostgreSQL 18.7.
const { test } = require('node:test');
const assert = require('node:assert/strict');
const { generateKeyPairSync, sign } = require('node:crypto');
const { Pool } = require('pg');
const { startDisposablePostgres } = require('./helpers/disposablePostgres');
const { canonicalJson } = require('../packages/living-workspace/GovernedDraftContract');
const { DOMAIN, decodeCanonical, verifyEnvelope } =
  require('../packages/living-workspace/GovernedDraftIssuerEvidenceContract');
const { findValidExecutionApproval } = require('../packages/acquisition-mission/ExecutionApproval');

const NOW = Date.UTC(2026, 11, 15, 12);
const REV = 'a'.repeat(64), DIGEST = 'b'.repeat(64), EVIDENCE = 'c'.repeat(64);
const RECIPIENT = '10000000-0000-4000-8000-000000000001';
const SESSION = 'd'.repeat(64);
let serial = 0;
function scope(operation, changes = {}) {
  return { artifactId: 'synthetic-draft', missionRef: null,
    revisionId: operation === 'submitContentReview' ? REV : null,
    contentDigest: operation === 'submitContentReview' ? DIGEST : null,
    recipientRef: operation === 'submitContentReview' ? RECIPIENT : null,
    recipientEvidenceVersion: operation === 'submitContentReview' ? 'crm-v1' : null,
    recipientEvidenceDigest: operation === 'submitContentReview' ? EVIDENCE : null,
    pageLimit: null, pageBefore: null,
    idempotencyKey: operation === 'submitContentReview' ? `review-${++serial}` : null,
    ...changes };
}
function claim(operation = 'submitContentReview', changes = {}) {
  return { v: 1, issuer: 'pulseforge-session-authority', kid: 'key-1',
    sessionHash: SESSION, requestId: `request-${++serial}`, actorId: '2',
    tenantId: '10', role: 'manager', operation, scope: scope(operation),
    humanEventId: operation === 'submitContentReview' ? 'human-1' : null,
    issuedAt: NOW - 1000, expiresAt: NOW + 15000,
    nonce: `nonce-${++serial}`, ...changes };
}
function signed(value, privateKey) {
  const payload = Buffer.from(canonicalJson(value), 'utf8').toString('base64url');
  return { payload, signature: sign(null, Buffer.from(DOMAIN + payload),
    privateKey).toString('base64url') };
}

test('004Q protected gateway feasibility with synthetic identities and disposable PostgreSQL 18.7', async t => {
  const pg = await startDisposablePostgres('lw-004q-');
  assert.match(pg.serverVersion, /^18\.7\b/);
  const admin = new Pool({ connectionString: pg.connectionString });
  let gateway, runtime;
  t.after(async () => { if (gateway) await gateway.end(); if (runtime) await runtime.end();
    await admin.end(); await pg.stop(); });
  await admin.query(`CREATE ROLE lwq_owner NOLOGIN;
    CREATE ROLE lwq_gateway LOGIN;
    CREATE ROLE lwq_runtime LOGIN;
    CREATE SCHEMA lwq AUTHORIZATION lwq_owner;
    SET ROLE lwq_owner;
    CREATE TABLE lwq.key_registry(kid text PRIMARY KEY, public_key text NOT NULL,
      state text NOT NULL, not_before bigint NOT NULL,
      signing_not_after bigint NOT NULL, not_after bigint NOT NULL);
    CREATE TABLE lwq.sessions(hash text PRIMARY KEY, actor_id integer NOT NULL,
      tenant_id integer NOT NULL, active boolean NOT NULL);
    CREATE TABLE lwq.actors(id integer PRIMARY KEY, tenant_id integer,
      role text NOT NULL, active boolean NOT NULL);
    CREATE TABLE lwq.tenants(id integer PRIMARY KEY, active boolean NOT NULL);
    CREATE TABLE lwq.drafts(tenant_id integer NOT NULL,id text NOT NULL,
      revision text NOT NULL,content_digest text NOT NULL,
      recipient_ref text NOT NULL,evidence_version text NOT NULL,
      evidence_digest text NOT NULL,PRIMARY KEY(tenant_id,id));
    CREATE TABLE lwq.human_events(id text PRIMARY KEY,session_hash text NOT NULL,
      tenant_id integer NOT NULL,artifact_id text NOT NULL,active boolean NOT NULL);
    CREATE TABLE lwq.used_nonces(issuer text NOT NULL,kid text NOT NULL,
      nonce text NOT NULL,PRIMARY KEY(issuer,kid,nonce));
    CREATE TABLE lwq.reviews(tenant_id integer NOT NULL,artifact_id text NOT NULL,
      revision text NOT NULL,actor_id integer NOT NULL,
      send_authority boolean NOT NULL DEFAULT false CHECK(send_authority=false),
      PRIMARY KEY(tenant_id,artifact_id,revision));
    CREATE TABLE lwq.audit(nonce text PRIMARY KEY,tenant_id integer NOT NULL,
      actor_id integer NOT NULL,operation text NOT NULL,artifact_id text NOT NULL);
    CREATE FUNCTION lwq.reject_history() RETURNS trigger LANGUAGE plpgsql AS $$
      BEGIN RAISE EXCEPTION 'immutable_history'; END $$;
    CREATE TRIGGER review_immutable BEFORE UPDATE OR DELETE ON lwq.reviews
      FOR EACH ROW EXECUTE FUNCTION lwq.reject_history();
    CREATE TRIGGER audit_immutable BEFORE UPDATE OR DELETE ON lwq.audit
      FOR EACH ROW EXECUTE FUNCTION lwq.reject_history();
    RESET ROLE;
    REVOKE ALL ON SCHEMA lwq FROM PUBLIC;
    REVOKE ALL ON ALL TABLES IN SCHEMA lwq FROM PUBLIC;
    GRANT USAGE ON SCHEMA lwq TO lwq_gateway,lwq_runtime;
    GRANT SELECT ON lwq.key_registry,lwq.sessions,lwq.actors,lwq.tenants,
      lwq.drafts,lwq.human_events TO lwq_gateway;
    GRANT INSERT ON lwq.used_nonces,lwq.reviews,lwq.audit TO lwq_gateway;`);
  const keyOne = generateKeyPairSync('ed25519');
  const keyTwo = generateKeyPairSync('ed25519');
  const keyRow = (kid, pair) => [kid,
    pair.publicKey.export({ type: 'spki', format: 'pem' }),
    'active', NOW - 60000, NOW + 30000, NOW + 60000];
  await admin.query(`INSERT INTO lwq.key_registry VALUES
    ($1,$2,$3,$4,$5,$6),($7,$8,$9,$10,$11,$12)`,
  [...keyRow('key-1', keyOne), ...keyRow('key-2', keyTwo)]);
  await admin.query('INSERT INTO lwq.sessions VALUES ($1,2,10,true)',[SESSION]);
  await admin.query(`INSERT INTO lwq.actors VALUES (1,NULL,'admin',true),(2,10,'manager',true),
      (3,10,'viewer',true),(4,10,'client',true),(5,11,'manager',true);
    INSERT INTO lwq.tenants VALUES (10,true),(11,true);`);
  await admin.query("INSERT INTO lwq.human_events VALUES ('human-1',$1,10,'synthetic-draft',true)",[SESSION]);
  await admin.query(`INSERT INTO lwq.drafts VALUES (10,'synthetic-draft',$1,$2,$3,'crm-v1',$4),
    (11,'foreign-draft',$1,$2,$3,'crm-v1',$4)`,[REV,DIGEST,RECIPIENT,EVIDENCE]);
  gateway = new Pool({ connectionString: pg.connectionString.replace('postgres@','lwq_gateway@'), max: 4 });
  runtime = new Pool({ connectionString: pg.connectionString.replace('postgres@','lwq_runtime@') });

  // Inline test harness: only the separate gateway credential can run SQL.
  async function transact(envelope, { failAfterNonce = false } = {}) {
    const value = decodeCanonical(envelope?.payload);
    if (!value) return { ok: false, reason: 'malformed' };
    const db = await gateway.connect();
    try {
      await db.query('BEGIN');
      const key = (await db.query('SELECT * FROM lwq.key_registry WHERE kid=$1',
        [value.kid])).rows[0];
      const session = (await db.query('SELECT * FROM lwq.sessions WHERE hash=$1',
        [value.sessionHash])).rows[0];
      const actor = (await db.query('SELECT * FROM lwq.actors WHERE id=$1',
        [value.actorId])).rows[0];
      const tenant = (await db.query('SELECT * FROM lwq.tenants WHERE id=$1',
        [value.tenantId])).rows[0];
      const draft = (await db.query('SELECT * FROM lwq.drafts WHERE tenant_id=$1 AND id=$2',
        [value.tenantId, value.scope?.artifactId])).rows[0];
      const human = value.humanEventId && (await db.query('SELECT * FROM lwq.human_events WHERE id=$1',
        [value.humanEventId])).rows[0];
      const exactScope = draft && (value.operation === 'submitContentReview'
        ? { ...value.scope, revisionId: draft.revision,
          contentDigest: draft.content_digest, recipientRef: draft.recipient_ref,
          recipientEvidenceVersion: draft.evidence_version,
          recipientEvidenceDigest: draft.evidence_digest }
        : { ...value.scope, artifactId: draft.id });
      const accepted = verifyEnvelope(envelope, { now: NOW,
        keys: key ? { [key.kid]: { state: key.state,
          publicKey: key.public_key, notBefore: Number(key.not_before),
          signingNotAfter: Number(key.signing_not_after),
          notAfter: Number(key.not_after) } } : {},
        expected: { sessionActive: session?.active === true
          && session.actor_id === Number(value.actorId)
          && session.tenant_id === Number(value.tenantId),
        actorActive: actor?.active === true, tenantActive: tenant?.active === true,
        impersonating: false, sessionHash: session?.hash,
        actorId: actor && String(actor.id), tenantId: tenant && String(tenant.id),
        role: actor?.role, actorTenantId: actor?.tenant_id && String(actor.tenant_id),
        operation: value.operation, scope: exactScope,
        humanEventValid: human?.active === true
          && human.session_hash === value.sessionHash
          && human.tenant_id === Number(value.tenantId)
          && human.artifact_id === value.scope?.artifactId,
        humanEventId: human?.id } });
      if (!accepted || !draft || !['getDraft','submitContentReview'].includes(value.operation)) {
        await db.query('ROLLBACK'); return { ok: false, reason: 'denied' };
      }
      await db.query('INSERT INTO lwq.used_nonces VALUES ($1,$2,$3)',
        [value.issuer, value.kid, value.nonce]);
      if (failAfterNonce) throw new Error('synthetic_transaction_abort');
      if (value.operation === 'submitContentReview') {
        await db.query('INSERT INTO lwq.reviews VALUES ($1,$2,$3,$4,false)',
          [value.tenantId, value.scope.artifactId, value.scope.revisionId, value.actorId]);
      }
      await db.query('INSERT INTO lwq.audit VALUES ($1,$2,$3,$4,$5)',
        [value.nonce, value.tenantId, value.actorId, value.operation, value.scope.artifactId]);
      await db.query('COMMIT'); return { ok: true, actorId: value.actorId };
    } catch (error) {
      await db.query('ROLLBACK');
      return { ok: false, reason: error.code === '23505' ? 'replay_or_duplicate' : error.message };
    } finally { db.release(); }
  }

  await t.test('valid Ed25519 read and exact review produce correlated audit', async () => {
    const read = claim('getDraft');
    const review = claim();
    assert.equal((await transact(signed(read, keyOne.privateKey))).ok, true);
    const result = await transact(signed(review, keyOne.privateKey));
    assert.equal(result.ok, true);
    const rows = await admin.query(`SELECT a.nonce,a.actor_id,a.tenant_id,a.operation,r.actor_id AS reviewer
      FROM lwq.audit a LEFT JOIN lwq.reviews r
      ON r.tenant_id=a.tenant_id AND r.artifact_id=a.artifact_id
      AND a.operation='submitContentReview' ORDER BY a.operation`);
    assert.deepEqual(rows.rows.map(r => [r.actor_id,r.tenant_id,r.operation,r.reviewer]),
      [[2,10,'getDraft',null],[2,10,'submitContentReview',2]]);
  });
  await t.test('invalid signature, issuer, expiry, key revocation and unsupported scope deny', async () => {
    const invalid = claim('getDraft');
    assert.equal((await transact(signed(invalid, keyTwo.privateKey))).ok, false);
    for (const changed of [
      claim('getDraft',{issuer:'unknown-issuer'}),
      claim('getDraft',{expiresAt:NOW-1}),
      claim('executeOutbound'),
      claim('getDraft',{scope:scope('getDraft',{artifactId:'foreign-draft'})}),
      claim('getDraft',{tenantId:'11'}),
      claim('getDraft',{role:'viewer'}),
      claim('submitContentReview',{humanEventId:null}),
      claim('submitContentReview',{scope:scope('submitContentReview',{revisionId:'e'.repeat(64)})}),
      claim('submitContentReview',{scope:scope('submitContentReview',{contentDigest:'e'.repeat(64)})}),
      claim('submitContentReview',{scope:scope('submitContentReview',{recipientEvidenceVersion:'crm-v2'})}),
    ]) assert.equal((await transact(signed(changed,keyOne.privateKey))).ok,false);
    await admin.query("UPDATE lwq.key_registry SET state='revoked' WHERE kid='key-1'");
    assert.equal((await transact(signed(claim('getDraft'),keyOne.privateKey))).ok,false);
    assert.equal((await transact(signed(claim('getDraft',{kid:'key-2'}),keyTwo.privateKey))).ok,true);
  });
  await t.test('concurrent replay allows one commit; rollback restores nonce', async () => {
    const same = signed(claim('getDraft',{kid:'key-2'}),keyTwo.privateKey);
    const results = await Promise.all([transact(same),transact(same)]);
    assert.deepEqual(results.map(r=>r.ok).sort(),[false,true]);
    const rolled = signed(claim('getDraft',{kid:'key-2'}),keyTwo.privateKey);
    assert.equal((await transact(rolled,{failAfterNonce:true})).ok,false);
    const value = decodeCanonical(rolled.payload);
    assert.equal((await admin.query('SELECT count(*)::int AS n FROM lwq.used_nonces WHERE nonce=$1',
      [value.nonce])).rows[0].n,0);
    assert.equal((await transact(rolled)).ok,true);
    assert.equal((await admin.query('SELECT count(*)::int AS n FROM lwq.used_nonces WHERE nonce=$1',
      [value.nonce])).rows[0].n,1);
  });
  await t.test('ordinary runtime has no draft, review, key, nonce or owner authority', async () => {
    const grants = await runtime.query(`SELECT
      has_table_privilege(current_user,'lwq.drafts','SELECT') AS draft_read,
      has_table_privilege(current_user,'lwq.drafts','INSERT') AS draft_insert,
      has_table_privilege(current_user,'lwq.reviews','INSERT') AS review_insert,
      has_table_privilege(current_user,'lwq.key_registry','UPDATE') AS key_update,
      has_table_privilege(current_user,'lwq.used_nonces','INSERT') AS nonce_insert,
      has_schema_privilege(current_user,'lwq','CREATE') AS schema_create,
      pg_has_role(current_user,'lwq_owner','MEMBER') AS owner_member,
      pg_has_role(current_user,'lwq_gateway','MEMBER') AS gateway_member`);
    assert.deepEqual(Object.values(grants.rows[0]),Array(8).fill(false));
    const triggers = await admin.query(`SELECT tgname,tgenabled FROM pg_trigger
      WHERE tgname IN ('review_immutable','audit_immutable') ORDER BY tgname`);
    assert.deepEqual(triggers.rows,[{tgname:'audit_immutable',tgenabled:'O'},
      {tgname:'review_immutable',tgenabled:'O'}]);
    assert.equal(findValidExecutionApproval([{kind:'content_review',sendAuthority:false}],
      'mission-1'),null);
    assert.equal(require.cache[require.resolve('../packages/acquisition-mission/OutboundExecution')],undefined);
  });
});
