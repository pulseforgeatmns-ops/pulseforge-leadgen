'use strict';

const { test } = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const { randomUUID, generateKeyPairSync, sign, createHash } = require('node:crypto');
const { Pool } = require('pg');
const { startDisposablePostgres } = require('./helpers/disposablePostgres');
const draft = require('../packages/living-workspace/GovernedDraftContract');
const issuer = require('../packages/living-workspace/GovernedDraftIssuerEvidenceContract');
const { createCallerAuthority } = require('../standalone/living-workspace-authorization-gateway/callerAuthority');
const { createGovernedDraftGateway } = require('../standalone/living-workspace-authorization-gateway/gateway');
const { start } = require('../standalone/living-workspace-authorization-gateway/run');
const { readCanonicalCrmEvidence } = require('../services/livingWorkspaceGovernedDraftService');
const { findValidExecutionApproval } = require('../packages/acquisition-mission/ExecutionApproval');

const root = path.join(__dirname, '..');
const GOOD = '20000000-0000-4000-8000-000000000001';
const content = { subject: 'A practical introduction', greeting: 'Hello Mara,',
  bodyBlocks: [{ id: 'first', text: 'An operator wrote this.' }],
  signature: { closing: 'Best,', senderName: 'Alex' } };
const fingerprint = Array(32).fill('AA').join(':');
const goodSocket = { authorized: true,
  getPeerCertificate: () => ({ fingerprint256: fingerprint }) };
const scope = overrides => ({ artifactId: null, missionRef: null, revisionId: null,
  contentDigest: null, recipientRef: null, recipientEvidenceVersion: null,
  recipientEvidenceDigest: null, pageLimit: null, pageBefore: null,
  idempotencyKey: null, ...overrides });
const digest = value => createHash('sha256').update(draft.canonicalJson({
  domain: 'living_workspace_recipient_evidence.v1', evidence: value })).digest('hex');

async function seed(admin) {
  await admin.query(`
    CREATE TABLE clients(id INTEGER PRIMARY KEY, active BOOLEAN NOT NULL, operator_switchable BOOLEAN NOT NULL);
    CREATE TABLE users(id INTEGER PRIMARY KEY, client_id INTEGER, role TEXT, active BOOLEAN);
    CREATE TABLE companies(id UUID PRIMARY KEY, client_id INTEGER NOT NULL, domain TEXT, website TEXT);
    CREATE TABLE prospects(id UUID PRIMARY KEY, client_id INTEGER NOT NULL, company_id UUID,
      email TEXT, email_verified BOOLEAN, email_status TEXT, do_not_contact BOOLEAN,
      is_synthetic BOOLEAN, enrichment_provenance JSONB, acquisition_metadata JSONB,
      ao_outreach_review_required BOOLEAN DEFAULT false);
    CREATE TABLE acquisition_missions(id TEXT PRIMARY KEY, tenant_id TEXT NOT NULL);
    INSERT INTO clients VALUES (10,true,true),(11,true,true);
    INSERT INTO users VALUES (1,NULL,'admin',true),(2,10,'manager',true),
      (3,10,'viewer',true),(4,10,'client',true),(5,11,'manager',true);
    INSERT INTO companies VALUES
      ('10000000-0000-4000-8000-000000000001',10,'northgatebakery.com','https://northgatebakery.com');
    INSERT INTO acquisition_missions VALUES ('m10','10');
    INSERT INTO prospects VALUES ('${GOOD}',10,'10000000-0000-4000-8000-000000000001',
      'mara@northgatebakery.com',true,'verified',false,false,
      '{"email":{"source":"existing_crm"}}'::jsonb,
      '{"contactResolution":{"finalState":"VERIFIED_FOUNDER_EMAIL","bestEmail":"mara@northgatebakery.com"}}'::jsonb,false);
  `);
}

test('004R exclusive protected gateway in disposable PostgreSQL 18', async t => {
  const pg = await startDisposablePostgres('lw-004r-');
  const admin = new Pool({ connectionString: pg.connectionString, max: 8 });
  let gatewayPool;
  let runtime;
  t.after(async () => { await Promise.all([admin.end(), gatewayPool?.end(), runtime?.end()]);
    await pg.stop(); });
  assert.match((await admin.query('SHOW server_version')).rows[0].server_version, /^18\./);
  await seed(admin);
  await admin.query(fs.readFileSync(path.join(root,
    'migrations/2026-12-14-living-workspace-governed-drafts.sql'), 'utf8'));
  await admin.query(`CREATE ROLE lw_migration_owner NOLOGIN;
    CREATE ROLE lw_gateway_runtime LOGIN;
    CREATE ROLE lw_app_runtime LOGIN;
    CREATE ROLE lw_gateway_key_admin LOGIN;
    GRANT lw_migration_owner TO postgres;
    GRANT CREATE ON SCHEMA public TO lw_migration_owner;
    GRANT SELECT ON clients,users,companies,prospects,acquisition_missions
      TO lw_migration_owner WITH GRANT OPTION;
    GRANT UPDATE ON companies,prospects TO lw_migration_owner;
    ALTER TABLE living_workspace_email_drafts OWNER TO lw_migration_owner;
    ALTER TABLE living_workspace_email_revisions OWNER TO lw_migration_owner;
    ALTER TABLE living_workspace_email_content_reviews OWNER TO lw_migration_owner;
    ALTER TABLE living_workspace_email_audit OWNER TO lw_migration_owner;
    SET ROLE lw_migration_owner;`);
  await admin.query(fs.readFileSync(path.join(root,
    'migrations/2026-12-15-living-workspace-gateway-authority.sql'), 'utf8'));
  await admin.query('RESET ROLE');
  const { privateKey, publicKey } = generateKeyPairSync('ed25519');
  const pubPem = publicKey.export({ type: 'spki', format: 'pem' });
  const keyAdmin = new Pool({ connectionString: pg.connectionString.replace('postgres@','lw_gateway_key_admin@') });
  await keyAdmin.query(`INSERT INTO living_workspace_gateway_public_keys
    (kid,public_key_pem,state,not_before,signing_not_after,not_after)
    VALUES ($1,$2,'active',0,4102444800000,4102444800000)`, ['synthetic-key',pubPem]);
  await keyAdmin.end();
  gatewayPool = new Pool({ connectionString: pg.connectionString.replace('postgres@','lw_gateway_runtime@'),
    max: 8, connectionTimeoutMillis: 5000 });
  runtime = new Pool({ connectionString: pg.connectionString.replace('postgres@','lw_app_runtime@') });
  const callers = createCallerAuthority({ fingerprints: [fingerprint] });
  const sessionAuthority = { resolve: async ({ claim }) => ({
    sessionActive: true, actorActive: true, tenantActive: true, impersonating: false,
    sessionHash: 'a'.repeat(64), actorId: '2', tenantId: '10', role: 'manager',
    actorTenantId: '10', requestId: claim.requestId,
    humanEventValid: claim.operation === 'submitContentReview',
    humanEventId: claim.humanEventId,
  }) };
  let enabled = true;
  const makeGateway = () => createGovernedDraftGateway({ pool: gatewayPool,
    callerAuthority: callers, sessionAuthority, enabled });
  let serial = 0;
  const makeClaim = (operation, operationScope, overrides = {}) => {
    const now = Date.now();
    const claim = { v: 1, issuer: 'pulseforge-session-authority',
      kid: 'synthetic-key', sessionHash: 'a'.repeat(64), requestId: `r-${++serial}`,
      actorId: '2', tenantId: '10', role: 'manager', operation,
      scope: operationScope, humanEventId: operation === 'submitContentReview'
        ? `human-${serial}` : null,
      issuedAt: now - 100, expiresAt: now + 10000,
      nonce: `nonce-${serial}`, ...overrides };
    const payload = Buffer.from(draft.canonicalJson(claim)).toString('base64url');
    return { payload, signature: sign(null,
      Buffer.from(issuer.DOMAIN + payload), privateKey).toString('base64url') };
  };
  const call = (operation, operationScope, args = {}, overrides = {}) =>
    makeGateway().execute({ callerProof: callers.authenticate(goodSocket),
      envelope: makeClaim(operation, operationScope, overrides), args });

  await t.test('caller and evidence failures cause no DB operation', async () => {
    const id = `lwd:${randomUUID()}`;
    const s = scope({ artifactId: id, idempotencyKey: 'create-refused' });
    const envelope = makeClaim('createDraft', s);
    assert.equal((await makeGateway().execute({ callerProof: null, envelope, args: {} })).code,
      'unauthenticated_caller');
    assert.equal(callers.authenticate({ authorized:false,
      getPeerCertificate:()=>({fingerprint256:fingerprint}) }),null);
    assert.equal(callers.authenticate({ authorized:true,
      getPeerCertificate:()=>({fingerprint256:Array(32).fill('BB').join(':')}) }),null);
    const tampered = { ...envelope, signature: 'bad' };
    assert.equal((await makeGateway().execute({ callerProof: callers.authenticate(goodSocket),
      envelope: tampered, args: {} })).code, 'authorization_refused');
    assert.equal((await call('createDraft', s, {}, { expiresAt: Date.now() - 1 })).ok, false);
    assert.equal((await call('createDraft', s, {}, { tenantId: '11' })).ok, false);
    assert.equal((await call('createDraft', s, {}, { role: 'viewer' })).ok, false);
    assert.equal((await call('unsupported', s)).ok, false);
    assert.equal((await admin.query('SELECT count(*)::int AS n FROM living_workspace_gateway_claims')).rows[0].n,0);
    await assert.rejects(start({env:{}}),/gateway_configuration_incomplete/);
  });
  const id = `lwd:${randomUUID()}`;
  const made = await call('createDraft', scope({ artifactId: id, idempotencyKey: 'create-1' }));
  assert.equal(made.ok, true, JSON.stringify(made));
  const appendScope = scope({ artifactId: id, contentDigest: draft.contentDigest(content),
    recipientRef: GOOD, idempotencyKey: 'append-1' });
  const appended = await call('appendRevision', appendScope, { content });
  assert.equal(appended.ok, true, JSON.stringify(appended));
  const ev = appended.revision.recipientEvidence;
  await t.test('all read compositions and human review remain scoped', async () => {
    assert.equal((await call('getDraft', scope({ artifactId: id }))).revision.id, appended.revision.id);
    assert.equal((await call('listDrafts', scope({ pageLimit: 10 }))).artifacts.length, 1);
    assert.equal((await call('getReadiness', scope({ artifactId: id }))).readiness.state,
      'ready_for_content_review');
    assert.equal((await call('listRevisions', scope({ artifactId: id, pageLimit: 10 }))).revisions.length,1);
    const reviewScope = scope({ artifactId: id, revisionId: appended.revision.id,
      contentDigest: appended.revision.contentDigest, recipientRef: GOOD,
      recipientEvidenceVersion: ev.evidenceVersion,
      recipientEvidenceDigest: digest(ev), idempotencyKey: 'review-1' });
    const reviewed = await call('submitContentReview', reviewScope);
    assert.equal(reviewed.ok, true, JSON.stringify(reviewed));
    assert.equal(reviewed.receipt.sendAuthority, false);
    assert.equal(findValidExecutionApproval([{ specialist:'operator', kind:'approval',
      payload:reviewed.receipt }], 'm10'), null);
    assert.equal((await call('listContentReviews', scope({ artifactId:id, pageLimit:10 }))).reviews.length,1);
    assert.equal((await call('getReadiness', scope({ artifactId:id }))).readiness.state,
      'content_review_approved');
    const noCeremony = createGovernedDraftGateway({pool:gatewayPool,
      callerAuthority:callers, enabled:true, sessionAuthority:{resolve:async ({claim})=>({
        ...await sessionAuthority.resolve({claim}), humanEventValid:false,
      })}});
    assert.equal((await noCeremony.execute({callerProof:callers.authenticate(goodSocket),
      envelope:makeClaim('submitContentReview',reviewScope),args:{}})).code,
    'authorization_refused');
  });
  await t.test('replay, concurrency, stale and evidence refusal roll back claim', async () => {
    const e = makeClaim('getDraft', scope({ artifactId:id }));
    const [a,b] = await Promise.all([makeGateway().execute({
      callerProof:callers.authenticate(goodSocket), envelope:e, args:{} }),
    makeGateway().execute({ callerProof:callers.authenticate(goodSocket), envelope:e, args:{} })]);
    assert.deepEqual([a.ok,b.ok].sort(), [false,true]);
    const stale = await call('appendRevision', scope({ ...appendScope,
      idempotencyKey:'append-stale', revisionId:'b'.repeat(64) }), { content });
    assert.equal(stale.ok,false);
    const before = (await admin.query('SELECT count(*)::int AS n FROM living_workspace_gateway_claims')).rows[0].n;
    await admin.query('UPDATE prospects SET email=$1 WHERE id=$2', ['changed@northgatebakery.com', GOOD]);
    const refused = await call('submitContentReview', scope({ artifactId:id,
      revisionId:appended.revision.id, contentDigest:appended.revision.contentDigest,
      recipientRef:GOOD, recipientEvidenceVersion:ev.evidenceVersion,
      recipientEvidenceDigest:digest(ev), idempotencyKey:'review-stale' }));
    assert.equal(refused.ok,false);
    assert.equal((await admin.query('SELECT count(*)::int AS n FROM living_workspace_gateway_claims')).rows[0].n,before);
    const refreshEvidence = await gatewayPool.query('SELECT 1');
    assert.equal(refreshEvidence.rowCount,1);
  });
  await t.test('refresh changes recipient evidence and prior review applicability', async () => {
    const changed = await readCanonicalCrmEvidence({ db:admin, tenantId:'10',
      recipientRef:GOOD });
    const refreshed = await call('refreshRecipientEvidence', scope({ artifactId:id,
      revisionId:appended.revision.id, recipientRef:GOOD,
      recipientEvidenceVersion:changed.evidenceVersion,
      recipientEvidenceDigest:digest(changed), idempotencyKey:'refresh-1' }));
    assert.equal(refreshed.ok,true,JSON.stringify(refreshed));
    assert.notEqual(refreshed.revision.id,appended.revision.id);
    assert.equal((await call('getReadiness',scope({artifactId:id}))).readiness.state,
      'missing_information');
  });
  await t.test('audit insertion failure rolls back the complete operation', async () => {
    const newId = `lwd:${randomUUID()}`;
    const before = (await admin.query('SELECT count(*)::int AS n FROM living_workspace_gateway_claims')).rows[0].n;
    await admin.query('REVOKE INSERT ON living_workspace_gateway_audit FROM lw_gateway_runtime');
    const failed = await call('createDraft',scope({artifactId:newId,idempotencyKey:'rollback-1'}));
    assert.equal(failed.ok,false);
    assert.equal((await admin.query('SELECT count(*)::int AS n FROM living_workspace_gateway_claims')).rows[0].n,before);
    assert.equal((await admin.query('SELECT count(*)::int AS n FROM living_workspace_email_drafts WHERE id=$1',[newId])).rows[0].n,0);
    await admin.query('GRANT INSERT ON living_workspace_gateway_audit TO lw_gateway_runtime');
    const rollbackClient = await admin.connect();
    try {
      await rollbackClient.query('SET ROLE lw_migration_owner');
      await assert.rejects(rollbackClient.query(fs.readFileSync(path.join(root,
        'migrations/2026-12-15-living-workspace-gateway-authority.rollback.sql'),'utf8')),
      /living_workspace_gateway_history_exists/);
      await rollbackClient.query('ROLLBACK');
      await rollbackClient.query('RESET ROLE');
    } finally { rollbackClient.release(); }
  });
  await t.test('role separation and immutable history', async () => {
    const wrongRolePool = new Pool({connectionString:pg.connectionString,
      connectionTimeoutMillis:5000});
    const wrongRoleGateway = createGovernedDraftGateway({pool:wrongRolePool,
      callerAuthority:callers,sessionAuthority,enabled:true});
    assert.equal((await wrongRoleGateway.execute({callerProof:callers.authenticate(goodSocket),
      envelope:makeClaim('getDraft',scope({artifactId:id})),args:{}})).code,
    'gateway_role_mismatch');
    await wrongRolePool.end();
    await assert.rejects(runtime.query('SELECT * FROM living_workspace_email_drafts'), /permission denied/);
    await assert.rejects(runtime.query('SELECT * FROM living_workspace_gateway_public_keys'), /permission denied/);
    await assert.rejects(gatewayPool.query('SELECT * FROM prospects'), /permission denied/);
    await assert.rejects(runtime.query('INSERT INTO living_workspace_email_content_reviews DEFAULT VALUES'), /permission denied/);
    await assert.rejects(runtime.query('ALTER TABLE living_workspace_email_revisions DISABLE TRIGGER ALL'), /must be owner/);
    await assert.rejects(gatewayPool.query('ALTER TABLE living_workspace_email_revisions DISABLE TRIGGER ALL'), /must be owner/);
    await assert.rejects(runtime.query('SET ROLE lw_migration_owner'), /permission denied/);
    await assert.rejects(gatewayPool.query('SET ROLE lw_migration_owner'), /permission denied/);
    await assert.rejects(gatewayPool.query(`UPDATE living_workspace_gateway_public_keys SET state='revoked'`), /permission denied/);
    await assert.rejects(gatewayPool.query('UPDATE living_workspace_email_revisions SET content=content'), /permission denied/);
    const roles = (await admin.query(`SELECT c.relname,r.rolname FROM pg_class c
      JOIN pg_roles r ON c.relowner=r.oid WHERE c.relname IN
      ('living_workspace_email_drafts','living_workspace_gateway_claims')`)).rows;
    assert(roles.every(r=>r.rolname === 'lw_migration_owner'));
    const audit = (await admin.query(`SELECT count(*)::int AS n FROM living_workspace_gateway_audit`)).rows[0].n;
    const claims = (await admin.query(`SELECT count(*)::int AS n FROM living_workspace_gateway_claims`)).rows[0].n;
    assert.equal(audit,claims);
  });
  await t.test('foreign tenant cannot read, list, or enumerate history', async () => {
    const foreignFacts = {resolve: async ({claim})=>({
      sessionActive:true,actorActive:true,tenantActive:true,impersonating:false,
      sessionHash:'a'.repeat(64),actorId:'5',tenantId:'11',role:'manager',
      actorTenantId:'11',requestId:claim.requestId,humanEventValid:false,
      humanEventId:null,
    })};
    const foreignGateway = createGovernedDraftGateway({pool:gatewayPool,
      callerAuthority:callers,sessionAuthority:foreignFacts,enabled:true});
    async function foreign(operation, s) {
      return foreignGateway.execute({callerProof:callers.authenticate(goodSocket),
        envelope:makeClaim(operation,s,{actorId:'5',tenantId:'11'}),args:{}});
    }
    assert.deepEqual((await foreign('listDrafts',scope({pageLimit:10}))).artifacts,[]);
    assert.equal((await foreign('getDraft',scope({artifactId:id}))).code,'unavailable');
    assert.equal((await foreign('listRevisions',scope({artifactId:id,pageLimit:10}))).code,'unavailable');
    assert.equal((await foreign('listContentReviews',scope({artifactId:id,pageLimit:10}))).code,'unavailable');
  });
  await t.test('revocation and disable are fail closed', async () => {
    const keyAdmin2 = new Pool({ connectionString: pg.connectionString.replace('postgres@','lw_gateway_key_admin@') });
    await keyAdmin2.query(`UPDATE living_workspace_gateway_public_keys SET state='revoked' WHERE kid='synthetic-key'`);
    await assert.rejects(keyAdmin2.query(`UPDATE living_workspace_gateway_public_keys
      SET state='active' WHERE kid='synthetic-key'`), /key_reactivation_refused/);
    await assert.rejects(keyAdmin2.query(`UPDATE living_workspace_gateway_public_keys
      SET not_after=4102444800001 WHERE kid='synthetic-key'`), /key_reactivation_refused/);
    await keyAdmin2.end();
    assert.equal((await call('getDraft',scope({artifactId:id}))).ok,false);
    enabled = false;
    assert.equal((await call('getDraft',scope({artifactId:id}))).code,'gateway_disabled');
    assert.throws(()=>createGovernedDraftGateway({pool:gatewayPool,callerAuthority:callers,enabled:true}),
      /trust_dependencies_required/);
  });
});
