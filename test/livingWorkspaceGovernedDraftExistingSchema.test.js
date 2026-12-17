'use strict';

const { test } = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const { Pool } = require('pg');
const { startDisposablePostgres } = require('./helpers/disposablePostgres');
const { createGovernedDraftService } = require('../services/livingWorkspaceGovernedDraftService');
const contract = require('../packages/living-workspace/GovernedDraftContract');

const root = path.join(__dirname, '..');
const file = name => fs.readFileSync(path.join(root, 'migrations', name), 'utf8');
const prospectId = '30000000-0000-4000-8000-000000000001';
const companyId = '40000000-0000-4000-8000-000000000001';
const content = { subject: 'An introduction', greeting: 'Hello Mara,',
  bodyBlocks: [{ id: 'one', text: 'Operator-authored first paragraph.' },
    { id: 'two', text: 'Operator-authored second paragraph.' }],
  signature: { closing: 'Best,', senderName: 'Alex' } };
const principal = (id, role, clientId = 10) => ({ source: 'server_session',
  authenticated: true, activeTenantId: String(clientId),
  user: { id, role, client_id: clientId, active: true } });
let sequence = 0;
const key = () => `004d-${++sequence}`;
const digest = evidence => require('node:crypto').createHash('sha256')
  .update(contract.canonicalJson({ domain: 'living_workspace_recipient_evidence.v1', evidence }), 'utf8')
  .digest('hex');

async function coreSchema(db) {
  // Existing application bootstrap shapes: clientContext, middleware/auth,
  // and UUID CRM identity used by the acquisition migrations.
  await db.query(`
    CREATE TABLE clients(id SERIAL PRIMARY KEY, name TEXT NOT NULL, slug TEXT NOT NULL,
      active BOOLEAN NOT NULL DEFAULT true);
    CREATE TABLE users(id SERIAL PRIMARY KEY, name TEXT NOT NULL, email TEXT NOT NULL UNIQUE,
      password_hash TEXT NOT NULL, role TEXT NOT NULL CHECK(role IN
      ('admin','manager','setter','closer','sales','viewer','client','ao','cleaner','facility_client')),
      client_id INTEGER, active BOOLEAN NOT NULL DEFAULT true,
      created_at TIMESTAMPTZ DEFAULT NOW(), last_login_at TIMESTAMPTZ);
    CREATE TABLE companies(id UUID PRIMARY KEY, client_id INTEGER NOT NULL REFERENCES clients(id),
      name TEXT, domain TEXT, website TEXT);
    CREATE TABLE prospects(id UUID PRIMARY KEY, client_id INTEGER NOT NULL REFERENCES clients(id),
      company_id UUID REFERENCES companies(id), email TEXT, email_verified BOOLEAN,
      email_status TEXT, do_not_contact BOOLEAN, is_synthetic BOOLEAN,
      enrichment_provenance JSONB, acquisition_metadata JSONB,
      ao_outreach_review_required BOOLEAN DEFAULT false);
    INSERT INTO clients(id,name,slug) VALUES (10,'Northgate','northgate'),(11,'Other','other');
    INSERT INTO users(id,name,email,password_hash,role,client_id) VALUES
      (1,'Admin','admin@local.invalid','x','admin',NULL),
      (2,'Manager','manager@local.invalid','x','manager',10),
      (3,'Viewer','viewer@local.invalid','x','viewer',10),
      (4,'Client','client@local.invalid','x','client',10),
      (5,'Unbound','unbound@local.invalid','x','manager',NULL),
      (6,'Other manager','other@local.invalid','x','manager',11);
    INSERT INTO companies(id,client_id,name,domain,website) VALUES
      ('${companyId}',10,'Northgate Bakery','northgatebakery.com','https://northgatebakery.com');
    INSERT INTO prospects(id,client_id,company_id,email,email_verified,email_status,
      do_not_contact,is_synthetic,enrichment_provenance,acquisition_metadata)
      VALUES ('${prospectId}',10,'${companyId}','mara@northgatebakery.com',true,
      'verified',false,false,'{"email":{"source":"existing_crm"}}'::jsonb,
      '{"contactResolution":{"finalState":"VERIFIED_FOUNDER_EMAIL","bestEmail":"mara@northgatebakery.com"}}'::jsonb);
  `);
}

test('004D accepts 004C against existing tenant, auth, CRM and AMO schema', async t => {
  const pg = await startDisposablePostgres('lw-004d-');
  const db = new Pool({ connectionString: pg.connectionString, max: 8 });
  t.after(async () => { await db.end(); await pg.stop(); });
  await coreSchema(db);
  await db.query(file('2026-10-06-operator-switchable-clients.sql'));
  await db.query(file('2026-08-19-acquisition-mission-orchestration.sql'));
  await db.query(file('2026-09-06-acquisition-knowledge.sql'));
  await db.query(file('2026-09-10-ak-prospect-operationalization.sql'));
  await db.query(`INSERT INTO acquisition_missions
    (id,tenant_id,client_id,stage,status,objective)
    VALUES ('mission-10','10',10,'READY','pending','Existing mission')`);
  const before = await db.query(`SELECT
    (SELECT count(*)::int FROM prospects) AS prospects,
    (SELECT count(*)::int FROM companies) AS companies,
    (SELECT count(*)::int FROM acquisition_missions) AS missions`);
  await db.query(file('2026-12-14-living-workspace-governed-drafts.sql'));
  const service = createGovernedDraftService({ pool: db });
  const manager = principal(2, 'manager');
  const viewer = principal(3, 'viewer');
  const admin = { ...principal(1, 'admin'),
    user: { id: 1, role: 'admin', client_id: null, active: true } };

  await t.test('migration preserves source records and tenant foreign keys', async () => {
    const after = await db.query(`SELECT
      (SELECT count(*)::int FROM prospects) AS prospects,
      (SELECT count(*)::int FROM companies) AS companies,
      (SELECT count(*)::int FROM acquisition_missions) AS missions`);
    assert.deepEqual(after.rows, before.rows);
    const constraints = await db.query(`SELECT conname FROM pg_constraint
      WHERE conrelid IN ('living_workspace_email_drafts'::regclass,
        'living_workspace_email_revisions'::regclass,
        'living_workspace_email_content_reviews'::regclass)
        AND contype IN ('f','u','p')`);
    assert.ok(constraints.rows.length >= 12);
    const broken = await db.query(`SELECT conname FROM pg_constraint
      WHERE conname LIKE 'living_workspace_email_%' AND NOT convalidated`);
    assert.equal(broken.rows.length, 0);
  });

  await t.test('all eight operations work with pre-mission and CRM-backed drafts', async () => {
    const made = await service.createDraft({ context: manager, idempotencyKey: key() });
    assert.equal(made.ok, true, JSON.stringify(made));
    assert.equal(made.artifact.missionRef, null);
    const unknown = await service.appendRevision({ context: manager,
      artifactId: made.artifact.id, expectedRevisionId: null, content,
      recipientRef: null, idempotencyKey: key() });
    assert.equal(unknown.ok, true, JSON.stringify(unknown));
    assert.equal((await service.getReadiness({ context: manager,
      artifactId: made.artifact.id })).readiness.state, 'missing_information');
    const selected = await service.appendRevision({ context: manager,
      artifactId: made.artifact.id, expectedRevisionId: unknown.revision.id,
      content, recipientRef: prospectId, idempotencyKey: key() });
    assert.equal(selected.ok, true, JSON.stringify(selected));
    assert.deepEqual(selected.revision.content.bodyBlocks, content.bodyBlocks);
    assert.equal((await service.getReadiness({ context: manager,
      artifactId: made.artifact.id })).readiness.state, 'ready_for_content_review');
    const review = await service.submitContentReview({ context: { ...manager, humanControl: true },
      artifactId: made.artifact.id, expectedRevisionId: selected.revision.id,
      expectedContentDigest: selected.revision.contentDigest,
      expectedRecipientRef: prospectId,
      expectedEvidenceVersion: selected.revision.recipientEvidence.evidenceVersion,
      expectedEvidenceDigest: digest(selected.revision.recipientEvidence),
      decision: 'approved', action: 'approve_content_review', idempotencyKey: key() });
    assert.equal(review.ok, true, JSON.stringify(review));
    assert.equal(review.receipt.sendAuthority, false);
    assert.equal((await service.getReadiness({ context: manager,
      artifactId: made.artifact.id })).readiness.state, 'content_review_approved');
    assert.equal((await service.getDraft({ context: manager,
      artifactId: made.artifact.id })).revision.id, selected.revision.id);
    assert.ok((await service.listDrafts({ context: manager })).artifacts.some(a => a.id === made.artifact.id));
    assert.equal((await service.listRevisions({ context: manager,
      artifactId: made.artifact.id })).revisions.length, 2);
    assert.equal((await service.listContentReviews({ context: manager,
      artifactId: made.artifact.id })).reviews.length, 1);
    const unchanged = await service.refreshRecipientEvidence({ context: manager,
      artifactId: made.artifact.id, expectedRevisionId: selected.revision.id,
      idempotencyKey: key() });
    assert.equal(unchanged.unchanged, true);
    await db.query(`UPDATE prospects SET do_not_contact=true WHERE id=$1`, [prospectId]);
    assert.equal((await service.getReadiness({ context: manager,
      artifactId: made.artifact.id })).readiness.state, 'missing_information');
    const changed = await service.refreshRecipientEvidence({ context: manager,
      artifactId: made.artifact.id, expectedRevisionId: selected.revision.id,
      idempotencyKey: key() });
    assert.equal(changed.ok, true, JSON.stringify(changed));
    assert.notEqual(changed.revision.id, selected.revision.id);
    assert.equal(changed.revision.recipientEvidence.eligibility, 'blocked');
  });

  await t.test('admin can use all operations; human control is required for review', async () => {
    await db.query(`UPDATE prospects SET do_not_contact=false WHERE id=$1`, [prospectId]);
    const made = await service.createDraft({ context: admin, idempotencyKey: key() });
    assert.equal(made.ok, true, JSON.stringify(made));
    const saved = await service.appendRevision({ context: admin,
      artifactId: made.artifact.id, expectedRevisionId: null, recipientRef: prospectId,
      content, idempotencyKey: key() });
    assert.equal(saved.ok, true, JSON.stringify(saved));
    assert.equal((await service.getDraft({ context: admin,
      artifactId: made.artifact.id })).revision.id, saved.revision.id);
    const adminOtherTenant = { ...admin, activeTenantId: '11' };
    assert.equal((await service.getDraft({ context: adminOtherTenant,
      artifactId: made.artifact.id })).code, 'unavailable');
    assert.equal((await service.listDrafts({ context: adminOtherTenant })).artifacts.length, 0);
    assert.ok((await service.listDrafts({ context: admin })).artifacts.some(a => a.id === made.artifact.id));
    assert.equal((await service.getReadiness({ context: admin,
      artifactId: made.artifact.id })).readiness.state, 'ready_for_content_review');
    const reviewArgs = { artifactId: made.artifact.id,
      expectedRevisionId: saved.revision.id,
      expectedContentDigest: saved.revision.contentDigest,
      expectedRecipientRef: prospectId,
      expectedEvidenceVersion: saved.revision.recipientEvidence.evidenceVersion,
      expectedEvidenceDigest: digest(saved.revision.recipientEvidence),
      decision: 'approved', action: 'approve_content_review', idempotencyKey: key() };
    assert.equal((await service.submitContentReview({ context: admin, ...reviewArgs })).code,
      'unauthorized_review');
    const approved = await service.submitContentReview({
      context: { ...admin, humanControl: true }, ...reviewArgs });
    assert.equal(approved.ok, true, JSON.stringify(approved));
    assert.equal(approved.receipt.authorityScope, 'content_review_only');
    assert.equal(approved.receipt.sendAuthority, false);
    assert.equal((await service.listRevisions({ context: admin,
      artifactId: made.artifact.id })).revisions.length, 1);
    assert.equal((await service.listContentReviews({ context: admin,
      artifactId: made.artifact.id })).reviews.length, 1);
    assert.equal((await service.refreshRecipientEvidence({ context: admin,
      artifactId: made.artifact.id, expectedRevisionId: saved.revision.id,
      idempotencyKey: key() })).unchanged, true);
  });

  await t.test('viewer is denied every operation regardless of tenant binding', async () => {
    const made = await service.createDraft({ context: manager, idempotencyKey: key() });
    const attempts = [
      service.createDraft({ context: viewer, idempotencyKey: key() }),
      service.getDraft({ context: viewer, artifactId: made.artifact.id }),
      service.listDrafts({ context: viewer }),
      service.appendRevision({ context: viewer, artifactId: made.artifact.id,
        expectedRevisionId: null, recipientRef: null, content, idempotencyKey: key() }),
      service.refreshRecipientEvidence({ context: viewer, artifactId: made.artifact.id,
        expectedRevisionId: 'a'.repeat(64), idempotencyKey: key() }),
      service.getReadiness({ context: viewer, artifactId: made.artifact.id }),
      service.submitContentReview({ context: { ...viewer, humanControl: true },
        artifactId: made.artifact.id, action: 'approve_content_review',
        decision: 'approved', idempotencyKey: key() }),
      service.listRevisions({ context: viewer, artifactId: made.artifact.id }),
      service.listContentReviews({ context: viewer, artifactId: made.artifact.id }),
    ];
    for (const result of await Promise.all(attempts))
      assert.deepEqual(result, { ok: false, code: 'forbidden' });
    await db.query("UPDATE users SET role='viewer' WHERE id=2");
    assert.equal((await service.getDraft({ context: manager,
      artifactId: made.artifact.id })).code, 'forbidden');
    assert.equal((await service.listDrafts({ context: manager })).code, 'forbidden');
    await db.query("UPDATE users SET role='manager' WHERE id=2");
    assert.equal((await service.getDraft({ context: manager,
      artifactId: made.artifact.id })).ok, true);
  });

  await t.test('unbound, cross-tenant, client and unknown roles fail closed', async () => {
    const made = await service.createDraft({ context: manager, idempotencyKey: key() });
    assert.equal((await service.getDraft({ context: principal(6, 'manager', 11),
      artifactId: made.artifact.id })).code, 'unavailable');
    assert.equal((await service.listDrafts({ context: principal(5, 'manager', 10) })).code, 'forbidden');
    assert.equal((await service.listDrafts({ context: principal(4, 'client') })).code, 'forbidden');
    assert.equal((await service.listDrafts({ context: { ...manager,
      user: { ...manager.user, role: 'unknown' } } })).code, 'forbidden');
    assert.equal((await service.createDraft({ context: viewer, idempotencyKey: key() })).code, 'forbidden');
    assert.equal((await service.submitContentReview({ context: { ...manager, humanControl: false },
      artifactId: made.artifact.id, action: 'approve_content_review', decision: 'approved',
      idempotencyKey: key() })).code, 'unauthorized_review');
  });

  await t.test('safe disable retains rows and recovers after tenant reenable', async () => {
    const made = await service.createDraft({ context: manager, idempotencyKey: key() });
    await db.query('UPDATE clients SET operator_switchable=false WHERE id=10');
    assert.equal((await service.getDraft({ context: manager,
      artifactId: made.artifact.id })).code, 'forbidden');
    assert.equal((await service.createDraft({ context: manager, idempotencyKey: key() })).code, 'forbidden');
    assert.equal((await db.query(`SELECT count(*)::int AS count FROM living_workspace_email_drafts
      WHERE tenant_id=10 AND id=$1`, [made.artifact.id])).rows[0].count, 1);
    await db.query('UPDATE clients SET operator_switchable=true WHERE id=10');
    assert.equal((await service.getDraft({ context: manager,
      artifactId: made.artifact.id })).ok, true);
    await db.query('UPDATE clients SET active=false WHERE id=10');
    assert.equal((await service.getDraft({ context: manager,
      artifactId: made.artifact.id })).code, 'forbidden');
    await db.query('UPDATE clients SET active=true WHERE id=10');
    assert.equal((await service.getDraft({ context: manager,
      artifactId: made.artifact.id })).ok, true);
  });

  await t.test('old drafts and their audit remain without expiry or purge', async () => {
    const oldService = createGovernedDraftService({ pool: db,
      clock: () => new Date('2020-01-01T00:00:00.000Z') });
    const made = await oldService.createDraft({ context: manager, idempotencyKey: key() });
    assert.equal(made.ok, true, JSON.stringify(made));
    const revision = await oldService.appendRevision({ context: manager,
      artifactId: made.artifact.id, expectedRevisionId: null,
      recipientRef: null, content, idempotencyKey: key() });
    assert.equal(revision.ok, true, JSON.stringify(revision));
    assert.equal((await service.getDraft({ context: manager,
      artifactId: made.artifact.id })).revision.id, revision.revision.id);
    const audit = await db.query(`SELECT event FROM living_workspace_email_audit
      WHERE tenant_id=10 AND artifact_id=$1 ORDER BY at`, [made.artifact.id]);
    assert.deepEqual(audit.rows.map(row => row.event), ['created', 'revision_created']);
    await assert.rejects(db.query(`DELETE FROM living_workspace_email_audit
      WHERE tenant_id=10 AND artifact_id=$1`, [made.artifact.id]),
    /living_workspace_history_immutable/);
  });

  await t.test('guarded rollback refuses populated tables', async () => {
    await assert.rejects(db.query(file('2026-12-14-living-workspace-governed-drafts.rollback.sql')));
    assert.equal((await db.query(`SELECT to_regclass('living_workspace_email_drafts') AS present`))
      .rows[0].present, 'living_workspace_email_drafts');
  });
});
