'use strict';

const { test } = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const { Client, Pool } = require('pg');
const { startDisposablePostgres } = require('./helpers/disposablePostgres');
const { createGovernedDraftService } = require('../services/livingWorkspaceGovernedDraftService');

const root = path.join(__dirname, '..');
const migration = fs.readFileSync(path.join(root,
  'migrations/2026-12-14-living-workspace-governed-drafts.sql'), 'utf8');
const rollback = fs.readFileSync(path.join(root,
  'migrations/2026-12-14-living-workspace-governed-drafts.rollback.sql'), 'utf8');
const manager = tenant => ({ source: 'server_session', authenticated: true,
  activeTenantId: String(tenant), user: { id: tenant === 10 ? 2 : 5,
    role: 'manager', client_id: tenant, active: true } });
const content = { subject: 'A human draft', greeting: 'Hello,',
  bodyBlocks: [{ id: 'one', text: 'Operator authored.' }],
  signature: { closing: 'Best,', senderName: 'Alex' } };

async function baseSchema(db) {
  await db.query(`CREATE TABLE clients(id INTEGER PRIMARY KEY, active BOOLEAN NOT NULL,
      operator_switchable BOOLEAN NOT NULL);
    CREATE TABLE users(id INTEGER PRIMARY KEY, client_id INTEGER, role TEXT NOT NULL,
      active BOOLEAN NOT NULL);
    CREATE TABLE companies(id UUID PRIMARY KEY, client_id INTEGER NOT NULL,
      name TEXT, domain TEXT, website TEXT);
    CREATE TABLE prospects(id UUID PRIMARY KEY, client_id INTEGER NOT NULL,
      company_id UUID, email TEXT, email_verified BOOLEAN, email_status TEXT,
      do_not_contact BOOLEAN, is_synthetic BOOLEAN, enrichment_provenance JSONB,
      acquisition_metadata JSONB, ao_outreach_review_required BOOLEAN DEFAULT false);
    CREATE TABLE acquisition_missions(id TEXT PRIMARY KEY, tenant_id TEXT NOT NULL);
    INSERT INTO clients VALUES (10,true,true),(11,true,true);
    INSERT INTO users VALUES (1,NULL,'admin',true),(2,10,'manager',true),
      (3,10,'viewer',true),(4,10,'client',true),(5,11,'manager',true);
    INSERT INTO acquisition_missions VALUES ('m10','10'),('m11','11');`);
}

test('004K PostgreSQL 18 one-time migration, distinct roles and recovery', async t => {
  const pg = await startDisposablePostgres('lw-004k-pg18-');
  assert.equal(pg.serverMajor, 18, `Expected PostgreSQL 18, got ${pg.serverVersion}`);
  const owner = new Client({ connectionString: pg.connectionString });
  const blocker = new Client({ connectionString: pg.connectionString });
  const admin = new Pool({ connectionString: pg.connectionString });
  let runtime;
  t.after(async () => {
    if (runtime) await runtime.end();
    await owner.end(); await blocker.end(); await admin.end(); await pg.stop();
  });
  await owner.connect(); await blocker.connect();
  await baseSchema(admin);
  await admin.query(`CREATE ROLE lw_migration_owner NOLOGIN;
    CREATE ROLE lw_app_runtime LOGIN;
    REVOKE CREATE ON SCHEMA public FROM PUBLIC;
    GRANT USAGE, CREATE ON SCHEMA public TO lw_migration_owner;
    GRANT USAGE ON SCHEMA public TO lw_app_runtime;
    GRANT REFERENCES ON clients, users TO lw_migration_owner;`);
  await owner.query('SET ROLE lw_migration_owner');
  const before = await admin.query(`SELECT
    (SELECT count(*)::int FROM clients) AS clients,
    (SELECT count(*)::int FROM users) AS users,
    (SELECT count(*)::int FROM acquisition_missions) AS missions`);

  await t.test('advisory contention interrupts atomically and clean retry succeeds', async () => {
    assert.equal((await admin.query(`SELECT count(*)::int AS n FROM pg_class
      WHERE relnamespace='public'::regnamespace
      AND relname LIKE 'living_workspace_email_%'`)).rows[0].n, 0);
    await blocker.query('SELECT pg_advisory_lock(20261214,4)');
    try {
      await owner.query("SET statement_timeout='150ms'");
      await assert.rejects(owner.query(migration), e => e.code === '57014');
      await owner.query('ROLLBACK');
      assert.equal((await admin.query(`SELECT count(*)::int AS n FROM pg_class
        WHERE relnamespace='public'::regnamespace
        AND relname='living_workspace_email_drafts'`)).rows[0].n, 0);
    } finally {
      await blocker.query('SELECT pg_advisory_unlock(20261214,4)');
      await owner.query('SET statement_timeout=0');
    }
    await owner.query(migration);
    assert.deepEqual((await admin.query(`SELECT
      (SELECT count(*)::int FROM clients) AS clients,
      (SELECT count(*)::int FROM users) AS users,
      (SELECT count(*)::int FROM acquisition_missions) AS missions`)).rows, before.rows);
  });

  await t.test('objects, UUID, immutable triggers and one-time application are intact', async () => {
    const tables = await admin.query(`SELECT relname FROM pg_class WHERE relkind='r'
      AND relnamespace='public'::regnamespace
      AND relname LIKE 'living_workspace_email_%' ORDER BY relname`);
    assert.deepEqual(tables.rows.map(row => row.relname), [
      'living_workspace_email_audit', 'living_workspace_email_content_reviews',
      'living_workspace_email_drafts', 'living_workspace_email_revisions']);
    assert.equal((await admin.query('SELECT gen_random_uuid() IS NOT NULL AS ok')).rows[0].ok, true);
    const objects = await admin.query(`SELECT
      (SELECT count(*)::int FROM pg_indexes WHERE schemaname='public'
        AND indexname LIKE 'living_workspace_email_%') AS indexes,
      (SELECT count(*)::int FROM pg_constraint WHERE connamespace='public'::regnamespace
        AND conname LIKE 'living_workspace_email_%' AND contype='f') AS fks,
      (SELECT count(*)::int FROM pg_trigger WHERE NOT tgisinternal
        AND tgname LIKE 'living_workspace_email_%') AS triggers`);
    assert.ok(objects.rows[0].indexes >= 10);
    assert.ok(objects.rows[0].fks >= 4);
    assert.equal(objects.rows[0].triggers, 3);
    const ownership = await admin.query(`SELECT DISTINCT pg_get_userbyid(relowner) AS owner
      FROM pg_class WHERE relkind='r' AND relnamespace='public'::regnamespace
      AND relname LIKE 'living_workspace_email_%'`);
    assert.deepEqual(ownership.rows, [{ owner: 'lw_migration_owner' }]);
    assert.equal((await admin.query(`SELECT tgenabled FROM pg_trigger
      WHERE tgname='living_workspace_email_revision_immutable'`)).rows[0].tgenabled, 'O');
    await assert.rejects(owner.query(migration), e => e.code === '42P07');
    await owner.query('ROLLBACK');
    assert.equal((await admin.query(`SELECT count(*)::int AS n FROM pg_class
      WHERE relnamespace='public'::regnamespace
      AND relname='living_workspace_email_drafts'`)).rows[0].n, 1);
  });

  await admin.query(`GRANT SELECT ON clients, users, companies, prospects,
      acquisition_missions TO lw_app_runtime;
    GRANT SELECT, INSERT ON living_workspace_email_drafts TO lw_app_runtime;
    GRANT UPDATE (current_revision_id, recipient_ref, updated_at)
      ON living_workspace_email_drafts TO lw_app_runtime;
    GRANT SELECT, INSERT ON living_workspace_email_revisions,
      living_workspace_email_content_reviews,
      living_workspace_email_audit TO lw_app_runtime;`);
  runtime = new Pool({ connectionString: pg.connectionString.replace('postgres@', 'lw_app_runtime@') });
  const service = createGovernedDraftService({ pool: runtime });

  await t.test('runtime service works with bounded catalog privileges', async () => {
    const made = await service.createDraft({ context: manager(10), idempotencyKey: 'pg18-create-10' });
    assert.equal(made.ok, true, JSON.stringify(made));
    const saved = await service.appendRevision({ context: manager(10),
      artifactId: made.artifact.id, expectedRevisionId: null,
      content, recipientRef: null, idempotencyKey: 'pg18-revision-10' });
    assert.equal(saved.ok, true, JSON.stringify(saved));
    assert.equal((await service.getDraft({ context: manager(10),
      artifactId: made.artifact.id })).revision.id, saved.revision.id);
    const foreign = await service.createDraft({ context: manager(11), idempotencyKey: 'pg18-create-11' });
    assert.equal(foreign.ok, true, JSON.stringify(foreign));
    assert.equal((await service.getDraft({ context: manager(10),
      artifactId: foreign.artifact.id })).code, 'unavailable');
    assert.equal((await service.listDrafts({ context: { ...manager(10),
      user: { id: 3, role: 'viewer', client_id: 10, active: true } } })).code, 'forbidden');
    assert.equal((await service.listDrafts({ context: { ...manager(10),
      user: { id: 4, role: 'client', client_id: 10, active: true } } })).code, 'forbidden');
    const privileges = await runtime.query(`SELECT
      current_user AS runtime_role,
      has_schema_privilege(current_user,'public','CREATE') AS can_create_schema_objects,
      pg_has_role(current_user,'lw_migration_owner','MEMBER') AS is_migration_owner_member,
      has_table_privilege(current_user,'living_workspace_email_revisions','UPDATE') AS can_update_revisions,
      has_table_privilege(current_user,'living_workspace_email_revisions','DELETE') AS can_delete_revisions,
      has_table_privilege(current_user,'living_workspace_email_content_reviews','UPDATE') AS can_update_reviews,
      has_table_privilege(current_user,'living_workspace_email_audit','DELETE') AS can_delete_audit,
      has_table_privilege(current_user,'living_workspace_email_content_reviews','INSERT') AS can_insert_reviews,
      has_column_privilege(current_user,'living_workspace_email_drafts','current_revision_id','UPDATE') AS can_advance_pointer,
      has_column_privilege(current_user,'living_workspace_email_drafts','tenant_id','UPDATE') AS can_change_tenant`);
    assert.deepEqual(privileges.rows, [{ runtime_role: 'lw_app_runtime',
      can_create_schema_objects: false, is_migration_owner_member: false,
      can_update_revisions: false, can_delete_revisions: false,
      can_update_reviews: false, can_delete_audit: false,
      can_insert_reviews: true, can_advance_pointer: true, can_change_tenant: false }]);
  });

  await t.test('populated rollback refuses destruction; safe disable and forward read preserve records', async () => {
    await assert.rejects(owner.query(rollback), e => e.message.includes('living_workspace_history_exists'));
    await owner.query('ROLLBACK');
    await admin.query('UPDATE clients SET active=false WHERE id=10');
    assert.equal((await service.listDrafts({ context: manager(10) })).code, 'forbidden');
    await admin.query('UPDATE clients SET active=true WHERE id=10');
    const reopened = createGovernedDraftService({ pool: runtime });
    assert.equal((await reopened.listDrafts({ context: manager(10) })).artifacts.length, 1);
  });
});
