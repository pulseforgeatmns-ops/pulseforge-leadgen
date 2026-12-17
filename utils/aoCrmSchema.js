'use strict';

const pool = require('../db');
const fs = require('node:fs');
const path = require('node:path');
const { ensureClientArchitecture } = require('./clientContext');
const { ensureUsersTable } = require('../middleware/auth');
const { ensureAoProspectRoutingSchema } = require('./aoProspectRoutingSchema');
const { ensureAoRosterSchema } = require('./aoRosterSchema');

const schemaInitPromises = new WeakMap();

async function ensureAoCrmSchemaOnce(db, { ownerPreparation = false } = {}) {
  if (require('./runtimeSchema').managedSchema()) return;
  if (process.env.PF_PREPARED_RUNTIME_SCHEMA === '1') {
    const ready = require('./preparedRuntimeSchema');
    if (db === pool) {
      await ensureClientArchitecture();
      await ensureUsersTable();
    }
    await ensureAoProspectRoutingSchema(db);
    await ensureAoRosterSchema(db);
    for (const table of [
      'ao_prospect_activity', 'ao_followup_drafts', 'ao_account_flags',
      'ao_flag_notifications', 'max_spreadsheet_proposals',
      'max_spreadsheet_contacts', 'max_spreadsheet_relationships',
      'max_spreadsheet_suppressions', 'max_spreadsheet_commit_requests',
      'max_spreadsheet_effects',
    ]) await ready.requireTable(db, table);
    for (const index of [
      'idx_prospects_ao_crm_owner', 'idx_ao_prospect_activity_prospect_created',
      'idx_ao_prospect_activity_tenant_ao_created',
      'idx_ao_followup_drafts_ao_created',
      'idx_ao_followup_drafts_tenant_account',
      'idx_ao_account_flags_account', 'idx_ao_account_flags_assignee_status',
      'idx_ao_account_flags_client_open', 'idx_ao_account_flags_conversation',
      'idx_ao_account_flags_idempotency_active',
      'idx_ao_flag_notifications_user_unread',
      'idx_ao_max_reports_canonical_flag',
    ]) await ready.requireNamedIndex(db, index);
    return;
  }
  if (db === pool) {
    await ensureClientArchitecture();
    await ensureUsersTable();
    await ensureAoProspectRoutingSchema(db);
  }
  const migration = fs.readFileSync(
    path.join(__dirname, '..', 'migrations', '2026-09-28-ao-crm-001.sql'),
    'utf8'
  );
  const ownerSql = sql => ownerPreparation
    ? require('../scripts/lib/ownerMigrationSql005u').inOwnerTransaction(sql)
    : sql;
  await db.query(ownerSql(migration));
  const followupMigration = fs.readFileSync(
    path.join(__dirname, '..', 'migrations', '2026-09-29-ao-followup-001.sql'),
    'utf8'
  );
  await db.query(ownerSql(followupMigration));
  const workflowMigration = fs.readFileSync(
    path.join(__dirname, '..', 'migrations', '2026-09-30-ao-workflow-002-flags.sql'),
    'utf8'
  );
  await db.query(ownerSql(workflowMigration));
  const flagInboxMigration = fs.readFileSync(
    path.join(__dirname, '..', 'migrations', '2026-10-06-ao-flag-inbox-001.sql'),
    'utf8'
  );
  await db.query(ownerSql(flagInboxMigration));
  const conversationFlagMigration = fs.readFileSync(
    path.join(__dirname, '..', 'migrations', '2026-10-06-ao-flag-inbox-002-conversation.sql'),
    'utf8'
  );
  await db.query(ownerSql(conversationFlagMigration));
  await ensureAoRosterSchema(db, { ownerPreparation });
  // Spreadsheet review reads these tables before it can create a proposal.
  // Provision them with the other CRM migrations, never during ingestion.
  const spreadsheetMigration = fs.readFileSync(
    path.join(__dirname, '..', 'migrations', '2026-10-07-max-spreadsheet-reliability.sql'),
    'utf8'
  );
  await db.query(ownerSql(spreadsheetMigration));
}

async function ensureAoCrmSchema(db = pool, options = {}) {
  if (options.ownerPreparation) return ensureAoCrmSchemaOnce(db, options);
  if (!schemaInitPromises.has(db)) {
    const promise = ensureAoCrmSchemaOnce(db).catch(err => {
      schemaInitPromises.delete(db);
      throw err;
    });
    schemaInitPromises.set(db, promise);
  }
  return schemaInitPromises.get(db);
}

module.exports = {
  ensureAoCrmSchema,
};
