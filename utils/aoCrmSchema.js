'use strict';

const pool = require('../db');
const fs = require('node:fs');
const path = require('node:path');
const { ensureClientArchitecture } = require('./clientContext');
const { ensureUsersTable } = require('../middleware/auth');
const { ensureAoProspectRoutingSchema } = require('./aoProspectRoutingSchema');
const { ensureAoRosterSchema } = require('./aoRosterSchema');

const schemaInitPromises = new WeakMap();

async function ensureAoCrmSchemaOnce(db) {
  if (require('./runtimeSchema').managedSchema()) return;
  if (db === pool) {
    await ensureClientArchitecture();
    await ensureUsersTable();
    await ensureAoProspectRoutingSchema(db);
  }
  const migration = fs.readFileSync(
    path.join(__dirname, '..', 'migrations', '2026-09-28-ao-crm-001.sql'),
    'utf8'
  );
  await db.query(migration);
  const followupMigration = fs.readFileSync(
    path.join(__dirname, '..', 'migrations', '2026-09-29-ao-followup-001.sql'),
    'utf8'
  );
  await db.query(followupMigration);
  const workflowMigration = fs.readFileSync(
    path.join(__dirname, '..', 'migrations', '2026-09-30-ao-workflow-002-flags.sql'),
    'utf8'
  );
  await db.query(workflowMigration);
  const flagInboxMigration = fs.readFileSync(
    path.join(__dirname, '..', 'migrations', '2026-10-06-ao-flag-inbox-001.sql'),
    'utf8'
  );
  await db.query(flagInboxMigration);
  const conversationFlagMigration = fs.readFileSync(
    path.join(__dirname, '..', 'migrations', '2026-10-06-ao-flag-inbox-002-conversation.sql'),
    'utf8'
  );
  await db.query(conversationFlagMigration);
  await ensureAoRosterSchema(db);
  // Spreadsheet review reads these tables before it can create a proposal.
  // Provision them with the other CRM migrations, never during ingestion.
  const spreadsheetMigration = fs.readFileSync(
    path.join(__dirname, '..', 'migrations', '2026-10-07-max-spreadsheet-reliability.sql'),
    'utf8'
  );
  await db.query(spreadsheetMigration);
}

async function ensureAoCrmSchema(db = pool) {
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
