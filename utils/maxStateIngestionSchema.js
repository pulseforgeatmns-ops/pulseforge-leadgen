'use strict';

const pool = require('../db');
const fs = require('node:fs');
const path = require('node:path');
const { ensureClientArchitecture } = require('./clientContext');
const { ensureUsersTable } = require('../middleware/auth');

const schemaInitPromises = new WeakMap();

async function ensureMaxStateIngestionSchemaOnce(db, { ownerPreparation = false } = {}) {
  if (require('./runtimeSchema').managedSchema()) return;
  if (process.env.PF_PREPARED_RUNTIME_SCHEMA === '1') {
    const ready = require('./preparedRuntimeSchema');
    for (const table of ['max_operational_ingestions', 'max_evidence_artifacts',
      'max_ingestion_claims', 'max_ingestion_mutations',
      'max_open_expectations', 'max_ingestion_conflicts', 'max_ingestion_evidence_links']) {
      await ready.requireColumns(db, table, ['id']);
    }
    await ready.requireColumns(db, 'max_applied_claims', ['claim_fingerprint']);
    for (const index of ['idx_max_operational_ingestions_client_received',
      'idx_max_evidence_artifacts_ingestion', 'idx_max_ingestion_claims_ingestion',
      'idx_max_ingestion_mutations_ingestion', 'idx_max_open_expectations_client_status',
      'idx_max_open_expectations_prospect', 'idx_max_ingestion_evidence_links_entity']) {
      await ready.requireNamedIndex(db, index);
    }
    return;
  }
  if (db === pool) {
    await ensureClientArchitecture();
    await ensureUsersTable();
  }
  const migration = fs.readFileSync(
    path.join(__dirname, '..', 'migrations', '2026-10-05-max-reliability-state-ingestion.sql'),
    'utf8'
  );
  await db.query(ownerPreparation
    ? require('../scripts/lib/ownerMigrationSql005u').inOwnerTransaction(migration)
    : migration);
}

async function ensureMaxStateIngestionSchema(db = pool, options = {}) {
  if (options.ownerPreparation) return ensureMaxStateIngestionSchemaOnce(db, options);
  if (!schemaInitPromises.has(db)) {
    const promise = ensureMaxStateIngestionSchemaOnce(db).catch(err => {
      schemaInitPromises.delete(db);
      throw err;
    });
    schemaInitPromises.set(db, promise);
  }
  return schemaInitPromises.get(db);
}

module.exports = {
  ensureMaxStateIngestionSchema,
};
