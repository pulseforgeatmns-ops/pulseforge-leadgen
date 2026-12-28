'use strict';

const pool = require('../db');
const fs = require('node:fs');
const path = require('node:path');
const { ensureClientArchitecture } = require('./clientContext');
const { ensureUsersTable } = require('../middleware/auth');

const schemaInitPromises = new WeakMap();

async function ensureAoDispositionSchemaOnce(db, { ownerPreparation = false } = {}) {
  if (require('./runtimeSchema').managedSchema()) return;
  if (process.env.PF_PREPARED_RUNTIME_SCHEMA === '1') {
    const ready = require('./preparedRuntimeSchema');
    for (const table of ['prospects', 'ao_leads']) {
      await ready.requireColumns(db, table, [
        'disposition_status', 'dead_reason', 'dead_note', 'dead_at', 'dead_by',
      ]);
      await ready.requireConstraint(db, table, `${table}_disposition_status_check`);
      await ready.requireConstraint(db, table, `${table}_dead_reason_check`);
      await ready.requireIndex(db, table, table === 'prospects'
        ? 'idx_prospects_ao_disposition_active' : 'idx_ao_leads_disposition_active');
    }
    return;
  }
  if (db === pool) {
    await ensureClientArchitecture();
    await ensureUsersTable();
  }
  const migration = fs.readFileSync(
    path.join(__dirname, '..', 'migrations', '2026-10-05-ao-queue-dead-001.sql'),
    'utf8'
  );
  await db.query(ownerPreparation
    ? require('../scripts/lib/ownerMigrationSql005u').inOwnerTransaction(migration)
    : migration);
}

async function ensureAoDispositionSchema(db = pool, options = {}) {
  if (options.ownerPreparation) return ensureAoDispositionSchemaOnce(db, options);
  if (!schemaInitPromises.has(db)) {
    const promise = ensureAoDispositionSchemaOnce(db).catch(err => {
      schemaInitPromises.delete(db);
      throw err;
    });
    schemaInitPromises.set(db, promise);
  }
  return schemaInitPromises.get(db);
}

module.exports = {
  ensureAoDispositionSchema,
};
