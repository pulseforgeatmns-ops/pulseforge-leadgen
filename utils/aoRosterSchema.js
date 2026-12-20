'use strict';

const fs = require('node:fs');
const path = require('node:path');
const pool = require('../db');
const { ensureUsersTable } = require('../middleware/auth');

const schemaInitPromises = new WeakMap();

const AO_OPERATIONAL_STATUSES = Object.freeze(['active', 'paused', 'inactive']);
const AO_REVIEW_BUCKETS = Object.freeze(['needs_reassignment', 'transferred_from_inactive_ao']);

async function ensureAoRosterSchemaOnce(db, { ownerPreparation = false } = {}) {
  if (require('./runtimeSchema').managedSchema()) return;
  if (process.env.PF_PREPARED_RUNTIME_SCHEMA === '1') {
    const ready = require('./preparedRuntimeSchema');
    await ready.requireColumns(db, 'users', ['ao_operational_status']);
    await ready.requireColumns(db, 'prospects', [
      'assigned_ao_id', 'ao_review_bucket', 'ao_reassignment_at',
    ]);
    await ready.requireConstraint(db, 'users', 'users_ao_operational_status_check');
    await ready.requireConstraint(db, 'prospects', 'prospects_ao_review_bucket_check');
    await ready.requireIndex(db, 'prospects', 'idx_prospects_ao_review_bucket');
    return;
  }
  if (db === pool) {
    await ensureUsersTable();
  }
  const migration = fs.readFileSync(
    path.join(__dirname, '..', 'migrations', '2026-10-05-ao-roster-reassign-001.sql'),
    'utf8'
  );
  await db.query(ownerPreparation
    ? require('../scripts/lib/ownerMigrationSql005u').inOwnerTransaction(migration)
    : migration);
}

async function ensureAoRosterSchema(db = pool, options = {}) {
  if (options.ownerPreparation) return ensureAoRosterSchemaOnce(db, options);
  if (!schemaInitPromises.has(db)) {
    const promise = ensureAoRosterSchemaOnce(db).catch(err => {
      schemaInitPromises.delete(db);
      throw err;
    });
    schemaInitPromises.set(db, promise);
  }
  return schemaInitPromises.get(db);
}

module.exports = {
  ensureAoRosterSchema,
  AO_OPERATIONAL_STATUSES,
  AO_REVIEW_BUCKETS,
};
