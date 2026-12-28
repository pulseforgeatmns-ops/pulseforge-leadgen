'use strict';

const pool = require('../db');
const fs = require('node:fs');
const path = require('node:path');
const { ensureClientArchitecture } = require('./clientContext');
const { ensureUsersTable } = require('../middleware/auth');
const { ensureMaxDecisionExecutionSchema } = require('./maxDecisionExecutionSchema');

const schemaInitPromises = new WeakMap();

async function ensureMaxAttentionSchemaOnce(db, { ownerPreparation = false } = {}) {
  if (require('./runtimeSchema').managedSchema()) return;
  if (process.env.PF_PREPARED_RUNTIME_SCHEMA === '1') {
    const ready = require('./preparedRuntimeSchema');
    await ensureMaxDecisionExecutionSchema(db);
    for (const table of ['max_attention_items', 'max_attention_scheduler_runs',
      'max_attention_heartbeats']) await ready.requireColumns(db, table, ['id']);
    for (const index of ['idx_max_attention_items_due',
      'idx_max_attention_items_subject', 'idx_max_attention_scheduler_runs_started']) {
      await ready.requireNamedIndex(db, index);
    }
    return;
  }
  if (db === pool) {
    await ensureClientArchitecture();
    await ensureUsersTable();
  }
  await ensureMaxDecisionExecutionSchema(db, { ownerPreparation });
  const migration = fs.readFileSync(
    path.join(__dirname, '..', 'migrations', '2026-10-05-max-reliability-attention.sql'),
    'utf8'
  );
  await db.query(ownerPreparation
    ? require('../scripts/lib/ownerMigrationSql005u').inOwnerTransaction(migration)
    : migration);
}

async function ensureMaxAttentionSchema(db = pool, options = {}) {
  if (options.ownerPreparation) return ensureMaxAttentionSchemaOnce(db, options);
  if (!schemaInitPromises.has(db)) {
    const promise = ensureMaxAttentionSchemaOnce(db).catch(err => {
      schemaInitPromises.delete(db);
      throw err;
    });
    schemaInitPromises.set(db, promise);
  }
  return schemaInitPromises.get(db);
}

module.exports = {
  ensureMaxAttentionSchema,
};
