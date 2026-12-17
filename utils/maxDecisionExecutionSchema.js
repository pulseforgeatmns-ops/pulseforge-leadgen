'use strict';

const pool = require('../db');
const fs = require('node:fs');
const path = require('node:path');
const { ensureClientArchitecture } = require('./clientContext');
const { ensureUsersTable } = require('../middleware/auth');
const { ensureMaxStateIngestionSchema } = require('./maxStateIngestionSchema');

const schemaInitPromises = new WeakMap();

async function ensureMaxDecisionExecutionSchemaOnce(db, { ownerPreparation = false } = {}) {
  if (require('./runtimeSchema').managedSchema()) return;
  if (process.env.PF_PREPARED_RUNTIME_SCHEMA === '1') {
    const ready = require('./preparedRuntimeSchema');
    await ensureMaxStateIngestionSchema(db);
    for (const table of ['max_operational_decisions',
      'max_operational_action_intents', 'max_ao_follow_up_tasks']) {
      await ready.requireColumns(db, table, ['id']);
    }
    for (const index of ['idx_max_operational_decisions_client_created',
      'idx_max_operational_decisions_subject',
      'idx_max_operational_action_intents_decision',
      'idx_max_ao_follow_up_tasks_open']) await ready.requireNamedIndex(db, index);
    return;
  }
  if (db === pool) {
    await ensureClientArchitecture();
    await ensureUsersTable();
    await ensureMaxStateIngestionSchema(db);
  }
  const migration = fs.readFileSync(
    path.join(__dirname, '..', 'migrations', '2026-10-05-max-reliability-decision-execution.sql'),
    'utf8'
  );
  await db.query(ownerPreparation
    ? require('../scripts/lib/ownerMigrationSql005u').inOwnerTransaction(migration)
    : migration);
}

async function ensureMaxDecisionExecutionSchema(db = pool, options = {}) {
  if (options.ownerPreparation) return ensureMaxDecisionExecutionSchemaOnce(db, options);
  if (!schemaInitPromises.has(db)) {
    const promise = ensureMaxDecisionExecutionSchemaOnce(db).catch(err => {
      schemaInitPromises.delete(db);
      throw err;
    });
    schemaInitPromises.set(db, promise);
  }
  return schemaInitPromises.get(db);
}

module.exports = {
  ensureMaxDecisionExecutionSchema,
};
