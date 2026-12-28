'use strict';

const pool = require('../db');
const fs = require('node:fs');
const path = require('node:path');
const { ensureClientArchitecture } = require('./clientContext');
const { ensureUsersTable } = require('../middleware/auth');
const { ensureAoRosterSchema } = require('./aoRosterSchema');
const { ensureAoDispositionSchema } = require('./aoDispositionSchema');

const schemaInitPromises = new WeakMap();

async function ensureAoProspectRoutingSchemaOnce(db, { ownerPreparation = false } = {}) {
  if (require('./runtimeSchema').managedSchema()) return;
  if (process.env.PF_PREPARED_RUNTIME_SCHEMA === '1') {
    const ready = require('./preparedRuntimeSchema');
    if (db === pool) {
      await ensureClientArchitecture();
      await ensureUsersTable();
    }
    await ready.requireColumns(db, 'prospects', [
      'prospect_motion', 'ao_fit_score', 'ao_fit_reason', 'assigned_ao_id',
      'ao_assignment_reason', 'ao_assignment_category', 'recommended_angle',
      'recommended_first_action', 'advisory_stage', 'last_debrief_status',
      'next_action', 'next_action_owner', 'next_action_due_at',
    ]);
    for (const table of ['ao_prospect_tasks', 'ao_advisory_debriefs']) {
      await ready.requireColumns(db, table, ['id', 'client_id', 'prospect_id']);
    }
    for (const index of ['idx_prospects_ao_routing',
      'prospects_client_id_id_ao_routing_uidx',
      'users_client_id_id_ao_routing_uidx']) await ready.requireNamedIndex(db, index);
    await ensureAoRosterSchema(db);
    await ensureAoDispositionSchema(db);
    return;
  }
  if (db === pool) {
    await ensureClientArchitecture();
    await ensureUsersTable();
  }
  const migration = fs.readFileSync(
    path.join(__dirname, '..', 'migrations', '2026-09-22-ao-prospect-routing.sql'),
    'utf8'
  );
  await db.query(ownerPreparation
    ? require('../scripts/lib/ownerMigrationSql005u').inOwnerTransaction(migration)
    : migration);
  await ensureAoRosterSchema(db, { ownerPreparation });
  await ensureAoDispositionSchema(db, { ownerPreparation });
}

async function ensureAoProspectRoutingSchema(db = pool, options = {}) {
  if (options.ownerPreparation) return ensureAoProspectRoutingSchemaOnce(db, options);
  if (!schemaInitPromises.has(db)) {
    const promise = ensureAoProspectRoutingSchemaOnce(db).catch(err => {
      schemaInitPromises.delete(db);
      throw err;
    });
    schemaInitPromises.set(db, promise);
  }
  return schemaInitPromises.get(db);
}

module.exports = {
  ensureAoProspectRoutingSchema,
};
