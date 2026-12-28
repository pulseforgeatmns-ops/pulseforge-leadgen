'use strict';

/**
 * Tenant-scoped external identity for mission-bound CRM admission.
 * google_place_id links Scout Place-ID candidates to companies rows.
 */

let schemaPromise;

function ensureMissionBoundCrmSchema(pool = require('../db'),
  { ownerPreparation = false } = {}) {
  if (require('./runtimeSchema').managedSchema()) return Promise.resolve();
  if (process.env.PF_PREPARED_RUNTIME_SCHEMA === '1') {
    const ready = require('./preparedRuntimeSchema');
    return ready.requireColumns(pool, 'companies', ['google_place_id'])
      .then(() => ready.requireIndex(pool, 'companies', 'companies_client_google_place_id_idx'));
  }
  const action = () => pool.query(`
      ALTER TABLE companies
        ADD COLUMN IF NOT EXISTS google_place_id TEXT;

      CREATE UNIQUE INDEX IF NOT EXISTS companies_client_google_place_id_idx
        ON companies (client_id, google_place_id)
        WHERE google_place_id IS NOT NULL AND TRIM(google_place_id) <> '';
    `);
  if (ownerPreparation) return action();
  if (!schemaPromise) {
    schemaPromise = action().catch((err) => {
      schemaPromise = null;
      throw err;
    });
  }
  return schemaPromise;
}

module.exports = {
  ensureMissionBoundCrmSchema,
};
