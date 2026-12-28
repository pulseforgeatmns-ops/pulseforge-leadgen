'use strict';

let schemaReady = false;
let schemaPromise = null;

async function ensureSenderIdentityEventSchema(pool, { ownerPreparation = false } = {}) {
  if (require('./runtimeSchema').managedSchema()) return;
  if (ownerPreparation) {
    if (!pool) throw new Error('schema_preparation_database_required');
    await pool.query(`ALTER TABLE email_events
      ADD COLUMN IF NOT EXISTS sender_identity_status TEXT,
      ADD COLUMN IF NOT EXISTS sender_identity_reason TEXT`);
    return;
  }
  if (!pool || schemaReady) return;
  if (!schemaPromise) {
    schemaPromise = (async () => {
      if (process.env.PF_PREPARED_RUNTIME_SCHEMA === '1') {
        await require('./preparedRuntimeSchema').requireColumns(pool,
          'email_events', ['sender_identity_status', 'sender_identity_reason']);
        schemaReady = true;
        return;
      }
      await pool.query(`
        ALTER TABLE email_events
          ADD COLUMN IF NOT EXISTS sender_identity_status TEXT,
          ADD COLUMN IF NOT EXISTS sender_identity_reason TEXT
      `);
      schemaReady = true;
    })().catch((err) => {
      schemaPromise = null;
      if (err.code === '42P01' || err.code === '42703') return;
      throw err;
    });
  }
  await schemaPromise;
}

function resetSenderIdentityEventSchemaForTests() {
  schemaReady = false;
  schemaPromise = null;
}

module.exports = {
  ensureSenderIdentityEventSchema,
  resetSenderIdentityEventSchemaForTests,
};
