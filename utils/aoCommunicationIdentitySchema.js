'use strict';

const fs = require('node:fs');
const path = require('node:path');

const schemaInitPromises = new WeakMap();

async function ensureAoCommunicationIdentitySchemaOnce(db, { ownerPreparation = false } = {}) {
  if (require('./runtimeSchema').managedSchema()) return;
  if (process.env.PF_PREPARED_RUNTIME_SCHEMA === '1') {
    const ready = require('./preparedRuntimeSchema');
    await ready.requireColumns(db, 'ao_communication_identities', [
      'ao_id', 'tenant_id', 'email_address', 'phone_number', 'reply_to_address',
      'sender_enabled', 'mailbox_status', 'provider', 'mailbox_integration_id',
      'created_at', 'updated_at',
    ]);
    await ready.requireConstraint(db, 'ao_communication_identities',
      'ao_communication_identities_mailbox_status_check');
    await ready.requireIndex(db, 'ao_communication_identities',
      'ao_communication_identities_tenant_email_idx');
    await ready.requireIndex(db, 'ao_communication_identities',
      'ao_communication_identities_tenant_idx');
    return;
  }
  const migration = fs.readFileSync(
    path.join(__dirname, '..', 'migrations', '2026-10-06-ao-mailbox-001.sql'),
    'utf8'
  );
  await db.query(ownerPreparation
    ? require('../scripts/lib/ownerMigrationSql005u').inOwnerTransaction(migration)
    : migration);
}

async function ensureAoCommunicationIdentitySchema(db, options = {}) {
  if (options.ownerPreparation) return ensureAoCommunicationIdentitySchemaOnce(db, options);
  if (!schemaInitPromises.has(db)) {
    const promise = ensureAoCommunicationIdentitySchemaOnce(db).catch(err => {
      schemaInitPromises.delete(db);
      throw err;
    });
    schemaInitPromises.set(db, promise);
  }
  return schemaInitPromises.get(db);
}

module.exports = {
  ensureAoCommunicationIdentitySchema,
};
