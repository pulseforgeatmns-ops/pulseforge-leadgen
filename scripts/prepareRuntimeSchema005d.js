'use strict';

// Explicit, migration-owner-side preparation for the auth and tenant paths
// converted in 005D. This is not called by server.js or a request handler.
async function prepare({ pool, ensureUsersTable, ensureClientArchitecture }) {
  const { rows: [identity] } = await pool.query(`
    SELECT current_user AS role_name,
      has_schema_privilege(current_user, 'public', 'CREATE') AS can_create
  `);
  if (!identity?.can_create) throw new Error('schema_preparation_owner_required');
  if (!process.env.PF_SCHEMA_PREPARATION_EXPECTED_ROLE
      || identity.role_name !== process.env.PF_SCHEMA_PREPARATION_EXPECTED_ROLE) {
    throw new Error('schema_preparation_role_mismatch');
  }
  await ensureUsersTable();
  await ensureClientArchitecture();
  return { role: identity.role_name, components: ['users', 'client_architecture'] };
}

async function main() {
  if (process.env.PF_SCHEMA_PREPARATION_APPROVED !== '1'
      || process.env.PF_PREPARED_RUNTIME_SCHEMA === '1') {
    throw new Error('explicit_schema_preparation_required');
  }
  const pool = require('../db');
  try {
    const result = await prepare({
      pool,
      ensureUsersTable: require('../middleware/auth').ensureUsersTable,
      ensureClientArchitecture: require('../utils/clientContext').ensureClientArchitecture,
    });
    process.stdout.write(JSON.stringify({ outcome: 'prepared', ...result }) + '\n');
  } finally {
    await pool.end();
  }
}

if (require.main === module) main().catch(error => {
  process.stderr.write(`${error.message}\n`);
  process.exitCode = 1;
});

module.exports = { prepare };
