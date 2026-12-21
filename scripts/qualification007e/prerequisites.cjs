'use strict';

const assert = require('node:assert/strict');
const path = require('node:path');

module.exports = async (pool, query, fault, record) => {
  switch (fault) {
    case 'jsonb':
      await query.call(pool, `
        ALTER TABLE clients ALTER COLUMN enabled_agents DROP DEFAULT;
        ALTER TABLE clients ALTER COLUMN enabled_agents TYPE jsonb USING to_jsonb(enabled_agents);
        ALTER TABLE clients ALTER COLUMN enabled_agents SET DEFAULT '["scout"]'::jsonb
      `);
      return;
    case 'sequence':
      await query.call(pool, `
        ALTER TABLE clients ALTER COLUMN id DROP DEFAULT;
        DROP SEQUENCE clients_id_seq
      `);
      return;
    case 'roster':
      await query.call(pool, 'ALTER TABLE prospects DROP COLUMN assigned_ao_id');
      return;
    case 'scoped-tables':
      break;
    default:
      assert.fail('Unknown fixture control');
  }

  // Isolate each missing table from the real server's concurrent initializers.
  // Run the same legacy phase against its transaction and roll it back.
  const { ensureClientArchitecture } = require(path.join(process.cwd(), 'utils/clientContext'));
  const client = await pool.connect();
  try {
    for (const table of ['agent_actions', 'pending_comments', 'post_analytics', 'activity_log']) {
      await client.query('BEGIN');
      try {
        await client.query(`DROP TABLE ${table}`);
        const traced = { query: (statement, ...args) => client.query(statement, ...args).catch(error => {
          record({ table, failedStatement: statement.trim(), sqlstate: error.code, message: error.message });
          throw error;
        }) };
        await assert.rejects(ensureClientArchitecture(traced), error =>
          error.code === '42P01' && error.message.includes(`"${table}"`));
      } finally {
        await client.query('ROLLBACK');
      }
    }
  } finally {
    client.release();
  }
};
