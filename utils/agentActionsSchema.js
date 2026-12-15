'use strict';

async function ensureAgentActionsTable(pool) {
  if (require('./runtimeSchema').managedSchema()) return;
  await pool.query(`
    CREATE TABLE IF NOT EXISTS agent_actions (
      id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
      created_by TEXT DEFAULT 'max',
      action_type TEXT NOT NULL,
      title TEXT NOT NULL,
      description TEXT NOT NULL,
      payload JSONB,
      status TEXT DEFAULT 'pending',
      executed_at TIMESTAMPTZ,
      result TEXT,
      created_at TIMESTAMPTZ DEFAULT NOW()
    )
  `);
}

module.exports = { ensureAgentActionsTable };
