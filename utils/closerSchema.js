const pool = require('../db');
const { ensureClientArchitecture } = require('./clientContext');
const { refreshUsersRoleConstraint } = require('./usersRoleConstraint');

async function ensureCloserSchema() {
  if (process.env.PF_PREPARED_RUNTIME_SCHEMA === '1') {
    const ready = require('./preparedRuntimeSchema');
    await ensureClientArchitecture();
    await ready.requireColumns(pool, 'prospects', [
      'closer_id', 'booked_at', 'closed_at', 'mrr_value', 'close_notes', 'closer_status',
    ]);
    await ready.requireColumns(pool, 'commissions', [
      'id', 'closer_id', 'prospect_id', 'client_id', 'mrr_amount',
      'commission_rate', 'commission_amt', 'status', 'closed_at',
      'paid_at', 'notes', 'created_at',
    ]);
    return;
  }
  await ensureClientArchitecture();
  await refreshUsersRoleConstraint(pool);
  await pool.query(`
    ALTER TABLE prospects
    ADD COLUMN IF NOT EXISTS closer_id INTEGER REFERENCES users(id),
    ADD COLUMN IF NOT EXISTS booked_at TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS closed_at TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS mrr_value NUMERIC(10,2),
    ADD COLUMN IF NOT EXISTS close_notes TEXT,
    ADD COLUMN IF NOT EXISTS closer_status TEXT
  `);
  await pool.query(`
    CREATE TABLE IF NOT EXISTS commissions (
      id SERIAL PRIMARY KEY,
      closer_id INTEGER REFERENCES users(id),
      prospect_id UUID REFERENCES prospects(id),
      client_id INTEGER REFERENCES clients(id),
      mrr_amount NUMERIC(10,2),
      commission_rate NUMERIC(5,4) DEFAULT 0.15,
      commission_amt NUMERIC(10,2) GENERATED ALWAYS AS (mrr_amount * commission_rate) STORED,
      status TEXT DEFAULT 'pending' CHECK (status IN ('pending','paid','void')),
      closed_at TIMESTAMPTZ,
      paid_at TIMESTAMPTZ,
      notes TEXT,
      created_at TIMESTAMPTZ DEFAULT NOW()
    )
  `);
}

module.exports = { ensureCloserSchema };
