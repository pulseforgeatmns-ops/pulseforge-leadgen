const pool = require('../db');
const { ensureClientArchitecture } = require('./clientContext');
const { refreshUsersRoleConstraint, refreshUsersRoleConstraintOnClient } = require('./usersRoleConstraint');

async function ensureCloserSchema(db = pool, { ownerPreparation = false } = {}) {
  if (require('./runtimeSchema').managedSchema()) return;
  if (process.env.PF_PREPARED_RUNTIME_SCHEMA === '1') {
    const ready = require('./preparedRuntimeSchema');
    if (db === pool && !ownerPreparation) await ensureClientArchitecture();
    await ready.requireColumns(db, 'prospects', [
      'closer_id', 'booked_at', 'closed_at', 'mrr_value', 'close_notes', 'closer_status',
    ]);
    await ready.requireColumns(db, 'commissions', [
      'id', 'closer_id', 'prospect_id', 'client_id', 'mrr_amount',
      'commission_rate', 'commission_amt', 'status', 'closed_at',
      'paid_at', 'notes', 'created_at',
    ]);
    return;
  }
  if (db === pool && !ownerPreparation) await ensureClientArchitecture();
  if (ownerPreparation) await refreshUsersRoleConstraintOnClient(db);
  else await refreshUsersRoleConstraint(db);
  await db.query(`
    ALTER TABLE prospects
    ADD COLUMN IF NOT EXISTS closer_id INTEGER REFERENCES users(id),
    ADD COLUMN IF NOT EXISTS booked_at TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS closed_at TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS mrr_value NUMERIC(10,2),
    ADD COLUMN IF NOT EXISTS close_notes TEXT,
    ADD COLUMN IF NOT EXISTS closer_status TEXT
  `);
  await db.query(`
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
