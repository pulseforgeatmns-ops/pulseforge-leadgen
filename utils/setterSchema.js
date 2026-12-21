'use strict';

const { ensureCloserSchema } = require('./closerSchema');
const { ensureSetterVisibilitySchema } = require('./setterVisibility');
const { ensureCallDispositionSchema } = require('./callDispositions');
const { ensureLifecycleSchema } = require('./lifecycleSchema');

async function normalizeSetterRows(pool) {
  await pool.query(`
    UPDATE prospects
    SET setter_status = COALESCE(setter_status, 'new'),
        setter_updated_at = COALESCE(setter_updated_at, NOW())
    WHERE source = 'scout'
      AND (setter_status IS NULL OR setter_updated_at IS NULL)
  `);
}

async function ensureSetterSchema(pool, { ownerPreparation = false } = {}) {
  if (require('./runtimeSchema').managedSchema()) return normalizeSetterRows(pool);
  if (!ownerPreparation && pool === require('../db')) await ensureCloserSchema();
  if (!ownerPreparation && pool === require('../db')) await ensureSetterVisibilitySchema(pool);
  await ensureCallDispositionSchema(pool);
  if (!ownerPreparation && pool === require('../db')) await ensureLifecycleSchema(pool);
  if (process.env.PF_PREPARED_RUNTIME_SCHEMA === '1') {
    const { requireColumns } = require('./preparedRuntimeSchema');
    await requireColumns(pool, 'prospects', [
      'notes', 'callback_at', 'is_hot', 'enrichment_attempted',
      'assigned_setter_id', 'setter_status', 'setter_visible', 'setter_updated_at',
    ]);
    await requireColumns(pool, 'activity_log', [
      'id', 'lead_id', 'action_type', 'notes', 'setter_id', 'client_id', 'created_at',
    ]);
    return normalizeSetterRows(pool);
  }
  await pool.query(`
    ALTER TABLE prospects
    ADD COLUMN IF NOT EXISTS notes TEXT,
    ADD COLUMN IF NOT EXISTS callback_at TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS is_hot BOOLEAN DEFAULT false,
    ADD COLUMN IF NOT EXISTS enrichment_attempted BOOLEAN DEFAULT false,
    ADD COLUMN IF NOT EXISTS assigned_setter_id INTEGER REFERENCES users(id),
    ADD COLUMN IF NOT EXISTS setter_status TEXT DEFAULT 'new',
    ADD COLUMN IF NOT EXISTS setter_visible BOOLEAN DEFAULT false,
    ADD COLUMN IF NOT EXISTS setter_updated_at TIMESTAMPTZ DEFAULT NOW()
  `);
  await normalizeSetterRows(pool);
  await pool.query(`
    CREATE TABLE IF NOT EXISTS activity_log (
      id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
      lead_id UUID REFERENCES prospects(id) ON DELETE CASCADE,
      action_type TEXT NOT NULL,
      notes TEXT,
      setter_id TEXT,
      client_id INTEGER NOT NULL,
      created_at TIMESTAMPTZ DEFAULT NOW()
    )
  `);
  await pool.query(`
    ALTER TABLE activity_log
    ADD COLUMN IF NOT EXISTS client_id INTEGER
  `);
  await pool.query(`
    ALTER TABLE activity_log
    ALTER COLUMN client_id DROP DEFAULT
  `);
}

module.exports = { ensureSetterSchema };
