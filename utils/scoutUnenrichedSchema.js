const pool = require('../db');

async function ensureScoutUnenrichedTable(db = pool) {
  if (require('./runtimeSchema').managedSchema()) return;
  if (process.env.PF_PREPARED_RUNTIME_SCHEMA === '1') {
    const ready = require('./preparedRuntimeSchema');
    await ready.requireColumns(db, 'scout_unenriched', [
      'id', 'client_id', 'company', 'website_url', 'domain', 'vertical',
      'location', 'source', 'enrichment_attempts', 'last_attempt_at', 'notes',
    ]);
    await ready.requireIndex(db, 'scout_unenriched', 'idx_scout_unenriched_client');
    await ready.requireIndex(db, 'scout_unenriched', 'idx_scout_unenriched_domain');
    return;
  }
  await db.query(`
    CREATE TABLE IF NOT EXISTS scout_unenriched (
      id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
      client_id INTEGER NOT NULL,
      company TEXT,
      website_url TEXT,
      domain TEXT,
      vertical TEXT,
      location TEXT,
      source TEXT,
      enrichment_attempts INTEGER DEFAULT 1,
      last_attempt_at TIMESTAMPTZ DEFAULT NOW(),
      notes TEXT
    )
  `);
  await db.query(`
    CREATE INDEX IF NOT EXISTS idx_scout_unenriched_client ON scout_unenriched(client_id)
  `);
  await db.query(`
    CREATE INDEX IF NOT EXISTS idx_scout_unenriched_domain ON scout_unenriched(domain)
  `);
}

module.exports = { ensureScoutUnenrichedTable };
