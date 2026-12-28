const pool = require('../db');

async function ensureLinkedInScoutSchema(db = pool) {
  if (require('./runtimeSchema').managedSchema()) return;
  if (process.env.PF_PREPARED_RUNTIME_SCHEMA === '1') {
    const ready = require('./preparedRuntimeSchema');
    await ready.requireColumns(db, 'prospects', ['linkedin_headline',
      'linkedin_location', 'linkedin_source_query', 'linkedin_url']);
    await ready.requireIndex(db, 'prospects', 'prospects_linkedin_url_client_uniq');
    return;
  }
  await db.query(`
    ALTER TABLE prospects
      ADD COLUMN IF NOT EXISTS linkedin_headline TEXT,
      ADD COLUMN IF NOT EXISTS linkedin_location TEXT,
      ADD COLUMN IF NOT EXISTS linkedin_source_query JSONB;

    CREATE UNIQUE INDEX IF NOT EXISTS prospects_linkedin_url_client_uniq
      ON prospects (client_id, linkedin_url)
      WHERE linkedin_url IS NOT NULL;
  `);
}

module.exports = { ensureLinkedInScoutSchema };
