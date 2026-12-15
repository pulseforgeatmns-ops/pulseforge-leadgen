const pool = require('../db');

async function ensureLinkedInScoutSchema() {
  if (process.env.PF_PREPARED_RUNTIME_SCHEMA === '1') {
    const ready = require('./preparedRuntimeSchema');
    await ready.requireColumns(pool, 'prospects', ['linkedin_headline',
      'linkedin_location', 'linkedin_source_query', 'linkedin_url']);
    await ready.requireIndex(pool, 'prospects', 'prospects_linkedin_url_client_uniq');
    return;
  }
  await pool.query(`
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
