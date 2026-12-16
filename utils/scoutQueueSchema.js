'use strict';

// The queue is normalized at each existing queue refresh. Only the owner
// installs tables and indexes. Duplicate removal is restricted to this fixed
// ranking query, shared with the legacy path.
const deduplicate = `
    WITH normalized AS (
      SELECT id,
             client_id,
             LOWER(REGEXP_REPLACE(REGEXP_REPLACE(TRIM(vertical), '[[:space:].-]+', '_', 'g'), '[^a-zA-Z0-9_]', '', 'g')) AS clean_vertical,
             TRIM(REGEXP_REPLACE(REGEXP_REPLACE(REGEXP_REPLACE(location, 'https?://\\S*', '', 'gi'), '\\mwww\\.\\S*', '', 'gi'), '[^[:alnum:] ]+', ' ', 'g')) AS clean_location
      FROM public.scout_queue
    ),
    ranked AS (
      SELECT id,
             clean_location,
             ROW_NUMBER() OVER (PARTITION BY client_id, clean_vertical, clean_location ORDER BY id) AS rn
      FROM normalized
      WHERE clean_vertical <> ''
        AND clean_location <> ''
    )
    DELETE FROM public.scout_queue sq
    USING ranked r
    WHERE sq.id = r.id
      AND r.rn > 1
  `;

async function initializeScoutQueue(pool, defaultThreshold = 40) {
  await pool.query(`
    CREATE TABLE IF NOT EXISTS scout_queue (
      id             SERIAL PRIMARY KEY,
      client_id      INTEGER NOT NULL DEFAULT 1 REFERENCES clients(id),
      industry       TEXT NOT NULL DEFAULT '',
      vertical       TEXT NOT NULL,
      location       TEXT NOT NULL DEFAULT '',
      prospect_count INTEGER NOT NULL DEFAULT 0,
      threshold      INTEGER NOT NULL DEFAULT ${defaultThreshold},
      saturated      BOOLEAN NOT NULL DEFAULT false,
      status         TEXT NOT NULL DEFAULT 'queued',
      last_run_at    TIMESTAMPTZ,
      created_at     TIMESTAMPTZ NOT NULL DEFAULT NOW(),
      updated_at     TIMESTAMPTZ NOT NULL DEFAULT NOW()
    )
  `);
  await pool.query(`
    ALTER TABLE scout_queue
    ADD COLUMN IF NOT EXISTS parked_at TIMESTAMPTZ
  `);
  await pool.query(`
    CREATE UNIQUE INDEX IF NOT EXISTS scout_queue_client_vertical_location_idx
    ON scout_queue (client_id, vertical, location)
  `);
}

async function ensureScoutQueue(pool, defaultThreshold) {
  if (require('./runtimeSchema').managedSchema()) {
    await pool.query('SELECT public.pf_runtime_deduplicate_scout()');
  } else {
    await initializeScoutQueue(pool, defaultThreshold);
    await pool.query(deduplicate);
  }
  await pool.query(`
    UPDATE scout_queue
    SET vertical = LOWER(REGEXP_REPLACE(REGEXP_REPLACE(TRIM(vertical), '[[:space:].-]+', '_', 'g'), '[^a-zA-Z0-9_]', '', 'g')),
        location = TRIM(REGEXP_REPLACE(REGEXP_REPLACE(REGEXP_REPLACE(location, 'https?://\\S*', '', 'gi'), '\\mwww\\.\\S*', '', 'gi'), '[^[:alnum:] ]+', ' ', 'g')),
        updated_at = NOW()
    WHERE location ~* 'https?://|www\\.|[^[:alnum:] ]'
       OR location <> TRIM(location)
       OR vertical <> LOWER(REGEXP_REPLACE(REGEXP_REPLACE(TRIM(vertical), '[[:space:].-]+', '_', 'g'), '[^a-zA-Z0-9_]', '', 'g'))
  `);
  await pool.query(`
    UPDATE scout_queue
    SET threshold = CASE
          WHEN vertical = 'auto' THEN 50
          WHEN vertical = 'cleaning' THEN 50
          WHEN vertical = 'restaurant' THEN 60
          WHEN vertical = 'fitness' THEN 40
          WHEN vertical = 'salon' THEN 40
          WHEN vertical = 'med_spa' THEN 30
          WHEN vertical = 'landscaping' THEN 30
          WHEN vertical = 'property_management' THEN 40
          WHEN vertical = 'probate_attorney' THEN 40
          WHEN vertical = 'home_services' THEN 30
          ELSE 40
        END,
        updated_at = NOW()
    WHERE threshold <> CASE
          WHEN vertical = 'auto' THEN 50
          WHEN vertical = 'cleaning' THEN 50
          WHEN vertical = 'restaurant' THEN 60
          WHEN vertical = 'fitness' THEN 40
          WHEN vertical = 'salon' THEN 40
          WHEN vertical = 'med_spa' THEN 30
          WHEN vertical = 'landscaping' THEN 30
          WHEN vertical = 'property_management' THEN 40
          WHEN vertical = 'probate_attorney' THEN 40
          WHEN vertical = 'home_services' THEN 30
          ELSE 40
        END
  `);
}

module.exports = { deduplicate, initializeScoutQueue, ensureScoutQueue };
