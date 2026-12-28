const pool = require('../db');

let schemaPromise;

function ensureTieredEnrichmentSchema(db = pool, { ownerPreparation = false } = {}) {
  if (require('./runtimeSchema').managedSchema()) return Promise.resolve();
  const action = async () => {
      if (process.env.PF_PREPARED_RUNTIME_SCHEMA === '1') {
        const { requireColumns, requireConstraint, requireIndex } = require('./preparedRuntimeSchema');
        await requireColumns(db, 'prospects', ['practice_area', 'firm_size',
          'enrichment_status', 'enrichment_resolved_tier', 'enrichment_provenance',
          'enrichment_checked_at']);
        await requireColumns(db, 'companies', ['practice_area', 'firm_size', 'enrichment_provenance']);
        await requireColumns(db, 'enrichment_manual_queue', [
          'id', 'client_id', 'prospect_id', 'company_name', 'website',
          'missing_fields', 'candidate_names', 'candidate_emails', 'partial_data',
          'status', 'last_attempted_at', 'resolved_at', 'created_at', 'updated_at',
        ]);
        await requireConstraint(db, 'enrichment_manual_queue',
          'enrichment_manual_queue_client_id_prospect_id_key');
        await requireIndex(db, 'enrichment_manual_queue',
          'enrichment_manual_queue_client_status_idx');
        return;
      }
      await db.query(`
        ALTER TABLE prospects
          ADD COLUMN IF NOT EXISTS practice_area TEXT,
          ADD COLUMN IF NOT EXISTS firm_size TEXT,
          ADD COLUMN IF NOT EXISTS enrichment_status TEXT,
          ADD COLUMN IF NOT EXISTS enrichment_resolved_tier INTEGER,
          ADD COLUMN IF NOT EXISTS enrichment_provenance JSONB DEFAULT '{}'::jsonb,
          ADD COLUMN IF NOT EXISTS enrichment_checked_at TIMESTAMPTZ;

        ALTER TABLE companies
          ADD COLUMN IF NOT EXISTS practice_area TEXT,
          ADD COLUMN IF NOT EXISTS firm_size TEXT,
          ADD COLUMN IF NOT EXISTS enrichment_provenance JSONB DEFAULT '{}'::jsonb;

        CREATE TABLE IF NOT EXISTS enrichment_manual_queue (
          id BIGSERIAL PRIMARY KEY,
          client_id INTEGER NOT NULL,
          prospect_id UUID NOT NULL,
          company_name TEXT,
          website TEXT,
          missing_fields TEXT[] NOT NULL DEFAULT ARRAY[]::TEXT[],
          candidate_names JSONB NOT NULL DEFAULT '[]'::jsonb,
          candidate_emails JSONB NOT NULL DEFAULT '[]'::jsonb,
          partial_data JSONB NOT NULL DEFAULT '{}'::jsonb,
          status TEXT NOT NULL DEFAULT 'open',
          last_attempted_at TIMESTAMPTZ,
          resolved_at TIMESTAMPTZ,
          created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
          updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
          UNIQUE (client_id, prospect_id)
        );

        ALTER TABLE enrichment_manual_queue
          ADD COLUMN IF NOT EXISTS company_name TEXT,
          ADD COLUMN IF NOT EXISTS website TEXT,
          ADD COLUMN IF NOT EXISTS missing_fields TEXT[] NOT NULL DEFAULT ARRAY[]::TEXT[],
          ADD COLUMN IF NOT EXISTS candidate_names JSONB NOT NULL DEFAULT '[]'::jsonb,
          ADD COLUMN IF NOT EXISTS candidate_emails JSONB NOT NULL DEFAULT '[]'::jsonb,
          ADD COLUMN IF NOT EXISTS partial_data JSONB NOT NULL DEFAULT '{}'::jsonb,
          ADD COLUMN IF NOT EXISTS status TEXT NOT NULL DEFAULT 'open',
          ADD COLUMN IF NOT EXISTS last_attempted_at TIMESTAMPTZ,
          ADD COLUMN IF NOT EXISTS resolved_at TIMESTAMPTZ,
          ADD COLUMN IF NOT EXISTS created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
          ADD COLUMN IF NOT EXISTS updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW();

        CREATE INDEX IF NOT EXISTS enrichment_manual_queue_client_status_idx
          ON enrichment_manual_queue (client_id, status);
      `);
  };
  if (ownerPreparation) return action();
  if (!schemaPromise) {
    schemaPromise = action().catch(err => {
      schemaPromise = null;
      throw err;
    });
  }
  return schemaPromise;
}

module.exports = { ensureTieredEnrichmentSchema };
