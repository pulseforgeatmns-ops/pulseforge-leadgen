'use strict';

const { ensureWebsiteOpportunitySchema } = require('../services/websiteOpportunityPersistence');

let schemaReady;

async function ensureStudioSubstralScoutSchema(db, { ownerPreparation = false } = {}) {
  if (require('./runtimeSchema').managedSchema()) return;
  if (!db) return;
  const action = async () => {
    await ensureWebsiteOpportunitySchema(db);
    if (process.env.PF_PREPARED_RUNTIME_SCHEMA === '1') {
      const ready = require('./preparedRuntimeSchema');
      await ready.requireColumns(db, 'prospects', [
        'studio_fit_score', 'studio_category', 'website_pain_summary',
        'business_strength_signals', 'proof_gap_summary',
        'recommended_outreach_angle', 'studio_outreach_status',
        'studio_reject_reason', 'studio_confidence', 'studio_scout_intelligence',
      ]);
      await ready.requireIndex(db, 'prospects', 'prospects_studio_substral_fit_idx');
      return;
    }
    await db.query(`
      ALTER TABLE prospects
        ADD COLUMN IF NOT EXISTS studio_fit_score INTEGER,
        ADD COLUMN IF NOT EXISTS studio_category TEXT,
        ADD COLUMN IF NOT EXISTS website_pain_summary TEXT,
        ADD COLUMN IF NOT EXISTS business_strength_signals JSONB DEFAULT '[]'::jsonb,
        ADD COLUMN IF NOT EXISTS proof_gap_summary TEXT,
        ADD COLUMN IF NOT EXISTS recommended_outreach_angle TEXT,
        ADD COLUMN IF NOT EXISTS studio_outreach_status TEXT,
        ADD COLUMN IF NOT EXISTS studio_reject_reason TEXT,
        ADD COLUMN IF NOT EXISTS studio_confidence TEXT,
        ADD COLUMN IF NOT EXISTS studio_scout_intelligence JSONB
    `);
    await db.query(`
      CREATE INDEX IF NOT EXISTS prospects_studio_substral_fit_idx
        ON prospects (client_id, studio_fit_score DESC NULLS LAST)
        WHERE studio_fit_score IS NOT NULL
    `);
  };
  if (ownerPreparation) return action();
  if (!schemaReady) {
    schemaReady = action().catch((err) => {
      schemaReady = null;
      throw err;
    });
  }
  return schemaReady;
}

module.exports = {
  ensureStudioSubstralScoutSchema,
};
