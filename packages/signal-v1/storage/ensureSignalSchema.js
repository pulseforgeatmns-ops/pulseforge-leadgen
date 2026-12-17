'use strict';

const fs = require('fs');
const path = require('path');

/**
 * Apply Signal V1 PostgreSQL schema (idempotent).
 *
 * @param {{ query: Function }} pool
 */
async function ensureSignalSchema(pool) {
  if (require('../../../utils/runtimeSchema').managedSchema() && pool === require('../../../db')) return;
  if (!pool || typeof pool.query !== 'function') {
    throw new Error('ensureSignalSchema requires a pg pool');
  }
  if (process.env.PF_PREPARED_RUNTIME_SCHEMA === '1') {
    const ready = require('../../../utils/preparedRuntimeSchema');
    for (const table of [
      'signal_tokens', 'signal_source_clusters', 'signal_sources',
      'signal_source_cluster_members', 'signal_events',
      'signal_feature_snapshots', 'signal_source_performance',
      'signal_decisions', 'signal_market_outcomes', 'signal_paper_positions',
      'signal_paper_transactions', 'signal_replay_runs', 'signal_alerts',
      'signal_market_observations', 'signal_market_ingestion_stats',
      'signal_research_observations', 'signal_research_cohorts',
      'signal_research_cohort_members', 'signal_research_observation_outcomes',
      'signal_wallet_performance', 'signal_research_candidates',
      'signal_source_registry', 'signal_raw_caller_evidence',
      'signal_prospective_research_jobs', 'signal_collector_cursors',
      'signal_token_research_episodes', 'signal_prospective_internal_alerts',
    ]) await ready.requireTable(pool, table);
    for (const index of [
      'idx_signal_events_token_occurred', 'idx_signal_events_source_occurred',
      'idx_signal_events_type_occurred', 'idx_signal_feature_snapshots_evaluated',
      'idx_signal_feature_snapshots_token_evaluated',
      'idx_signal_decisions_token_decided',
      'idx_signal_market_observations_token_occurred',
      'idx_signal_market_outcomes_delay', 'idx_signal_research_obs_token_type',
      'idx_signal_research_obs_occurred',
      'idx_signal_research_cohort_members_cohort',
      'idx_signal_research_outcomes_observation',
      'idx_signal_wallet_performance_wallet',
      'idx_signal_research_candidates_status',
      'idx_signal_research_candidates_token',
      'idx_signal_source_registry_active',
      'idx_signal_raw_caller_evidence_ingested',
      'idx_signal_prospective_jobs_status_run',
      'idx_signal_token_episodes_token',
    ]) await ready.requireNamedIndex(pool, index);
    await ready.requireColumns(pool, 'signal_research_cohorts',
      ['frozen_at', 'selection_version']);
    await ready.requireColumns(pool, 'signal_market_outcomes', [
      'decision_at', 'execution_delay_seconds', 'effective_execution_at',
      'effective_price', 'data_resolution_seconds', 'highest_price',
      'lowest_price', 'outcome_timestamp',
    ]);
    return;
  }
  const baseDir = path.join(__dirname, '../../../migrations');
  for (const file of [
    '2026-10-04-signal-v1.sql',
    '2026-10-04-signal-v1-market-observations.sql',
    '2026-10-04-signal-v1-research.sql',
    '2026-10-04-signal-v1-research-candidates.sql',
    '2026-10-05-signal-v1-prospective-shadow.sql',
    '2026-10-07-signal-v1-prospective-persistence.sql',
  ]) {
    const sql = fs.readFileSync(path.join(baseDir, file), 'utf8');
    await pool.query(sql);
  }
}

module.exports = {
  ensureSignalSchema,
};
