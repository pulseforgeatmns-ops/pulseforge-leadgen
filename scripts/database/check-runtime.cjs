'use strict';

// Standalone operator preflight. Does not load server.js or any scheduler.
const { verifyRuntime } = require('./runtime-policy.cjs');
async function check() {
  const [database, release, ...rest] = process.argv.slice(2);
  if (!database || rest.length || (release && (!/^[0-9a-f]{40}$/.test(release)
      || process.env.RENDER_GIT_COMMIT !== release))) throw Error('Unexpected target');
  const pool = require('../../db');
  try {
    const result = await verifyRuntime(pool);
    if (result.database !== database) throw Error('Unexpected database');
    if (release) {
      const expected = {
        PF_DISABLE_BACKGROUND_WORKERS: '1', MAX_DURABLE_TASKS: 'true',
        MAX_AUTONOMOUS_OBJECTIVES: 'true', MAX_OBJECTIVE_DRIVER: 'true',
        MAX_OBJECTIVE_VERIFIERS: 'true', MAX_RESEARCH_OBJECTIVE_WORKER_ENABLED: 'true',
        ANCHOR_EMAIL_RECOVERY_MAINTENANCE: 'false', ANCHOR_GOVERNED_PREPARATION_ENABLED: 'false',
        SCOUT_ANCHOR_DISCOVERY_MEMORY_ENABLED: 'true', ANCHOR_MAX_OUTBOUND_CONTROL_ENABLED: 'false',
        ANCHOR_RESEARCH_PROVIDERS_PAUSED: 'true', SCOUT_RESEARCH_ONLY_GRANTS_ENABLED: 'true',
        ANCHOR_GOVERNED_OUTBOUND_ENABLED: 'false', ANCHOR_GOVERNED_OUTBOUND_SCHEDULER_ENABLED: 'false',
        GOVERNED_OUTBOUND_EXECUTION_CLOCK_ENABLED: 'false', SCOUT_LEVI_RESEARCH_ONLY_ENABLED: 'true',
      };
      result.release = release;
      result.drift = Object.keys(expected).filter(k => process.env[k] !== expected[k]);
      const admission = require('../../services/maxReliability/objectiveAdmissionAuthorization');
      if (!admission.operatorAllowlist()) result.drift.push(admission.ALLOWLIST_ENV);
      const db = await pool.connect();
      try {
        await db.query('BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY');
        const state = await require('../../services/anchorEmailRecovery').loadRecoveryState(db);
        result.retirementVerified = state.mode === 'legacy' && state.retired === true && Boolean(state.retirement?.approvalRef);
      } finally {
        try { await db.query('ROLLBACK'); } finally { db.release(); }
      }
      if (result.drift.length || !result.retirementVerified) process.exitCode = 1;
    }
    console.log(JSON.stringify(result));
  } finally { await pool.end(); }
}
check().catch(() => {
  console.error('Runtime preflight failed. Stop the transition.');
  process.exitCode = 1;
});
