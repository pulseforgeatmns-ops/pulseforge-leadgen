#!/usr/bin/env node
'use strict';

/**
 * MAX-P0-006 -- operator-run Anchor Cleaning (Tenant 10) research objective. Never scheduled, never started by server.js.
 *
 *   node scripts/max-reliability/researchObjective.cjs --plan                                   # read-only preflight (default)
 *   node scripts/max-reliability/researchObjective.cjs --create --confirm-tenant 10 --operator <user-id>
 *   node scripts/max-reliability/researchObjective.cjs --drive --objective <rootId> --confirm-tenant 10   # long-lived loop; sleeps to the persisted next wake
 *   node scripts/max-reliability/researchObjective.cjs --tick  --objective <rootId> --confirm-tenant 10   # ONE bounded tick, then exit (restart-safe; cron-friendly)
 *
 * Halt/resume/escalate stay in recover.cjs (--objective <root> --resolve-intervention halt|resume|escalate).
 * Research only: no enrichment, no verification provider, no outbound. Cycle releases remain the operator's separate approval.
 */
const arg = (n) => { const i = process.argv.indexOf(n); return i === -1 ? null : (process.argv[i + 1] || null); };
const has = (n) => process.argv.includes(n);

async function preflight(pool, env, operatorId) {
  const { resolveDeployedRevision } = require('../../services/maxReliability/platformRevision');
  const authz = require('../../services/maxReliability/objectiveAdmissionAuthorization');
  const checks = [];
  const add = (name, ok, detail) => checks.push({ name, ok: Boolean(ok), ...(detail ? { detail } : {}) });
  const rev = resolveDeployedRevision(env); add('deployed_revision', rev.ok, rev.ok ? rev.sources : rev.reason);
  for (const f of ['MAX_AUTONOMOUS_OBJECTIVES', 'MAX_DURABLE_TASKS', 'MAX_OBJECTIVE_VERIFIERS', 'MAX_OBJECTIVE_DRIVER', 'SCOUT_RESEARCH_ONLY_GRANTS_ENABLED']) add(`flag:${f}`, env[f] === 'true');
  add('governed_outbound_disabled', env.ANCHOR_GOVERNED_OUTBOUND_ENABLED === 'false');
  add('providers_pin_present', env.ANCHOR_RESEARCH_PROVIDERS_PAUSED !== undefined);
  add('allowlist_valid', authz.operatorAllowlist(env) !== null);
  if (operatorId) add('operator_authorized', (await authz.authorizeObjectiveAdmission(pool, { id: operatorId }, '10')).authorized === true);
  const bindings = await require('../../services/scoutResearchOnlyGrant').validateOpenGrantBindings(pool, { env });
  add('grant_and_research_mission_bindings_current', bindings.ok, bindings.ok ? undefined : bindings.reason);
  return { ok: checks.every((c) => c.ok), checks };
}

async function main() {
  if (arg('--confirm-tenant') !== null && arg('--confirm-tenant') !== '10') { console.error('only Tenant 10'); process.exit(2); }
  const pool = require('../../db');
  try {
    const report = await preflight(pool, process.env, arg('--operator'));
    if (has('--create')) {
      if (arg('--confirm-tenant') !== '10' || !arg('--operator')) { console.error('--create needs --confirm-tenant 10 and --operator <id>'); process.exit(2); }
      if (!report.ok) { console.log(JSON.stringify({ created: false, ...report }, null, 2)); process.exitCode = 3; return; }
      const objectives = require('../../services/operatorObjectives');
      const { createDurableExecutionOwnership } = require('../../services/maxReliability/durableExecutionOwnership');
      const C = require('../../packages/max/objectiveOrchestration/ObjectiveContract');
      const A = require('../../packages/max/objectiveOrchestration/ObjectiveTaskAdmission');
      const { buildResearchObjectiveContract } = require('../../services/maxReliability/researchObjectiveContract');
      const readerPool = new (require('pg').Pool)({ connectionString: process.env.DATABASE_URL, max: 2 });
      try {
        const tasks = createDurableExecutionOwnership(pool, { verificationReaderPool: readerPool });
        const contract = buildResearchObjectiveContract();
        const objective = await objectives.createOperatorObjective({ tenantId: '10', scope: 'operator', title: 'Anchor research: 10 net-new qualified facility prospects',
          objectiveText: 'Discover and independently verify 10 net-new, unique, in-area research-qualified prospects. Research only; no outreach.', context: {} }, { pool });
        const root = (await tasks.accept(C.rootTaskInput({ tenantId: '10', objective, contract }))).task;
        const admitted = await A.admitObjectiveTasks({ tenantId: '10', rootTaskId: root.id, actor: { id: arg('--operator'), authorizedTenantId: '10' } }, { env: process.env, pool });
        console.log(JSON.stringify({ created: true, rootTaskId: root.id, admitted: admitted.admitted === true, deadlineAt: contract.deadlineAt }, null, 2));
      } finally { await readerPool.end(); }
      return;
    }
    if (has('--drive') || has('--tick')) {
      const root = arg('--objective');
      if (!root || arg('--confirm-tenant') !== '10') { console.error('--drive/--tick needs --objective <rootId> and --confirm-tenant 10'); process.exit(2); }
      if (!report.ok) { console.log(JSON.stringify({ driving: false, ...report }, null, 2)); process.exitCode = 3; return; }
      const { createMaxObjectiveDriver } = require('../../services/maxReliability/maxObjectiveDriver');
      const { researchExecutors } = require('../../services/maxReliability/researchObjectiveExecutors');
      const { createResearchObjectiveRunner } = require('../../services/maxReliability/researchObjectiveRunner');
      const { createAlertSink } = require('../../services/maxReliability/researchObjectiveAlerts');
      const alert = createAlertSink();
      const readerPool = new (require('pg').Pool)({ connectionString: process.env.DATABASE_URL, max: 2 });
      const runner = createResearchObjectiveRunner({ pool, alert });
      const driver = createMaxObjectiveDriver({ pool, verificationReaderPool: readerPool, executors: researchExecutors(), onAlert: alert,
        advance: { run: runner.advance, nextAt: runner.nextAt }, options: { tenantIds: ['10'], concurrency: 1, perTenantMax: 1, maxTasksPerTick: 2 } });
      process.on('SIGINT', () => driver.stop()); process.on('SIGTERM', () => driver.stop());
      const out = has('--tick') ? await driver.tick() : await driver.start();
      console.log(JSON.stringify(out)); await readerPool.end(); return;
    }
    console.log(JSON.stringify(report, null, 2)); if (!report.ok) process.exitCode = 3;
  } finally { if (pool.end && process.env.PF_CLI_OWN_POOL) await pool.end(); }
}
main().catch((e) => { console.error(e && e.code || 'error', String(e && e.message || e).slice(0, 200)); process.exit(1); });
