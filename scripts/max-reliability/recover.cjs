#!/usr/bin/env node
'use strict';

/**
 * MAX-P0-003 — operator-run interrupted-execution recovery for ONE tenant.
 *
 *   node scripts/max-reliability/recover.cjs --tenant 10                 # plan (read-only)
 *   node scripts/max-reliability/recover.cjs --tenant 10 --apply --confirm-tenant 10 --operator <your-id>
 *   node scripts/max-reliability/recover.cjs --tenant 10 --unresolved    # list unknown outcomes
 *   [--stale-minutes 15]
 *
 * MAX-P0-004 durable tasks (same command, same safeguards):
 *   node scripts/max-reliability/recover.cjs --tenant 10 --tasks                       # plan (read-only)
 *   node scripts/max-reliability/recover.cjs --tenant 10 --tasks --apply --confirm-tenant 10 --operator <id>
 *   node scripts/max-reliability/recover.cjs --tenant 10 --objective <rootId>                         # objective status + plan (read-only; exit 3 = operator needed)
 *   node scripts/max-reliability/recover.cjs --tenant 10 --objective <rootId> --apply|--reverify <taskId> [--key <stable-key>]|--resolve-intervention <halt|resume|escalate> --control-key <k> --confirm-tenant 10 --operator <id>
 *   node scripts/max-reliability/recover.cjs --tenant 10 --revalidate-task <taskId> --dependency-refs '<json array>' --confirm-tenant 10 --operator <id>
 *   node scripts/max-reliability/recover.cjs --tenant 10 --cancel-task <taskId> [--reason <text>] --confirm-tenant 10 --operator <id>
 *
 * Never scheduled. Never dispatches, retries or reconciles anything: it only
 * moves stale claims to abandoned_not_dispatched, stale dispatches to
 * outcome_unknown (escalation), and stale request receipts to interrupted.
 * Output is redacted (no recipients, keys are hashed).
 */

const { recoverInterruptedExecution } = require('../../services/maxReliability/executionRecovery');
const { createExternalActionLedger } = require('../../services/maxReliability/externalActionLedger');
const { shortHash } = require('../../services/maxReliability/redaction');

function arg(name) {
  const i = process.argv.indexOf(name);
  return i === -1 ? null : (process.argv[i + 1] || null);
}

async function main() {
  const tenantId = arg('--tenant');
  if (!tenantId) {
    console.error('usage: recover.cjs --tenant <id> [--unresolved] [--stale-minutes N] [--apply --confirm-tenant <id> --operator <id>]');
    process.exit(2);
  }
  const pool = require('../../db');
  try {
    const objectiveRoot = arg('--objective');
    if (objectiveRoot) {
      // MAX-P0-005 Package G: plan by default; --apply / --reverify <taskId> / --resolve-intervention <halt|resume|escalate> mutate and need --confirm-tenant + --operator.
      const { runObjectiveRecovery } = require('../../services/maxReliability/objectiveRecovery');
      const reverify = arg('--reverify'); const resolve = arg('--resolve-intervention');
      const mode = reverify ? 'reverify' : resolve ? 'resolve' : (process.argv.includes('--apply') ? 'apply' : 'plan');
      const result = await runObjectiveRecovery(pool, {
        tenantId, rootTaskId: objectiveRoot, mode, confirmTenant: arg('--confirm-tenant'), operator: arg('--operator'),
        taskId: reverify, action: resolve, controlKey: arg('--control-key'), reason: arg('--reason'), key: arg('--key'),
      });
      console.log(JSON.stringify(result, null, 2));
      if (result.interventionRequired) process.exitCode = 3;
      return;
    }
    const revalidateTask = arg('--revalidate-task');
    const cancelTask = arg('--cancel-task');
    if (process.argv.includes('--tasks') || revalidateTask || cancelTask) {
      const { runTaskRecovery } = require('../../services/maxReliability/taskRecovery');
      let dependencyRefs;
      if (revalidateTask) {
        try { dependencyRefs = JSON.parse(arg('--dependency-refs') || 'null'); } catch (_) { dependencyRefs = null; }
      }
      const mode = revalidateTask ? 'revalidate' : cancelTask ? 'cancel' : (process.argv.includes('--apply') ? 'apply' : 'plan');
      const result = await runTaskRecovery(pool, {
        tenantId, mode, confirmTenant: arg('--confirm-tenant'), operator: arg('--operator'),
        taskId: revalidateTask || cancelTask, dependencyRefs, reason: arg('--reason'),
      });
      console.log(JSON.stringify(result, null, 2));
      if (result.escalationRequired) process.exitCode = 3;
      return;
    }
    if (process.argv.includes('--unresolved')) {
      const rows = await createExternalActionLedger(pool).listUnresolved(tenantId);
      console.log(JSON.stringify(rows.map((r) => ({ ...r, idempotencyKey: shortHash(r.idempotencyKey) })), null, 2));
      return;
    }
    const staleMinutes = Number(arg('--stale-minutes')) || 15;
    const apply = process.argv.includes('--apply');
    if (apply && arg('--confirm-tenant') !== tenantId) {
      console.error('--apply requires --confirm-tenant <id> equal to --tenant (guards against applying to the wrong tenant).');
      process.exit(2);
    }
    const result = await recoverInterruptedExecution(pool, {
      tenantId, staleAfterMs: staleMinutes * 60 * 1000, apply, actor: arg('--operator'),
    });
    const { plan, ...summary } = result;
    console.log(JSON.stringify(summary, (k, v) => (k === 'unknown' || k === 'abandoned' ? (v || []).map(shortHash) : v), 2));
    if (result.escalationRequired) process.exitCode = 3;
  } finally {
    await pool.end();
  }
}

main().catch((err) => {
  console.error(`[max-reliability] ${err.code || 'error'}: ${err.message}`);
  process.exit(1);
});
