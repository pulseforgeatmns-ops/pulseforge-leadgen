'use strict';

/**
 * MAX-P0-005 Package G -- operator-run objective operations for ONE tenant and ONE objective root (spec 3.8).
 * Same rules as the P0-003/P0-004 recovery CLI: never scheduled, plan by default (reads only), every mutation needs the tenant confirmed
 * twice and a named operator. No operation here dispatches a specialist, sends, spends or lifts a flag: each one calls an existing, already
 * fenced store operation, so the default-off flags, the trusted-authorizer default-deny and the verdict registry stay authoritative. When one
 * of them refuses (flags off, no trusted authorizer, no registered verdict source), the refusal code is reported, never worked around.
 *
 *   plan                 status + what progression would do now (no writes)
 *   apply                one progression pass over this objective (progressObjective)
 *   reverify <taskId>    re-report a stale verifier step (refreshVerifierReport); verdicts remain the driver's, never the CLI's
 *   resolve <action>     halt | resume | escalate this objective (controlObjective, trusted-authorizer gated)
 */
const { createDurableExecutionOwnership } = require('./durableExecutionOwnership');
const { readObjectiveStatus } = require('./objectiveStatusReader');

const OPERATOR_PATTERN = /^[A-Za-z0-9][A-Za-z0-9._:@-]{0,79}$/;
const MODES = ['plan', 'apply', 'reverify', 'resolve'];
const ACTIONS = ['halt', 'resume', 'escalate'];
const err = (code, message) => Object.assign(new Error(message), { code, spec: 'MAX-P0-005' });

/** @param {object} pool @param {{ tenantId, rootTaskId, mode, confirmTenant, operator, taskId, action, controlKey, reason, key }} opts */
async function runObjectiveRecovery(pool, opts = {}) {
  const tenantId = String(opts.tenantId == null ? '' : opts.tenantId).trim();
  const rootTaskId = String(opts.rootTaskId == null ? '' : opts.rootTaskId).trim();
  if (!tenantId) throw err('recovery_tenant_required', 'tenantId is required.');
  if (!rootTaskId) throw err('recovery_objective_required', 'An objective root task id is required (--objective).');
  const mode = opts.mode || 'plan';
  if (!MODES.includes(mode)) throw err('recovery_mode_invalid', `mode must be one of ${MODES.join(', ')}.`);

  if (mode === 'plan') {
    const read = await readObjectiveStatus(pool, { tenantId, rootTaskId });
    if (!read) throw err('recovery_objective_not_found', 'No objective root with that id exists for this tenant.');
    return { kind: 'max_objective_recovery', mode, tenantId, applied: false, ...read, interventionRequired: read.status.intervention.required };
  }

  // Every mutating mode: validated BEFORE any database access.
  if (String(opts.confirmTenant == null ? '' : opts.confirmTenant).trim() !== tenantId) throw err('recovery_tenant_unconfirmed', 'Applying requires --confirm-tenant equal to --tenant.');
  const operator = opts.operator == null ? '' : String(opts.operator).trim();
  if (!OPERATOR_PATTERN.test(operator)) throw err('recovery_actor_required', 'Applying requires an operator identity (--operator).');
  let taskId = null; let action = null; let controlKey = null;
  if (mode === 'reverify') { taskId = String(opts.taskId == null ? '' : opts.taskId).trim(); if (!taskId) throw err('recovery_task_required', '--reverify requires the verifier task id.'); }
  if (mode === 'resolve') {
    action = String(opts.action == null ? '' : opts.action).trim();
    if (!ACTIONS.includes(action)) throw err('objective_control_invalid', `--resolve-intervention must be one of ${ACTIONS.join(', ')}.`);
    controlKey = String(opts.controlKey == null ? '' : opts.controlKey).trim();
    if (!controlKey) throw err('recovery_control_key_required', '--control-key is required so a repeated command is an idempotent replay, never a second control.');
  }

  const store = createDurableExecutionOwnership(pool);
  const base = { kind: 'max_objective_recovery', mode, tenantId, rootTaskId, applied: true, operator };
  let result;
  if (mode === 'apply') result = await store.progressObjective({ tenantId, rootTaskId });
  else if (mode === 'reverify') {
    const refreshKey = String(opts.key || `operator:${operator}:${taskId}:${Date.now()}`).slice(0, 128);
    result = await store.refreshVerifierReport({ tenantId, rootTaskId, taskId, refreshKey });
  } else {
    result = await store.controlObjective({ tenantId, rootTaskId, action, controlKey, reason: opts.reason, actor: { id: operator, authorizedTenantId: tenantId } });
  }
  const after = await readObjectiveStatus(pool, { tenantId, rootTaskId });
  return { ...base, result: redact(result), status: after ? after.status : null, interventionRequired: !!(after && after.status.intervention.required) };
}

/** Output is ids, states, reasons and counts only: strip anything that could carry task input or evidence payloads. */
function redact(result) {
  if (!result || typeof result !== 'object') return result == null ? null : { value: String(result) };
  const out = {};
  for (const k of ['progressed', 'terminal', 'rootState', 'applied', 'replay', 'action', 'refreshed', 'exhausted', 'noWindow', 'deadlineExceeded', 'reasonCode']) if (k in result) out[k] = result[k];
  if (Array.isArray(result.actions)) out.actions = result.actions.map((a) => ({ kind: a.kind, taskId: a.taskId ? String(a.taskId) : undefined, to: a.to, reason: a.reason }));
  return out;
}

module.exports = { runObjectiveRecovery, OPERATOR_PATTERN, MODES, ACTIONS };
