'use strict';

/**
 * MAX-P0-005 Package F -- objective governance evaluated by the driver at dispatch and at retry (admission is evaluated by Packages A/B).
 * Pure: it only compares the persisted root contract and the task's own immutable authority with what the executor DECLARES it needs.
 * Least privilege: an executor may use no provider, action class or specialist beyond what the contract allows AND the closed approved
 * sets permit; anything else is denied before a claim is acted on. Denial never executes anything.
 */
const C = require('../../packages/max/objectiveOrchestration/ObjectiveContract');
const { INTERNAL_VERIFIER_SPECIALIST } = require('../../packages/max/objectiveOrchestration/ObjectivePlan');

/**
 * @param {{ contract: object, task: object, executor?: { provider?: string|null, actionClasses?: string[] }, halted?: boolean, nowMs?: number, retry?: boolean }} q
 * @returns {{ allowed: boolean, reason?: string }}
 */
function evaluateDispatch({ contract, task, executor = {}, halted = false, nowMs = Date.now(), retry = false }) {
  const deny = (reason) => ({ allowed: false, reason });
  if (!contract || !task || !task.immutableInput) return deny('governance_context_missing');
  if (halted) return deny('objective_halted');
  const deadline = Date.parse(contract.deadlineAt);
  if (!Number.isFinite(deadline) || deadline <= nowMs) return deny('objective_deadline_passed');
  const internal = task.specialist === INTERNAL_VERIFIER_SPECIALIST;
  if (!internal && !(contract.allowedSpecialists || []).includes(task.specialist)) return deny('specialist_not_allowed');
  const taskProvider = task.immutableInput.provider == null ? null : task.immutableInput.provider;
  const execProvider = executor.provider == null ? null : executor.provider; // an executor that declares no provider claims no provider access
  if (execProvider !== null) {
    if (!C.APPROVED_PROVIDERS.includes(execProvider) || !(contract.allowedProviders || []).includes(execProvider)) return deny('provider_not_allowed');
    if (execProvider !== taskProvider) return deny('provider_mismatch');
  }
  for (const a of executor.actionClasses || []) if (!C.APPROVED_ACTION_CLASSES.includes(a) || !(contract.allowedActionClasses || []).includes(a)) return deny('action_class_not_allowed');
  if (retry) {
    const budget = Number(task.retryBudget); const used = Number(task.recoveryAttempts || 0);
    if (!Number.isSafeInteger(budget) || budget > contract.plan.maxRetries || used > budget) return deny('retry_not_permitted');
  }
  return { allowed: true };
}

module.exports = { evaluateDispatch };
