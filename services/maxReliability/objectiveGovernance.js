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

/**
 * MAX-P0-006 -- explicit authority for REAL Google Places research, evaluated by the runner before every research cycle (the plan's own
 * steps stay local/deterministic). The contract must list the provider and carry usd/calls caps; cumulative objective spend is read from
 * the durable per-cycle debit ledger. The provider-wide $/day and $/month limits remain enforced atomically by the meter and the grant.
 */
function evaluateResearchProvider({ contract, provider = 'google_places', halted = false, nowMs = Date.now(), spentUsd = 0, calls = 0, nextUsd = 0 } = {}) {
  const deny = (reason, extra = {}) => ({ allowed: false, reason, ...extra });
  if (!contract || !contract.budget || !contract.budget.caps) return deny('governance_context_missing');
  if (halted) return deny('objective_halted');
  const deadline = Date.parse(contract.deadlineAt);
  if (!Number.isFinite(deadline) || deadline <= nowMs) return deny('objective_deadline_passed');
  if (provider !== 'google_places' || !C.APPROVED_PROVIDERS.includes(provider) || !(contract.allowedProviders || []).includes(provider)) return deny('provider_not_allowed');
  const usdCap = Number(contract.budget.caps.usd); const callCap = Number(contract.budget.caps.calls);
  if (!Number.isFinite(usdCap) || !Number.isFinite(callCap) || usdCap <= 0 || callCap <= 0) return deny('research_provider_budget_missing');
  if (spentUsd + nextUsd > usdCap + 1e-9 || calls + 1 > callCap) return deny('research_budget_exhausted', { terminal: true });
  return { allowed: true, remainingUsd: Math.max(0, usdCap - spentUsd), remainingCalls: Math.max(0, callCap - calls), usdCap, callCap };
}

module.exports = { evaluateDispatch, evaluateResearchProvider };
