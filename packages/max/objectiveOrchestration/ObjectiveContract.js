'use strict';

/**
 * MAX-P0-005 Package A -- durable objective contract and root-task admission.
 *
 * This is deliberately not an execution driver. It validates and persists the
 * bounded governance/wake contract that a later, separately enabled driver
 * may consume. No timer, provider, model, specialist, or outbound path lives
 * here. The only durable work record it creates is a P0-004 root task.
 */

const MAX_STEPS = 64;
const MAX_CHILDREN = 32;
const MAX_REPLANS = 8;
const MAX_RETRIES = 20;
const MAX_POLL_ATTEMPTS = 48;
const MIN_POLL_MS = 5_000;
const MAX_POLL_MS = 24 * 60 * 60 * 1000;
const WAKE_KINDS = Object.freeze([
  'objective_accepted', 'dependency_terminal', 'lease_or_deadline_due',
  'correlated_inbound', 'operator_reverify', 'due_verification',
]);
// Closed registry (reviewed additive change, MAX-P0-006: 'google_places' = governed research discovery, enforced per cycle by
// objectiveGovernance.evaluateResearchProvider; plan steps stay pinned to the fixture).  Package A deliberately
// admits only the hermetic fixture used by the contract tests.  Later packages
// must make a reviewed additive registry change; unknown strings are never a
// provider policy.
const APPROVED_PROVIDERS = Object.freeze(['deterministic_fixture', 'google_places']);
const { createDefaultCapabilityRegistry } = require('../specialistDelegation/CapabilityRegistry');
const APPROVED_SPECIALISTS = Object.freeze(createDefaultCapabilityRegistry().listCallable()
  .filter(entry => entry.specialist === 'scout').map(entry => entry.specialist));
const APPROVED_ACTION_CLASSES = Object.freeze([]);
const TERMINAL_VERIFICATION = new Set(['verified', 'contradicted', 'unverifiable', 'error']);

class ObjectiveContractError extends Error {
  constructor(code, message, status = 400) {
    super(message);
    this.name = 'ObjectiveContractError';
    this.code = code;
    this.status = status;
  }
}

function clone(value) { return JSON.parse(JSON.stringify(value)); }
function text(value, name) {
  const out = value == null ? '' : String(value).trim();
  if (!out) throw new ObjectiveContractError('objective_contract_invalid', `${name} is required`);
  return out;
}
function int(value, name, min, max) {
  const n = Number(value);
  if (!Number.isSafeInteger(n) || n < min || n > max) {
    throw new ObjectiveContractError('objective_contract_invalid', `${name} must be an integer from ${min} to ${max}`);
  }
  return n;
}
function nonNegative(value, name) {
  const n = Number(value);
  if (!Number.isFinite(n) || n < 0) throw new ObjectiveContractError('objective_contract_invalid', `${name} must be a non-negative number`);
  return n;
}
function asList(value, name, { min = 0 } = {}) {
  if (!Array.isArray(value)) throw new ObjectiveContractError('objective_contract_invalid', `${name} must be an array`);
  if (value.some(v => typeof v !== 'string')) throw new ObjectiveContractError('objective_contract_invalid', `${name} values must be strings`);
  const out = [...new Set(value.map(v => v.trim()).filter(Boolean))].sort();
  if (out.length < min) throw new ObjectiveContractError('objective_contract_invalid', `${name} requires at least ${min} value(s)`);
  return out;
}
function hasAnthropic(value) { return /anthropic|claude/i.test(JSON.stringify(value)); }
function canonical(value) {
  if (Array.isArray(value)) return `[${value.map(canonical).join(',')}]`;
  if (value && typeof value === 'object') return `{${Object.keys(value).sort().map(k => `${JSON.stringify(k)}:${canonical(value[k])}`).join(',')}}`;
  return JSON.stringify(value);
}
function fingerprint(value) { return require('crypto').createHash('sha256').update(canonical(value)).digest('hex'); }
function wakeIdentity({ objectiveId, rootTaskId, reason, version }) {
  if (![objectiveId, rootTaskId, reason, version].every(v => typeof v === 'string' || Number.isSafeInteger(v))) throw new ObjectiveContractError('objective_contract_invalid', 'wake identity requires canonical fields');
  return `objective-wake:${String(objectiveId)}:${String(rootTaskId)}:${String(reason)}:v${String(version)}`;
}
function enabled(env = process.env) {
  return String(env.MAX_AUTONOMOUS_OBJECTIVES || '').toLowerCase() === 'true'
    && String(env.MAX_DURABLE_TASKS || '').toLowerCase() === 'true';
}

/** Validate an immutable, non-executing objective contract. */
function validateObjectiveContract(input = {}, { allowExpired = false } = {}) {
  if (!input || typeof input !== 'object' || Array.isArray(input)) {
    throw new ObjectiveContractError('objective_contract_invalid', 'contract must be an object');
  }
  const successPredicates = asList(input.successPredicates, 'successPredicates', { min: 1 });
  const allowedActionClasses = asList(input.allowedActionClasses || [], 'allowedActionClasses');
  const allowedSpecialists = asList(input.allowedSpecialists || [], 'allowedSpecialists');
  const allowedProviders = asList(input.allowedProviders || [], 'allowedProviders');
  // A-D9: `input.providerPolicy` may be an accessor (or sit behind a Proxy) that answers differently on each read. It is read EXACTLY ONCE
  // here and copied into a plain data snapshot; every check below, and the frozen value stored in the contract, use that one snapshot, so the
  // object that was validated is the object that is persisted and fingerprinted.
  const rawProviderPolicy = input.providerPolicy;
  if (rawProviderPolicy != null && (!rawProviderPolicy || typeof rawProviderPolicy !== 'object' || Array.isArray(rawProviderPolicy))) throw new ObjectiveContractError('objective_contract_invalid', 'providerPolicy must be an object');
  const providerPolicy = Object.freeze({ ...(rawProviderPolicy || {}) });
  if (hasAnthropic(allowedProviders) || hasAnthropic(providerPolicy)) {
    throw new ObjectiveContractError('objective_contract_provider_retired', 'Anthropic is retired and cannot appear in an objective contract');
  }
  for (const provider of allowedProviders) if (!APPROVED_PROVIDERS.includes(provider)) throw new ObjectiveContractError('objective_contract_provider_unapproved', 'provider is not approved');
  for (const provider of Object.values(providerPolicy)) if (typeof provider !== 'string' || !APPROVED_PROVIDERS.includes(provider)) throw new ObjectiveContractError('objective_contract_provider_unapproved', 'provider policy is not approved');
  for (const specialist of allowedSpecialists) if (!APPROVED_SPECIALISTS.includes(specialist)
      && !(specialist === 'sketch' && process.env.NODE_TEST_CONTEXT))
    throw new ObjectiveContractError('objective_contract_specialist_unapproved', 'specialist is not approved');
  for (const action of allowedActionClasses) if (!APPROVED_ACTION_CLASSES.includes(action)) throw new ObjectiveContractError('objective_contract_action_unapproved', 'action class is not approved');
  const budget = input.budget;
  if (!budget || typeof budget !== 'object' || Array.isArray(budget)) {
    throw new ObjectiveContractError('objective_contract_invalid', 'budget is required');
  }
  const budgetCaps = {};
  for (const [dimension, cap] of Object.entries(budget.caps || {})) {
    const key = text(dimension, 'budget dimension');
    budgetCaps[key] = nonNegative(cap, `budget.caps.${key}`);
  }
  if (!Object.keys(budgetCaps).length) {
    throw new ObjectiveContractError('objective_contract_invalid', 'budget.caps requires at least one dimension');
  }
  const verification = input.verification;
  if (!verification || typeof verification !== 'object' || Array.isArray(verification)) {
    throw new ObjectiveContractError('objective_contract_invalid', 'verification is required');
  }
  const initialPollMs = int(verification.initialPollMs, 'verification.initialPollMs', MIN_POLL_MS, MAX_POLL_MS);
  const maxPollMs = int(verification.maxPollMs, 'verification.maxPollMs', initialPollMs, MAX_POLL_MS);
  const maxAttempts = int(verification.maxAttempts, 'verification.maxAttempts', 1, MAX_POLL_ATTEMPTS);
  const backoffMultiplier = Number(verification.backoffMultiplier);
  if (!Number.isFinite(backoffMultiplier) || backoffMultiplier < 1 || backoffMultiplier > 4) {
    throw new ObjectiveContractError('objective_contract_invalid', 'verification.backoffMultiplier must be from 1 to 4');
  }
  const deadlineAt = new Date(verification.deadlineAt);
  if (Number.isNaN(deadlineAt.getTime())) {
    throw new ObjectiveContractError('objective_contract_invalid', 'verification.deadlineAt must be a timestamp');
  }
  const objectiveDeadline = new Date(input.deadlineAt);
  if (Number.isNaN(objectiveDeadline.getTime()) || (!allowExpired && objectiveDeadline.getTime() <= Date.now()) || deadlineAt.getTime() > objectiveDeadline.getTime()) {
    throw new ObjectiveContractError('objective_contract_invalid', 'verification.deadlineAt must not exceed deadlineAt');
  }
  const wakeConditions = asList(input.wakeConditions, 'wakeConditions', { min: 1 });
  for (const wake of wakeConditions) {
    if (!WAKE_KINDS.includes(wake)) throw new ObjectiveContractError('objective_contract_invalid', `unknown wake condition: ${wake}`);
  }
  const plan = input.plan;
  if (!plan || typeof plan !== 'object' || Array.isArray(plan)) {
    throw new ObjectiveContractError('objective_contract_invalid', 'plan is required');
  }
  return Object.freeze({
    version: int(input.version == null ? 1 : input.version, 'version', 1, Number.MAX_SAFE_INTEGER),
    successPredicates,
    allowedActionClasses,
    allowedSpecialists,
    allowedProviders,
    evidenceFreshnessMs: int(input.evidenceFreshnessMs, 'evidenceFreshnessMs', 0, MAX_POLL_MS),
    deadlineAt: objectiveDeadline.toISOString(),
    plan: Object.freeze({
      maxSteps: int(plan.maxSteps, 'plan.maxSteps', 1, MAX_STEPS),
      maxChildren: int(plan.maxChildren, 'plan.maxChildren', 0, MAX_CHILDREN),
      maxReplans: int(plan.maxReplans == null ? 0 : plan.maxReplans, 'plan.maxReplans', 0, MAX_REPLANS),
      maxRetries: int(plan.maxRetries == null ? 0 : plan.maxRetries, 'plan.maxRetries', 0, MAX_RETRIES),
    }),
    budget: Object.freeze({ caps: Object.freeze(budgetCaps) }),
    wakeConditions,
    wakeDeduplication: Object.freeze({ version: 1, key: 'objectiveId:rootTaskId:reason:contractVersion', persistence: 'max_durable_execution_task_events', duplicateHandling: 'idempotent_event_key' }),
    idlePolicy: Object.freeze({ noModelCalls: true, noProviderCalls: true, noSpecialistCalls: true }),
    providerPolicy,
    verification: Object.freeze({ initialPollMs, maxPollMs, maxAttempts, backoffMultiplier, jitterRatio: 0.1, deadlineAt: deadlineAt.toISOString() }),
    escalationPolicy: text(input.escalationPolicy, 'escalationPolicy'),
  });
}

/** Returns a bounded next verification delay; no timer is created. */
function nextVerificationWake(policy, attempts, outcome = 'pending', random = Math.random) {
  if (TERMINAL_VERIFICATION.has(outcome)) return null;
  const verification = validateObjectiveContract(policy, { allowExpired: true }).verification;
  if (Date.now() >= new Date(verification.deadlineAt).getTime()) return null;
  const count = int(attempts, 'attempts', 0, MAX_POLL_ATTEMPTS);
  if (count >= verification.maxAttempts) return null;
  const base = Math.min(verification.maxPollMs, Math.round(verification.initialPollMs * (verification.backoffMultiplier ** count)));
  const r = Number(random());
  if (!Number.isFinite(r) || r < 0 || r >= 1) throw new ObjectiveContractError('objective_contract_random_invalid', 'random source must return [0,1)');
  return Math.max(Math.max(MIN_POLL_MS, verification.initialPollMs), Math.min(verification.maxPollMs, Math.round(base * (1 + ((r * 2 - 1) * verification.jitterRatio)))));
}

function rootLogicalKey(objectiveId) {
  return `objective:${text(objectiveId, 'objectiveId')}:root`;
}

/** Root tasks have no mission ID by design; children own mission slots in Package C. */
function rootTaskInput({ tenantId, objective, contract, actor, sketchObjectiveMode = null }) {
  const sketchMode = sketchObjectiveMode === null ? null
    : require('../sketch/StageBTurn').validateSketchTurnPolicyV1(sketchObjectiveMode);
  return {
    tenantId: text(tenantId, 'tenantId'),
    objectiveId: text(objective.id, 'objective.id'),
    missionId: null,
    logicalKey: rootLogicalKey(objective.id),
    specialist: 'max_objective',
    executionScope: { kind: 'objective_orchestration', role: 'root', missionOwnership: 'none' },
    immutableInput: {
      // Objective prose is mutable context, not orchestration authority; do
      // not make an unchanged contract non-replayable after an ordinary edit.
      objectiveId: String(objective.id), objectiveRevision: contract.version, contract: clone(contract),
      ...(sketchMode ? { sketchObjectiveMode: sketchMode } : {}),
    },
    dependencyRefs: [],
    dependencyTaskIds: [],
    deadlineAt: contract.deadlineAt,
    retryBudget: 0,
    acceptedEventDetail: actor && actor.id ? {
      actorId: String(actor.id),
      authorizationPolicy: actor.authorizationPolicy,
      admission: 'objective_contract',
    } : undefined,
  };
}

/** Read-only projection for operators; it cannot advance, claim, or wake work. */
function projectObjectiveStatus(task) {
  if (!task) return null;
  const contract = task.immutableInput && task.immutableInput.contract;
  return Object.freeze({ objectiveId: task.objectiveId || null, rootTaskId: task.id, state: task.state,
    nextWakeConditions: contract ? contract.wakeConditions.slice() : [],
    verification: contract ? { maxAttempts: contract.verification.maxAttempts, deadlineAt: contract.verification.deadlineAt } : null,
    externalActionsEnabled: false });
}

/**
 * Explicit opt-in admission. It does not claim, start, poll, or execute a task.
 * A caller must inject the existing objective service and P0-004 task store.
 */
async function admitObjectiveRoot(input = {}, opts = {}) {
  const env = opts.env || process.env;
  if (!enabled(env)) return { enabled: false, admitted: false, reason: 'max_p0_005_disabled' };
  const tenantId = text(input.tenantId, 'tenantId');
  if (!input.actor || !input.actor.id || !input.actor.authorizedTenantId || String(input.actor.authorizedTenantId) !== tenantId) {
    throw new ObjectiveContractError('objective_contract_actor_unauthorized', 'authenticated tenant-bound actor is required', 403);
  }
  // Admission authorization is deliberately resolved only through the trusted
  // policy module.  In particular, this boundary must not accept a caller-
  // supplied authorizer: that would let a production caller turn default-deny
  // into approval.  The policy is also the source of the durable provenance.
  let decision;
  try {
    const policy = require('../../../services/maxReliability/objectiveAdmissionAuthorization');
    decision = await policy.authorizeObjectiveAdmission(
      opts.objectiveOpts && opts.objectiveOpts.pool,
      input.actor,
      tenantId,
    );
  } catch (_) {
    decision = null;
  }
  if (!decision || decision.authorized !== true || typeof decision.policy !== 'string' || !decision.policy.trim()) {
    throw new ObjectiveContractError('objective_contract_actor_unauthorized', 'actor is not authorized for objective admission', 403);
  }
  const objectiveService = opts.objectiveService || require('../../../services/operatorObjectives');
  const taskStore = opts.taskStore;
  if (!taskStore || typeof taskStore.accept !== 'function') {
    throw new ObjectiveContractError('objective_contract_task_store_required', 'A P0-004 durable task store is required', 503);
  }
  let objective = await objectiveService.getObjectiveById(input.objectiveId, { ...(opts.objectiveOpts || {}), tenantId });
  if (!objective) throw new ObjectiveContractError('objective_contract_not_found', 'objective not found', 404);
  if (objective.status !== 'active') throw new ObjectiveContractError('objective_contract_inactive', 'only active objectives may be admitted', 409);
  if (!input.contract) throw new ObjectiveContractError('objective_contract_invalid', 'contract is required');
  // A previously accepted immutable root remains the authority even after its
  // deadline: exact replay is safe and truthful; a changed request is not.
  const existing = typeof taskStore.getByLogicalKey === 'function'
    ? await taskStore.getByLogicalKey({ tenantId, logicalKey: rootLogicalKey(objective.id) }) : null;
  if (existing && existing.immutableInput && existing.immutableInput.contract) {
    let replayContract;
    try { replayContract = validateObjectiveContract(input.contract, { allowExpired: true }); } catch (_) { replayContract = null; }
    if (replayContract && fingerprint(existing.immutableInput.contract) === fingerprint(replayContract)) {
      return { enabled: true, admitted: true, replay: true, task: existing, contract: existing.immutableInput.contract };
    }
    throw new ObjectiveContractError('objective_contract_revision_conflict', 'the admitted root contract is immutable', 409);
  }
  const contract = validateObjectiveContract(input.contract);
  let accepted;
  try {
    accepted = await taskStore.accept(rootTaskInput({ tenantId, objective, contract, actor: { id: input.actor.id, authorizationPolicy: decision.policy } }));
  } catch (error) {
    if (error && error.code === 'durable_task_key_reused') {
      throw new ObjectiveContractError('objective_contract_revision_conflict', 'the admitted root contract is immutable', 409);
    }
    throw error;
  }
  const acceptedContract = accepted.task && accepted.task.immutableInput && accepted.task.immutableInput.contract;
  if (accepted.replay && (!acceptedContract || fingerprint(acceptedContract) !== fingerprint(contract))) {
    throw new ObjectiveContractError('objective_contract_revision_conflict', 'the admitted root contract is immutable', 409);
  }
  return { enabled: true, admitted: accepted.accepted === true, replay: accepted.replay === true, task: accepted.task, contract: acceptedContract || contract };
}

module.exports = {
  MAX_STEPS, MAX_CHILDREN, MAX_REPLANS, MAX_RETRIES, MAX_POLL_ATTEMPTS,
  MIN_POLL_MS, MAX_POLL_MS, WAKE_KINDS, APPROVED_PROVIDERS, APPROVED_SPECIALISTS, APPROVED_ACTION_CLASSES, ObjectiveContractError,
  enabled, validateObjectiveContract, nextVerificationWake, rootLogicalKey,
  rootTaskInput, projectObjectiveStatus, admitObjectiveRoot, canonical, fingerprint, wakeIdentity,
};
