'use strict';

/**
 * MAX-P0-005 Package B / B1-01 -- bounded, deterministic objective plan.
 *
 * Pure module: no I/O, no clock reads (callers pass `now`), no timers, no
 * model/provider/specialist calls and no persistence. It builds, validates,
 * fingerprints and projects an immutable plan *under* an already admitted
 * Package A contract. A plan never widens the contract: every ceiling,
 * allow-list and deadline here is an intersection with the contract.
 *
 * Package A (`ObjectiveContract.js`) is imported, never modified.
 *
 * Standing v1 rulings (see docs/MAX-P0-005-PACKAGE-B-TRACEABILITY.md):
 *  - A plan is ALL-REQUIRED: every step is an ancestor of the one internal
 *    verification step. Optional-branch semantics are deferred to Package C.
 *  - `maxChildren` means "maximum ACTIVE (non-terminal) children". At admission every
 *    plan step is active, so the plan is bounded by it. After admission (Package C, C-R2 F-1)
 *    only ACTIVE children are compared with it; the lifetime bound is maxSteps + maxReplans
 *    (verifier included), and corrections are bounded by maxReplans.
 *  - The internal verification step is a *declaration of what must be verified*.
 *    It is not evidence, not a verification result and not a specialist. Only
 *    Package D's independent read path can produce verification evidence, and a
 *    synthetic/fixture result is never independently verified real-world
 *    evidence.
 */

const {
  MAX_STEPS, MAX_CHILDREN, MAX_REPLANS, MAX_RETRIES,
  APPROVED_ACTION_CLASSES,
  canonical, fingerprint, validateObjectiveContract,
} = require('./ObjectiveContract');
// B1-02: ONE authoritative capability/provider eligibility policy and evaluator.
// ObjectivePlan holds no competing table; STEP_CAPABILITY_POLICY below is that same object.
const {
  ELIGIBILITY_POLICY, ROOT_SPECIALIST, INTERNAL_VERIFIER_SPECIALIST, SCOUT_POLICY_KEY, VERIFIER_POLICY_KEY,
  evaluateStepEligibility,
} = require('./SpecialistSelection');
const { BudgetValueError, toMicro } = require('./ObjectiveBudget');

const PLAN_SCHEMA_VERSION = 1;
const SCOUT_TEMPLATE = 'scout_acquisition_intelligence_v1';
const MAX_PLAN_BYTES = 32 * 1024;
const MAX_STEP_INPUT_BYTES = 4 * 1024;
const MAX_EVIDENCE_REFS = 10;
const MAX_EVIDENCE_REF_LENGTH = 128;
const STEP_ID = /^[a-z][a-z0-9_]{0,31}$/;

// Package A classifies a task as an objective ROOT when it is mission-less,
// objective-bound and (specialist === 'max_objective' OR scope.role === 'root'):
// migrations/2026-11-27-max-p0-005-package-a-contract-roots.sql (unique index),
// durableExecutionOwnership.assertCanonicalObjectiveWake and
// externalActionLedger.dispatch-marker fence. A derived child must therefore
// never carry either root marker. The verifier has its OWN identity and role:
// it is not a registry capability, not contract-allowable and not routable.
const ROOT_SCOPE_ROLE = 'root';
const VERIFIER_SCOPE_ROLE = 'verifier';
const STEP_SCOPE_ROLE = 'step';

// Closed, reviewed capability policy: the single table owned by SpecialistSelection (B1-02).
const STEP_CAPABILITY_POLICY = ELIGIBILITY_POLICY;

/**
 * The reviewed shape of `scout_acquisition_intelligence_v1`: the ONLY plan
 * structure admitted under that template name. Used by the builder and
 * enforced by the validator, so the two can never drift apart.
 */
const SCOUT_TEMPLATE_SHAPE = Object.freeze([
  Object.freeze({ stepId: 'observe', policy: SCOUT_POLICY_KEY, authority: 'observe', dependsOn: Object.freeze([]) }),
  Object.freeze({ stepId: 'recommend', policy: SCOUT_POLICY_KEY, authority: 'recommend', dependsOn: Object.freeze(['observe']) }),
  Object.freeze({ stepId: 'verify', policy: VERIFIER_POLICY_KEY, authority: 'observe', dependsOn: Object.freeze(['recommend']) }),
]);
const SCOUT_TEMPLATE_VERIFIER_STEP = 'verify';

/**
 * Mirror of the Package A root classification (SQL index predicate and the
 * external-action ledger fence). Pure; used to prove a derived child can never
 * be mistaken for, or collide with, an objective root.
 */
function isRootShaped(task) {
  const scope = (task && task.executionScope) || {};
  return !!task && (task.missionId === null || task.missionId === undefined)
    && !!task.objectiveId
    && (task.specialist === ROOT_SPECIALIST || scope.role === ROOT_SCOPE_ROLE);
}

class ObjectivePlanError extends Error {
  constructor(code, message, status = 400) {
    super(message);
    this.name = 'ObjectivePlanError';
    this.code = code;
    this.status = status;
  }
}
const invalid = (message, code = 'objective_plan_invalid') => new ObjectivePlanError(code, message);

function isObject(v) { return !!v && typeof v === 'object' && !Array.isArray(v); }
function exactKeys(obj, required, optional, name) {
  if (!isObject(obj)) throw invalid(`${name} must be an object`);
  for (const k of Object.keys(obj)) {
    if (!required.includes(k) && !optional.includes(k)) throw invalid(`${name} has unknown field: ${k}`, 'objective_plan_unknown_field');
  }
  for (const k of required) if (!Object.hasOwn(obj, k)) throw invalid(`${name} requires ${k}`);
}
function str(v, name, max = 256) {
  if (typeof v !== 'string' || !v.trim() || v !== v.trim() || v.length > max) throw invalid(`${name} must be a trimmed non-empty string up to ${max} chars`);
  return v;
}
function stringSet(v, name, { min = 0, max = 64 } = {}) {
  if (!Array.isArray(v) || v.some(x => typeof x !== 'string' || !x.trim() || x !== x.trim())) throw invalid(`${name} must be an array of trimmed non-empty strings`);
  if (new Set(v).size !== v.length) throw invalid(`${name} must not contain duplicates`);
  if (v.length < min || v.length > max) throw invalid(`${name} must hold ${min} to ${max} values`);
  return [...v].sort(); // semantically unordered collection: canonical order
}
function timestamp(v, name) {
  if (typeof v !== 'string') throw invalid(`${name} must be an ISO timestamp`);
  const d = new Date(v);
  if (Number.isNaN(d.getTime()) || d.toISOString() !== v) throw invalid(`${name} must be a canonical ISO-8601 UTC timestamp`);
  return d.getTime();
}
/** `now` is a Date or a finite number of epoch ms. No coercion: null, '', true, [], '5' are all refused. */
function nowMs(now) {
  const n = now instanceof Date ? now.getTime() : (typeof now === 'number' ? now : NaN);
  if (!Number.isFinite(n)) throw invalid('now must be supplied by the caller as a Date or finite epoch-ms number', 'objective_plan_now_invalid');
  return n;
}
/** Identifier binding: a non-empty trimmed string, or a safe integer (rendered as text). Nothing else is coerced. */
function idText(v, name) {
  if (typeof v === 'number' && Number.isSafeInteger(v)) return String(v);
  if (typeof v !== 'string') throw new ObjectivePlanError('objective_plan_binding_required', `${name} binding is required`);
  return str(v, name);
}
/**
 * Exact budget arithmetic. Budgets are decimal numbers with at most six
 * fractional digits and a magnitude of at most 1e9 units, converted through
 * the shortest round-trip decimal text (never `value * 1e6`) into BigInt
 * micro-units. Sums and comparisons are BigInt, so no rounding, tolerance or
 * unsafe-integer arithmetic exists anywhere in the budget path. Anything that
 * cannot be represented exactly is refused (Package B may refuse what Package A
 * admits). Magnitude <= 1e9 keeps every value within 15 significant digits, so
 * microToNumber/decimalToMicro round-trip exactly.
 */
function decimalToMicro(value, name) {
  try { return toMicro(value); } catch (e) {
    if (e instanceof BudgetValueError) throw invalid(`${name} ${e.message}`, 'objective_plan_budget_unrepresentable');
    throw e;
  }
}
function microToNumber(micro) {
  const n = Number(`${micro / 1_000_000n}.${(micro % 1_000_000n).toString().padStart(6, '0')}`);
  if (decimalToMicro(n, 'allocation') !== micro) throw invalid('allocation is not exactly representable', 'objective_plan_budget_unrepresentable');
  return n;
}

/* ------------------------------------------------------------------ limits */

/**
 * Objective-specific planning limits. Global ceilings only ever *narrow* them.
 * Initial attempts, refusals and replans are distinct counters: a refusal is
 * not a replan, and a replan is unsupported in Package B (revision 1 only).
 */
function planningLimits(contract) {
  const plan = contract && contract.plan;
  if (!isObject(plan)) throw invalid('contract.plan is required');
  for (const k of ['maxSteps', 'maxChildren', 'maxReplans', 'maxRetries']) {
    if (typeof plan[k] !== 'number' || !Number.isSafeInteger(plan[k]) || plan[k] < 0) throw invalid(`contract.plan.${k} must be a non-negative safe integer`);
  }
  const maxReplans = Math.min(plan.maxReplans, MAX_REPLANS);
  return Object.freeze({
    maxInitialAttempts: 1,
    maxReplans,
    replansSupported: false,
    maxRefusals: Math.min(MAX_REPLANS, maxReplans + 1),
    maxSteps: Math.min(plan.maxSteps, MAX_STEPS),
    // maxChildren is "maximum ACTIVE children". At admission every plan child is active, so it bounds the plan exactly.
    // Package C (C-R2 F-1) applies it to ACTIVE children only after admission; the lifetime bound is maxSteps + maxReplans.
    // The semantics tag below is a stable identifier of the admission-time rule (kept for fingerprint/test stability).
    maxChildren: Math.min(plan.maxChildren, MAX_CHILDREN),
    childCeilingSemantics: 'total_materialized_children_v1_temporary',
    maxRetries: Math.min(plan.maxRetries, MAX_RETRIES),
  });
}

const PLANNING_KINDS = Object.freeze(['initial', 'replan']);

/**
 * Stateless admission arithmetic over CALLER-SUPPLIED counters. This function
 * establishes nothing durable: it cannot tell whether the counters are true, has
 * no refusal identity, does not deduplicate identical replays and does not count
 * transactionally or under concurrency. PR-B2 owns persisted refusal identities,
 * replay deduplication, transactional counting and concurrency enforcement, and
 * must feed this function counters read from that store.
 *
 * Refusal ceiling = min(MAX_REPLANS, contract.plan.maxReplans + 1).
 * Precedence (first match wins; pinned by tests):
 *   1. refusals >= ceiling   -> refusal_limit_reached  (terminal, whatever else is asked)
 *   2. kind === 'replan'     -> replan_unsupported     (Package B is revision 1 only)
 *   3. attempts >= 1         -> initial_attempt_consumed
 *   4. otherwise             -> allowed
 * `attempts` and `refusals` are both required, exact keys, safe integers >= 0;
 * unknown keys (e.g. a `replans` counter that nothing reads) are refused.
 */
function planningBudget(contract, counters, kind = 'initial') {
  const limits = planningLimits(contract);
  if (!isObject(counters)) throw invalid('planning counters must be an object', 'objective_plan_counter_invalid');
  for (const k of Object.keys(counters)) {
    if (k !== 'attempts' && k !== 'refusals') throw invalid(`unknown planning counter: ${k}`, 'objective_plan_counter_invalid');
  }
  // Snapshot each counter exactly ONCE: the value that is validated is the value that is used
  // (an accessor can never pass validation and then yield a different value).
  const snapshot = {};
  for (const k of ['attempts', 'refusals']) {
    if (!Object.prototype.hasOwnProperty.call(counters, k)) throw invalid(`${k} must be supplied as a non-negative safe integer`, 'objective_plan_counter_invalid');
    const v = counters[k];
    if (typeof v !== 'number' || !Number.isSafeInteger(v) || v < 0) throw invalid(`${k} must be supplied as a non-negative safe integer`, 'objective_plan_counter_invalid');
    snapshot[k] = v;
  }
  if (typeof kind !== 'string' || !PLANNING_KINDS.includes(kind)) throw invalid('planning kind must be "initial" or "replan"', 'objective_plan_counter_invalid');
  const { attempts, refusals } = snapshot;
  if (refusals >= limits.maxRefusals) return { allowed: false, reason: 'refusal_limit_reached', limits };
  if (kind === 'replan') return { allowed: false, reason: 'replan_unsupported', limits };
  if (attempts >= limits.maxInitialAttempts) return { allowed: false, reason: 'initial_attempt_consumed', limits };
  return { allowed: true, reason: null, limits };
}

/** Fresh iff 0 <= age <= freshnessMs. 0 means "only age 0", never unlimited. */
function evidenceFresh(capturedAt, now, freshnessMs) {
  const age = nowMs(now) - timestamp(capturedAt, 'capturedAt');
  if (!Number.isSafeInteger(freshnessMs) || freshnessMs < 0) throw invalid('freshnessMs must be a non-negative integer');
  return age >= 0 && age <= freshnessMs;
}

/* --------------------------------------------------------------- templates */

function verifiedContract(contract) {
  // Re-validate so a plan is never built from an unvalidated or mutated shape.
  return validateObjectiveContract(contract, { allowExpired: true });
}

/** Deterministic reviewed Scout template: observe -> recommend -> verify. */
function buildScoutPlan({ tenantId, objectiveId, contract, context, now, revision = 1 } = {}) {
  nowMs(now); // admission needs an explicit, valid clock
  const c = verifiedContract(contract);
  const limits = planningLimits(c);
  if (revision !== 1) throw invalid('replans are unsupported in Package B (revision 1 only)', 'objective_plan_replan_unsupported');
  if (limits.maxSteps < 3 || limits.maxChildren < 3) throw invalid('contract ceilings cannot hold the Scout template', 'objective_plan_infeasible');
  if (!c.allowedSpecialists.includes('scout')) throw invalid('contract does not allow the scout specialist', 'objective_plan_specialist_unapproved');
  if (!c.allowedProviders.includes('deterministic_fixture')) throw invalid('contract does not allow the fixture provider', 'objective_plan_provider_unapproved');
  const ctx = isObject(context) ? context : {};
  exactKeys(ctx, [], ['capturedAt', 'evidenceRefs'], 'context');
  const input = {};
  if (ctx.evidenceRefs !== undefined) {
    input.evidenceRefs = boundedRefs(ctx.evidenceRefs);
    input.capturedAt = ctx.capturedAt;
    timestamp(input.capturedAt, 'context.capturedAt');
    if (!evidenceFresh(input.capturedAt, now, c.evidenceFreshnessMs)) {
      throw invalid('captured context is stale or from the future', 'objective_plan_context_stale');
    }
  } else if (ctx.capturedAt !== undefined) {
    throw invalid('context.capturedAt requires evidenceRefs');
  }
  const retryEach = Math.floor(limits.maxRetries / 2);
  // Each specialist step gets a third of every cap (integer micro-units); the
  // internal verifier consumes none, so the aggregate can never exceed a cap.
  const share = () => Object.fromEntries(Object.entries(c.budget.caps).map(([d, cap]) => [d, microToNumber(decimalToMicro(cap, `contract cap ${d}`) / 3n)]));
  const step = (shape, extra) => {
    const cap = STEP_CAPABILITY_POLICY[shape.policy];
    return {
      stepId: shape.stepId, specialist: cap.specialist, capability: cap.capability, kind: cap.kind, authority: shape.authority,
      provider: cap.providers[0], dependsOn: [...shape.dependsOn], deadlineAt: c.deadlineAt, ...extra,
    };
  };
  const [observeShape, recommendShape, verifyShape] = SCOUT_TEMPLATE_SHAPE;
  const built = canonicalizePlan({
    schemaVersion: PLAN_SCHEMA_VERSION, revision, template: SCOUT_TEMPLATE,
    tenantId: idText(tenantId, 'tenantId'), objectiveId: idText(objectiveId, 'objectiveId'),
    contractFingerprint: fingerprint(c),
    steps: [
      step(observeShape, { budget: share(), retryBudget: retryEach, coversPredicates: [], input }),
      step(recommendShape, { budget: share(), retryBudget: retryEach, coversPredicates: [], input: {} }),
      step(verifyShape, {
        budget: Object.fromEntries(Object.keys(c.budget.caps).map(d => [d, 0])), retryBudget: 0,
        coversPredicates: c.successPredicates, input: {},
      }),
    ],
    completion: { verifierStepId: SCOUT_TEMPLATE_VERIFIER_STEP, requiredPredicates: c.successPredicates },
  });
  // The builder never returns something the validator would refuse.
  return validateObjectivePlan(built, c, { now, tenantId, objectiveId });
}

function boundedRefs(refs) {
  if (!Array.isArray(refs) || refs.length > MAX_EVIDENCE_REFS) throw invalid(`evidenceRefs must hold at most ${MAX_EVIDENCE_REFS} refs`);
  const seen = new Set();
  for (const r of refs) {
    str(r, 'evidenceRef', MAX_EVIDENCE_REF_LENGTH);
    if (seen.has(r)) throw invalid('evidenceRefs must not contain duplicates');
    seen.add(r);
  }
  return [...refs]; // ranked/ordered input: order is meaningful and preserved
}

/* ------------------------------------------------------------ canonicalize */

const STEP_REQUIRED = ['stepId', 'specialist', 'capability', 'kind', 'authority', 'provider', 'dependsOn', 'budget', 'retryBudget', 'deadlineAt', 'coversPredicates', 'input'];
const PLAN_REQUIRED = ['schemaVersion', 'revision', 'template', 'tenantId', 'objectiveId', 'contractFingerprint', 'steps', 'completion'];

/**
 * Deterministic order for semantically unordered collections only: steps (an
 * id-keyed set whose order is expressed by dependsOn), dependsOn,
 * coversPredicates, requiredPredicates. Ordered data (evidenceRefs ranking) is
 * never reordered.
 */
function plainJsonClone(v, what = 'plan step') {
  // D8: circular, BigInt or otherwise non-JSON data is a structured plan error, never a raw TypeError.
  try { return JSON.parse(JSON.stringify(v)); } catch (_) { throw invalid(`${what} must be plain JSON data`); }
}

function canonicalizePlan(plan) {
  if (!isObject(plan)) throw invalid('plan must be an object');
  if (!Array.isArray(plan.steps)) throw invalid('steps must be an array');
  const byId = new Map();
  for (const s of plan.steps) {
    if (!isObject(s) || typeof s.stepId !== 'string') throw invalid('every step requires a stepId');
    if (byId.has(s.stepId)) throw invalid(`duplicate stepId: ${s.stepId}`, 'objective_plan_duplicate_step');
    byId.set(s.stepId, s);
  }
  const normalized = new Map();
  for (const [id, s] of byId) {
    normalized.set(id, {
      ...plainJsonClone(s),
      dependsOn: Array.isArray(s.dependsOn) ? [...s.dependsOn].sort() : s.dependsOn,
      coversPredicates: Array.isArray(s.coversPredicates) ? [...s.coversPredicates].sort() : s.coversPredicates,
    });
  }
  // Kahn topological order, lexicographic tie-break; cycles/unknown deps stay for validation to reject.
  const indeg = new Map([...normalized.keys()].map(k => [k, 0]));
  for (const s of normalized.values()) {
    for (const d of Array.isArray(s.dependsOn) ? s.dependsOn : []) if (indeg.has(s.stepId) && normalized.has(d)) indeg.set(s.stepId, indeg.get(s.stepId) + 1);
  }
  const ready = [...indeg].filter(([, n]) => n === 0).map(([k]) => k).sort();
  const order = [];
  while (ready.length) {
    const id = ready.shift();
    order.push(id);
    for (const s of normalized.values()) {
      if (Array.isArray(s.dependsOn) && s.dependsOn.includes(id)) {
        indeg.set(s.stepId, indeg.get(s.stepId) - 1);
        if (indeg.get(s.stepId) === 0) { ready.push(s.stepId); ready.sort(); }
      }
    }
  }
  for (const id of [...normalized.keys()].sort()) if (!order.includes(id)) order.push(id); // cyclic remainder, deterministic
  const completion = isObject(plan.completion) ? {
    ...plainJsonClone(plan.completion, 'plan completion'),
    requiredPredicates: Array.isArray(plan.completion.requiredPredicates) ? [...plan.completion.requiredPredicates].sort() : plan.completion.requiredPredicates,
  } : plan.completion;
  const { fingerprint: _drop, ...rest } = plainJsonClone(plan, 'plan');
  return { ...rest, steps: order.map(id => normalized.get(id)), completion };
}

function planFingerprint(plan) {
  const { fingerprint: _drop, ...body } = canonicalizePlan(plan);
  return fingerprint(body);
}

/* --------------------------------------------------------------- validation */

/**
 * Fresh ADMISSION validation: every structural rule plus the clock-relative
 * ones (step deadlines not passed, captured context fresh) evaluated against
 * the caller's explicit `now`. There is deliberately no flag that relaxes this;
 * unknown options (including the removed `replay`) are refused.
 */
function validateObjectivePlan(input, contract, options = {}) {
  assertOptions(options, ['now', 'tenantId', 'objectiveId'], 'validateObjectivePlan');
  requireBindings(options); // D5: omitted tenant/objective binding fails closed at admission
  return markProvenance(checkPlan(input, contract, { admission: true, ...options }), ADMISSION_VALIDATED);
}

/**
 * D6: provenance of a plan or child list. Held in a module-private WeakMap keyed by object identity, so it
 * adds no field to the plan or to any persisted child representation, cannot be set by a caller, and is
 * lost by any copy (a copy is unmarked and therefore never mistaken for an admission result).
 */
const ADMISSION_VALIDATED = 'admission_validated';
const RECONSTRUCTED = 'reconstructed';
const PROVENANCE = new WeakMap();
function markProvenance(artifact, kind) { PROVENANCE.set(artifact, kind); return artifact; }
/** 'admission_validated' | 'reconstructed' | null (unmarked: a copy, a literal, or anything not produced here). */
function planProvenance(artifact) { return artifact !== null && typeof artifact === 'object' ? (PROVENANCE.get(artifact) || null) : null; }
/** Admission consumers call this: only a result of a fresh, clock-checked admission validation passes. */
function assertAdmissionValidated(artifact) {
  if (planProvenance(artifact) !== ADMISSION_VALIDATED) {
    throw new ObjectivePlanError('objective_plan_not_admission_validated', 'artifact is not the result of a fresh admission validation (reconstructed or unmarked artifacts imply no eligibility, authorization, freshness or persisted acceptance)');
  }
  return artifact;
}

/**
 * Deterministic RECONSTRUCTION of a previously accepted immutable plan:
 * identical structural validation, but no clock. This is NOT proof that the
 * plan was ever accepted -- a pure module cannot establish that. Trusted
 * persisted-acceptance verification (stored admitted event, root, contract)
 * belongs to PR-B2 and must precede any reliance on this result. Tenant and
 * objective bindings are mandatory.
 */
function reconstructObjectivePlan(input, contract, options = {}) {
  assertOptions(options, ['tenantId', 'objectiveId'], 'reconstructObjectivePlan');
  requireBindings(options);
  return markProvenance(checkPlan(input, contract, { admission: false, ...options }), RECONSTRUCTED);
}

function assertOptions(options, allowed, fn) {
  if (!isObject(options)) throw invalid(`${fn} options must be an object`, 'objective_plan_option_unknown');
  for (const k of Object.keys(options)) if (!allowed.includes(k)) throw invalid(`${fn} does not accept option: ${k}`, 'objective_plan_option_unknown');
}
function requireBindings({ tenantId, objectiveId }) {
  idText(tenantId, 'tenantId'); idText(objectiveId, 'objectiveId');
}

function checkPlan(input, contract, { admission, now, tenantId, objectiveId }) {
  if (contract === null || typeof contract !== 'object' || Array.isArray(contract)) throw new ObjectivePlanError('objective_plan_binding_required', 'contract binding is required');
  const replay = !admission;
  const c = verifiedContract(contract);
  const limits = planningLimits(c);
  exactKeys(input, PLAN_REQUIRED, ['fingerprint'], 'plan');
  const plan = canonicalizePlan(input);
  if (/anthropic|claude/i.test(JSON.stringify(plan.template))) throw new ObjectivePlanError('objective_plan_provider_retired', 'Anthropic is retired and cannot appear in a plan');
  if (plan.schemaVersion !== PLAN_SCHEMA_VERSION) throw invalid('unsupported plan schemaVersion', 'objective_plan_version_unsupported');
  if (plan.revision !== 1) throw invalid('replans are unsupported in Package B (revision 1 only)', 'objective_plan_replan_unsupported');
  if (plan.template !== SCOUT_TEMPLATE) throw invalid('plan template is not reviewed', 'objective_plan_template_unapproved');
  str(plan.tenantId, 'tenantId'); str(plan.objectiveId, 'objectiveId');
  // D5: both bindings are mandatory on every path into checkPlan; an omitted binding is never "unchecked".
  if (plan.tenantId !== idText(tenantId, 'tenantId')) throw invalid('plan tenant does not match', 'objective_plan_tenant_mismatch');
  if (plan.objectiveId !== idText(objectiveId, 'objectiveId')) throw invalid('plan objective does not match', 'objective_plan_objective_mismatch');
  if (plan.contractFingerprint !== fingerprint(c)) throw invalid('plan is not bound to this contract', 'objective_plan_contract_mismatch');
  if (Buffer.byteLength(canonical(plan), 'utf8') > MAX_PLAN_BYTES) throw invalid(`plan exceeds ${MAX_PLAN_BYTES} bytes`, 'objective_plan_too_large');

  if (!Array.isArray(plan.steps) || plan.steps.length < 1) throw invalid('plan requires at least one step');
  if (plan.steps.length > limits.maxSteps) throw invalid(`plan has more than ${limits.maxSteps} steps`, 'objective_plan_step_ceiling');
  if (plan.steps.length > limits.maxChildren) throw invalid(`plan has more than ${limits.maxChildren} child tasks`, 'objective_plan_child_ceiling');

  const ids = new Set();
  for (const s of plan.steps) {
    exactKeys(s, STEP_REQUIRED, [], 'step');
    if (typeof s.stepId !== 'string' || !STEP_ID.test(s.stepId)) throw invalid('stepId must match ^[a-z][a-z0-9_]{0,31}$', 'objective_plan_step_id_invalid');
    ids.add(s.stepId);
  }
  const deadlineMs = new Date(c.deadlineAt).getTime();
  const at = admission ? nowMs(now) : null;
  const caps = {};
  for (const [dim, cap] of Object.entries(c.budget.caps)) caps[dim] = decimalToMicro(cap, `contract cap ${dim}`);
  const totals = {};
  let retryTotal = 0;
  const stepById = new Map(plan.steps.map(s => [s.stepId, s]));

  for (const s of plan.steps) {
    if (/anthropic|claude/i.test(JSON.stringify([s.specialist, s.capability, s.provider, s.kind, plan.template]))) {
      throw new ObjectivePlanError('objective_plan_provider_retired', 'Anthropic is retired and cannot appear in a plan');
    }
    // One policy, one evaluator (SpecialistSelection): capability, registry/contract specialist, provider, authority.
    const eligibility = evaluateStepEligibility(s, c);
    if (!eligibility.eligible) {
      const messages = {
        objective_plan_capability_unapproved: `step ${s.stepId} capability is not reviewed`,
        objective_plan_specialist_unapproved: `step ${s.stepId} specialist is not permitted by the contract`,
        objective_plan_provider_retired: 'Anthropic is retired and cannot appear in a plan',
        objective_plan_provider_unapproved: s.provider === null ? `step ${s.stepId} requires a provider` : `step ${s.stepId} provider is not permitted`,
        objective_plan_authority_exceeded: `step ${s.stepId} authority exceeds the approved ceiling`,
      };
      throw invalid(messages[eligibility.planCode], eligibility.planCode);
    }
    if (APPROVED_ACTION_CLASSES.length === 0 && c.allowedActionClasses.length) throw invalid('action classes are not approved', 'objective_plan_action_unapproved');

    stringSet(s.dependsOn, `step ${s.stepId}.dependsOn`, { max: limits.maxSteps });
    for (const d of s.dependsOn) {
      if (d === s.stepId) throw invalid(`step ${s.stepId} depends on itself`, 'objective_plan_cycle');
      if (!ids.has(d)) throw invalid(`step ${s.stepId} depends on unknown step ${d}`, 'objective_plan_unknown_dependency');
    }
    if (!Number.isSafeInteger(s.retryBudget) || s.retryBudget < 0 || s.retryBudget > limits.maxRetries) throw invalid(`step ${s.stepId} retryBudget exceeds the contract`, 'objective_plan_retry_exceeded');
    retryTotal += s.retryBudget;

    if (!isObject(s.budget)) throw invalid(`step ${s.stepId} budget must be an object`);
    for (const [dim, value] of Object.entries(s.budget)) {
      if (!Object.hasOwn(c.budget.caps, dim)) throw invalid(`step ${s.stepId} budgets unknown dimension ${dim}`, 'objective_plan_budget_exceeded');
      totals[dim] = (totals[dim] || 0n) + decimalToMicro(value, `step ${s.stepId} budget.${dim}`);
    }

    const t = timestamp(s.deadlineAt, `step ${s.stepId}.deadlineAt`);
    if (t > deadlineMs) throw invalid(`step ${s.stepId} deadline exceeds the objective deadline`, 'objective_plan_deadline_exceeded');
    if (!replay && t <= at) throw invalid(`step ${s.stepId} deadline has passed`, 'objective_plan_deadline_exceeded');

    const covered = stringSet(s.coversPredicates, `step ${s.stepId}.coversPredicates`, { max: 64 });
    // Only the internal verification declaration may claim predicate coverage.
    // A specialist step can never assert that a success predicate is covered.
    if (covered.length && s.kind !== 'verification') {
      throw invalid(`step ${s.stepId} is not a verification step and cannot declare predicate coverage`, 'objective_plan_verification_authority');
    }
    for (const p of covered) {
      if (!c.successPredicates.includes(p)) throw invalid(`step ${s.stepId} covers an unknown predicate`, 'objective_plan_predicate_unknown');
    }
    validateStepInput(s, c, { now: at, replay });
  }

  for (const [dim, total] of Object.entries(totals)) {
    if (total > caps[dim]) throw invalid(`aggregate ${dim} budget exceeds the contract cap`, 'objective_plan_budget_exceeded');
  }
  if (retryTotal > limits.maxRetries) throw invalid('aggregate retry budget exceeds the contract', 'objective_plan_retry_exceeded');

  for (const s of plan.steps) { // a dependent may not expire before what it waits on
    for (const d of s.dependsOn) {
      if (new Date(s.deadlineAt).getTime() < new Date(stepById.get(d).deadlineAt).getTime()) throw invalid(`step ${s.stepId} expires before dependency ${d}`, 'objective_plan_deadline_exceeded');
    }
  }
  assertAcyclic(plan.steps);

  exactKeys(plan.completion, ['verifierStepId', 'requiredPredicates'], [], 'completion');
  const required = stringSet(plan.completion.requiredPredicates, 'completion.requiredPredicates', { min: 1, max: 64 });
  if (canonical(required) !== canonical(c.successPredicates)) throw invalid('completion must require exactly the contract success predicates', 'objective_plan_predicate_uncovered');
  const verifier = stepById.get(plan.completion.verifierStepId);
  if (!verifier || verifier.kind !== 'verification') throw invalid('completion requires an internal verification step as its verifier', 'objective_plan_verifier_invalid');
  for (const p of c.successPredicates) if (!verifier.coversPredicates.includes(p)) throw invalid('the verifier must cover every success predicate', 'objective_plan_predicate_uncovered');
  const ancestors = ancestorsOf(verifier.stepId, stepById);
  for (const id of ids) if (id !== verifier.stepId && !ancestors.has(id)) throw invalid(`step ${id} is not required by the completion verifier`, 'objective_plan_orphan_step');
  assertReviewedTemplateShape(plan, stepById, c);

  const expected = planFingerprint(plan);
  if (input.fingerprint !== undefined && input.fingerprint !== expected) throw invalid('plan fingerprint does not match its content', 'objective_plan_fingerprint_mismatch');
  return Object.freeze({ ...deepFreeze(plan), fingerprint: expected });
}

function validateStepInput(step, contract, { now, replay }) {
  const s = step;
  if (!isObject(s.input)) throw invalid(`step ${s.stepId}.input must be an object`);
  if (Buffer.byteLength(canonical(s.input), 'utf8') > MAX_STEP_INPUT_BYTES) throw invalid(`step ${s.stepId} input exceeds ${MAX_STEP_INPUT_BYTES} bytes`, 'objective_plan_too_large');
  if (s.kind === 'verification') {
    if (Object.keys(s.input).length) throw invalid('verification step input must be empty', 'objective_plan_unknown_field');
    return;
  }
  exactKeys(s.input, [], ['evidenceRefs', 'capturedAt'], `step ${s.stepId}.input`);
  if (Object.hasOwn(s.input, 'evidenceRefs')) {
    boundedRefs(s.input.evidenceRefs);
    if (!Object.hasOwn(s.input, 'capturedAt')) throw invalid('evidenceRefs require capturedAt provenance', 'objective_plan_context_stale');
    timestamp(s.input.capturedAt, `step ${s.stepId}.input.capturedAt`);
    if (!replay && !evidenceFresh(s.input.capturedAt, now, contract.evidenceFreshnessMs)) throw invalid('captured context is stale or from the future', 'objective_plan_context_stale');
  } else if (Object.hasOwn(s.input, 'capturedAt')) {
    throw invalid('capturedAt requires evidenceRefs');
  }
}

/**
 * `scout_acquisition_intelligence_v1` is a STRUCTURE, not a label. Whatever
 * the envelope checks admit, a plan carrying this template name must be exactly
 * observe -> recommend -> verify with the reviewed capability, authority,
 * provider and dependency of each step, and an internal verifier that spends
 * nothing. Verify-only plans, authority substitutions and extra steps are
 * refused here. (v1 is all-required: there are no optional steps.)
 */
function assertReviewedTemplateShape(plan, stepById, contract) {
  const mismatch = (why) => invalid(`plan does not match the reviewed ${SCOUT_TEMPLATE} structure: ${why}`, 'objective_plan_template_mismatch');
  if (plan.steps.length !== SCOUT_TEMPLATE_SHAPE.length) throw mismatch(`expected exactly ${SCOUT_TEMPLATE_SHAPE.length} steps`);
  for (const shape of SCOUT_TEMPLATE_SHAPE) {
    const s = stepById.get(shape.stepId);
    if (!s) throw mismatch(`missing step ${shape.stepId}`);
    const policy = STEP_CAPABILITY_POLICY[shape.policy];
    if (s.specialist !== policy.specialist || s.capability !== policy.capability || s.kind !== policy.kind) throw mismatch(`step ${shape.stepId} capability`);
    if (s.authority !== shape.authority) throw mismatch(`step ${shape.stepId} authority must be ${shape.authority}`);
    if (s.provider !== policy.providers[0]) throw mismatch(`step ${shape.stepId} provider`);
    if (canonical(s.dependsOn) !== canonical(shape.dependsOn)) throw mismatch(`step ${shape.stepId} dependencies`);
    // Only the observe step carries captured context; nothing else may smuggle input.
    if (shape.stepId !== 'observe' && Object.keys(s.input).length) throw mismatch(`step ${shape.stepId} input must be empty`);
    const expectedCoverage = policy.kind === 'verification' ? contract.successPredicates : [];
    if (canonical(s.coversPredicates) !== canonical(expectedCoverage)) throw mismatch(`step ${shape.stepId} predicate coverage`);
    if (policy.kind === 'verification' && (s.retryBudget !== 0 || !Object.values(s.budget).every(v => v === 0))) {
      throw mismatch('the internal verifier must not hold retry or spend budget');
    }
  }
  if (plan.completion.verifierStepId !== SCOUT_TEMPLATE_VERIFIER_STEP) throw mismatch('completion verifier must be the verify step');
}

function assertAcyclic(steps) {
  const state = new Map();
  const deps = new Map(steps.map(s => [s.stepId, s.dependsOn]));
  const visit = (id) => {
    if (state.get(id) === 2) return;
    if (state.get(id) === 1) throw invalid('plan dependencies contain a cycle', 'objective_plan_cycle');
    state.set(id, 1);
    for (const d of deps.get(id) || []) visit(d);
    state.set(id, 2);
  };
  for (const id of deps.keys()) visit(id);
}
function ancestorsOf(id, byId, seen = new Set()) {
  for (const d of byId.get(id).dependsOn) if (!seen.has(d)) { seen.add(d); ancestorsOf(d, byId, seen); }
  return seen;
}
function deepFreeze(v) {
  if (v && typeof v === 'object' && !Object.isFrozen(v)) { Object.freeze(v); for (const k of Object.keys(v)) deepFreeze(v[k]); }
  return v;
}

/* ------------------------------------------------- pure child derivation */

/**
 * Child logical key. Package A's root key `objective:<id>:root` is frozen and
 * the objective id grammar is unrestricted, so a child key must be (a) in a
 * namespace no root key can occupy and (b) injective for hostile ids:
 *   - prefix `objective-step:` differs from `objective:` at index 9, so a child
 *     key can never equal any root key whatever the objective id contains;
 *   - the objective id is LENGTH-PREFIXED, and the step id (`^[a-z]...$`) holds
 *     no delimiter, so (objectiveId, revision, stepId) parses back uniquely.
 */
function stepLogicalKey(objectiveId, revision, stepId) {
  if (typeof objectiveId !== 'string' || !objectiveId.length) throw invalid('objectiveId must be a non-empty string', 'objective_plan_invalid');
  if (!Number.isSafeInteger(revision) || revision < 1) throw invalid('revision must be a positive integer', 'objective_plan_invalid');
  if (typeof stepId !== 'string' || !STEP_ID.test(stepId)) throw invalid('stepId must match ^[a-z][a-z0-9_]{0,31}$', 'objective_plan_step_id_invalid');
  return `objective-step:v1:${objectiveId.length}:${objectiveId}:r${revision}:${stepId}`;
}

/**
 * Pure derivation of P0-004 `accept` inputs, in dependency order. Dependency
 * task ids do not exist yet, so edges are expressed as canonical, sorted
 * `dependencyRefs` (logical keys); the later atomic persistence step resolves
 * them to ids. Children are mission-less and carry no authority beyond the
 * validated step. Same inputs always yield identical output.
 */
/** All four bindings are mandatory; a missing one is refused, a conflicting one is a mismatch code. */
function bindingsOf(args, allowed) {
  assertOptions(args, allowed, 'child derivation');
  const { plan, contract, tenantId, objectiveId, rootTaskId } = args;
  if (!isObject(plan)) throw new ObjectivePlanError('objective_plan_binding_required', 'plan binding is required');
  if (contract === null || typeof contract !== 'object' || Array.isArray(contract)) throw new ObjectivePlanError('objective_plan_binding_required', 'contract binding is required');
  requireBindings({ tenantId, objectiveId });
  if (typeof rootTaskId !== 'string') throw new ObjectivePlanError('objective_plan_binding_required', 'rootTaskId binding is required');
  return { plan, contract, tenantId, objectiveId, root: str(rootTaskId, 'rootTaskId') };
}

/**
 * Child inputs for a FRESH admission: validated against the explicit `now`.
 * Pure; derives only from the validated plan.
 */
function deriveChildTaskInputs(args = {}) {
  const { plan, contract, tenantId, objectiveId, root } = bindingsOf(args, ['plan', 'contract', 'tenantId', 'objectiveId', 'rootTaskId', 'now']);
  return markProvenance(childrenOf(validateObjectivePlan(plan, contract, { now: args.now, tenantId, objectiveId }), root), ADMISSION_VALIDATED);
}

/**
 * Deterministic reconstruction of children of a previously accepted plan
 * (no clock). Reconstruction is NOT evidence of persisted acceptance; PR-B2
 * must verify the stored admitted plan/root before relying on it.
 */
function reconstructChildTaskInputs(args = {}) {
  const { plan, contract, tenantId, objectiveId, root } = bindingsOf(args, ['plan', 'contract', 'tenantId', 'objectiveId', 'rootTaskId']);
  return markProvenance(childrenOf(reconstructObjectivePlan(plan, contract, { tenantId, objectiveId }), root), RECONSTRUCTED);
}

function childrenOf(valid, root) {
  const children = valid.steps.map(s => ({
    tenantId: valid.tenantId,
    objectiveId: valid.objectiveId,
    missionId: null,
    parentTaskId: root,
    logicalKey: stepLogicalKey(valid.objectiveId, valid.revision, s.stepId),
    specialist: s.specialist,
    executionScope: {
      kind: 'objective_orchestration', role: s.kind === 'verification' ? VERIFIER_SCOPE_ROLE : STEP_SCOPE_ROLE,
      missionOwnership: 'none', stepId: s.stepId, capability: s.capability,
    },
    immutableInput: {
      objectiveId: valid.objectiveId, planFingerprint: valid.fingerprint, contractFingerprint: valid.contractFingerprint,
      planRevision: valid.revision, stepId: s.stepId, kind: s.kind, capability: s.capability, authority: s.authority,
      provider: s.provider, budget: JSON.parse(JSON.stringify(s.budget)), coversPredicates: [...s.coversPredicates],
      input: JSON.parse(JSON.stringify(s.input)),
    },
    dependencyRefs: s.dependsOn.map(d => ({ kind: 'objective_step', stepId: d, logicalKey: stepLogicalKey(valid.objectiveId, valid.revision, d) })),
    dependencyTaskIds: [],
    deadlineAt: s.deadlineAt,
    retryBudget: s.retryBudget,
    acceptedEventDetail: { admission: 'objective_plan_step', planFingerprint: valid.fingerprint, stepId: s.stepId },
  }));
  // Invariant (pinned by tests, not re-checked at runtime): no child is ever
  // root-shaped, because no policy entry uses the root specialist or role.
  return Object.freeze(children.map(deepFreeze));
}

module.exports = {
  PLAN_SCHEMA_VERSION, SCOUT_TEMPLATE, MAX_PLAN_BYTES, MAX_STEP_INPUT_BYTES, MAX_EVIDENCE_REFS,
  STEP_CAPABILITY_POLICY, SCOUT_TEMPLATE_SHAPE, ObjectivePlanError,
  INTERNAL_VERIFIER_SPECIALIST, VERIFIER_SCOPE_ROLE, STEP_SCOPE_ROLE, isRootShaped,
  planningLimits, planningBudget, evidenceFresh,
  buildScoutPlan, canonicalizePlan, planFingerprint, validateObjectivePlan, reconstructObjectivePlan,
  deriveChildTaskInputs, reconstructChildTaskInputs, stepLogicalKey,
  planProvenance, assertAdmissionValidated, ADMISSION_VALIDATED, RECONSTRUCTED,
};
