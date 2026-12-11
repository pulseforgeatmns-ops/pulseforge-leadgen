'use strict';

/**
 * MAX-P0-005 Package B / B1-02 -- SpecialistSelection (pure).
 *
 * The ONE authoritative Package B capability / provider eligibility policy and
 * the pure function that applies it. It adds no registry, router or execution
 * path: candidates come from the existing callable `SpecialistCapabilityRegistry`
 * (`../specialistDelegation/CapabilityRegistry`), and the result is a decision
 * record, never a dispatch. No I/O, clock, randomness, persistence, model,
 * provider or specialist call lives here.
 *
 * Eligibility is the INTERSECTION of every applicable constraint, never a
 * union. A specialist is eligible for a request only if ALL hold:
 *   1. identity     - not an internal identity (root / internal verifier);
 *   2. policy       - the (specialist, capability) is in the closed policy below;
 *   3. registry     - it is a registered, callable registry entry;
 *   4. contract     - the specialist is approved AND in the contract allow-list;
 *   5. authority    - requested authority is in the policy, supported by the
 *                     registry entry, and not above the Package B ceiling;
 *   6. provider     - policy AND approved registry AND contract allow-list,
 *                     never retired/unknown/malformed;
 *   7. actions      - every requested action class is in policy, approved
 *                     registry AND contract (v1: none is approved).
 * Nothing the caller supplies (request fields, contract, registry entries)
 * can add to what the closed policy permits: they can only remove candidates.
 *
 * Fixture eligibility (`deterministic_fixture`) never authorizes a live
 * provider call, an external action, or independently verified evidence; the
 * result says so explicitly in `grants`.
 *
 * Contract / reporting rules (pinned by tests):
 *  - STRUCTURAL misuse (non-object request, unknown/accessor fields, missing or
 *    ill-typed tenant/objective/contract bindings) THROWS `SpecialistSelectionError`.
 *  - Everything else (missing/malformed capability, authority, provider,
 *    specialist, action classes, retired names, internal identities, no eligible
 *    candidate) returns a deterministic REFUSAL with machine-readable reasons and
 *    a `recommendation` (`refuse` or `escalate`). Nothing is ever substituted.
 *  - This module only RECOMMENDS escalation; it implements none.
 *
 * The internal verification identity (`max_objective_verifier`) and the root
 * identity (`max_objective`) are policy-known for plan validation but are NEVER
 * selectable, never a provider, and never carry external-action authority.
 */

const {
  APPROVED_PROVIDERS, APPROVED_SPECIALISTS, APPROVED_ACTION_CLASSES,
  canonical, fingerprint, validateObjectiveContract,
} = require('./ObjectiveContract');
const { AUTHORITY_LEVELS, AUTHORITY_RANK } = require('../specialistDelegation/Types');
const { SpecialistCapabilityRegistry, createDefaultCapabilityRegistry, capabilityKey } = require('../specialistDelegation/CapabilityRegistry');
const { toMicro, BudgetValueError } = require('./ObjectiveBudget');

const SELECTION_SCHEMA_VERSION = 1;
const MAX_AUTHORITY = 'recommend'; // execute is never inferred; Package B never exceeds recommend
const ROOT_SPECIALIST = 'max_objective';
const INTERNAL_VERIFIER_SPECIALIST = 'max_objective_verifier';
const INTERNAL_VERIFIER_CAPABILITY = 'objective_verification';
const SCOUT_POLICY_KEY = 'scout:acquisition_intelligence';
const VERIFIER_POLICY_KEY = `${INTERNAL_VERIFIER_SPECIALIST}:${INTERNAL_VERIFIER_CAPABILITY}`;
const MAX_IDENTIFIER_LENGTH = 128;

class SpecialistSelectionError extends Error {
  constructor(code, message, status = 400) {
    super(message);
    this.name = 'SpecialistSelectionError';
    this.code = code;
    this.status = status;
  }
}
const fail = (code, message) => new SpecialistSelectionError(code, message);

function deepFreeze(value) {
  if (value && typeof value === 'object' && !Object.isFrozen(value)) {
    Object.freeze(value);
    for (const v of Object.values(value)) deepFreeze(v);
  }
  return value;
}

/**
 * THE closed eligibility policy. Anything not listed is not eligible.
 * `internal` entries exist only so plan validation can describe the internal
 * verification step; they are excluded from every selection path.
 * ObjectivePlan derives its step policy from this table (no second table).
 */
const ELIGIBILITY_POLICY = deepFreeze({
  [SCOUT_POLICY_KEY]: {
    specialist: 'scout', capability: 'acquisition_intelligence', kind: 'specialist', internal: false,
    authorities: ['observe', 'recommend'], providers: ['deterministic_fixture'], providerClass: 'fixture', actionClasses: [],
  },
  [VERIFIER_POLICY_KEY]: {
    specialist: INTERNAL_VERIFIER_SPECIALIST, capability: INTERNAL_VERIFIER_CAPABILITY, kind: 'verification', internal: true,
    authorities: ['observe'], providers: [null], providerClass: 'none', actionClasses: [],
  },
});

/** What a selection can NEVER grant, whatever the request says. */
const GRANTS = deepFreeze({ liveProviderCall: false, externalAction: false, independentlyVerifiedEvidence: false });

/* ------------------------------------------------------------ reason codes */

const REASON = deepFreeze({
  INTERNAL_IDENTITY: 'internal_identity_not_selectable',
  CAPABILITY_MISSING: 'capability_missing',
  CAPABILITY_MALFORMED: 'capability_malformed',
  SPECIALIST_MALFORMED: 'specialist_malformed',
  AUTHORITY_MISSING: 'authority_missing',
  AUTHORITY_MALFORMED: 'authority_malformed',
  AUTHORITY_UNKNOWN: 'authority_unknown',
  ACTION_CLASS_MALFORMED: 'action_class_malformed',
  ACTION_CLASS_UNAPPROVED: 'action_class_unmapped',
  RETIRED_IDENTIFIER: 'retired_identifier',
  POLICY_ABSENT: 'policy_absent',
  KIND_MISMATCH: 'kind_mismatch',
  REGISTRY_ABSENT: 'registry_absent',
  REGISTRY_NOT_CALLABLE: 'registry_not_callable',
  SPECIALIST_NOT_APPROVED: 'specialist_not_approved',
  CONTRACT_SPECIALIST_NOT_ALLOWED: 'specialist_not_in_contract',
  AUTHORITY_NOT_IN_POLICY: 'authority_not_in_policy',
  AUTHORITY_UNSUPPORTED_BY_REGISTRY: 'authority_unsupported_by_registry',
  AUTHORITY_EXCEEDS_CEILING: 'authority_exceeds_ceiling',
  PROVIDER_MALFORMED: 'provider_malformed',
  PROVIDER_RETIRED: 'provider_retired',
  PROVIDER_NOT_APPROVED: 'provider_not_approved',
  PROVIDER_NOT_IN_POLICY: 'provider_not_in_policy',
  PROVIDER_NOT_IN_CONTRACT: 'provider_not_in_contract',
  NO_CANDIDATE: 'no_candidate_for_capability',
  CAPABILITY_MISMATCH: 'capability_mismatch',
  SPECIALIST_NOT_REQUESTED: 'specialist_not_requested',
  ADAPTER_UNRESOLVABLE: 'adapter_unresolvable',
  TENANT_POLICY_BLOCKED: 'tenant_policy_blocked',
  PROVIDER_POLICY_UNSUPPORTED: 'provider_policy_unsupported',
  BUDGET_EXCEEDS_CAP: 'budget_exceeds_cap',
  BUDGET_MALFORMED: 'budget_malformed',
  AMBIGUOUS: 'ambiguous_eligible_candidates',
  NO_ELIGIBLE: 'no_eligible_specialist',
});

/* --------------------------------------------------------------- helpers */

const RETIRED = /anthropic|claude/i;
/** Strip format/zero-width characters and compatibility forms so disguised names are still labelled retired. */
function disguiseResistant(text) {
  return text.normalize('NFKC').replace(/[\p{Cf}\s_.\-]/gu, '');
}
const isRetiredName = (text) => typeof text === 'string' && (RETIRED.test(text) || RETIRED.test(disguiseResistant(text)));

const hasOwn = (o, k) => Object.prototype.hasOwnProperty.call(o, k);
const isPlain = (v) => !!v && typeof v === 'object' && !Array.isArray(v);

/** A bound identifier: trimmed non-empty string, or a safe integer rendered as text. Nothing else is coerced. */
function bindingText(v, name) {
  if (typeof v === 'number' && Number.isSafeInteger(v)) return String(v);
  if (typeof v !== 'string' || !v.trim() || v !== v.trim() || v.length > MAX_IDENTIFIER_LENGTH) {
    throw fail('specialist_selection_binding_required', `${name} binding is required (a trimmed non-empty string)`);
  }
  return v;
}

function identifier(v) {
  if (typeof v !== 'string' || !v || v !== v.trim() || v.length > MAX_IDENTIFIER_LENGTH || /[\u0000-\u001f\u007f]/.test(v)) return null;
  return v;
}

/** Point-in-time deep-frozen copy of the callable registry the package already ships. Malformed or duplicate entries fail closed. */
function registryEntriesOf(registry) {
  const seen = new Set();
  const out = registry.list().map((e) => {
    if (!isPlain(e) || identifier(e.specialist) === null || identifier(e.capability) === null || !Array.isArray(e.authoritySupported)) {
      throw fail('specialist_selection_registry_invalid', 'registry entry is malformed');
    }
    const key = capabilityKey(e.specialist, e.capability);
    if (seen.has(key)) throw fail('specialist_selection_registry_invalid', 'registry lists the same capability twice');
    seen.add(key);
    return { ...e, authoritySupported: [...e.authoritySupported] };
  });
  return deepFreeze(out);
}

let ADAPTER_NAMES = null;
/**
 * Adapter names actually wired in the existing delegation module (read lazily, once).
 * If they cannot be read, nothing is resolvable (fail closed) and nothing is cached.
 */
function registeredAdapters() {
  if (ADAPTER_NAMES) return ADAPTER_NAMES;
  try {
    const names = require('../specialistDelegation').registeredAdapterNames();
    if (!Array.isArray(names)) return new Set();
    ADAPTER_NAMES = new Set(names.filter(n => typeof n === 'string' && n));
    return ADAPTER_NAMES;
  } catch (_) { return new Set(); }
}
const adapterResolvable = (entry) => !!entry && entry.callable === true && typeof entry.adapter === 'string' && entry.adapter !== '' && registeredAdapters().has(entry.adapter);

function internalIdentity(specialist, capability) {
  const norm = (t) => (typeof t === 'string' ? disguiseResistant(t).toLowerCase() : '');
  const s = norm(specialist); const c = norm(capability);
  return s === norm(ROOT_SPECIALIST) || s === norm(INTERNAL_VERIFIER_SPECIALIST) || c === norm(INTERNAL_VERIFIER_CAPABILITY);
}

/* --------------------------------------------------------- shared evaluator */

/**
 * Evaluate ONE candidate against every constraint, collecting every violated
 * reason in the fixed constraint order (so refusals are fully explainable).
 * `provider === undefined` means "derive from the intersection".
 * `allowInternal` is used ONLY by plan validation to describe the internal
 * verification step; selection never sets it.
 */
function evaluateCandidate({ specialist, capability, kind, authority, provider, actionClasses = [], allowInternal = false, tenantPolicy = null }, contract, registryEntries) {
  const reasons = [];
  const found = typeof specialist === 'string' && typeof capability === 'string' && hasOwn(ELIGIBILITY_POLICY, `${specialist}:${capability}`) ? ELIGIBILITY_POLICY[`${specialist}:${capability}`] : null;
  const policy = found && found.specialist === specialist && found.capability === capability ? found : null;
  if (!policy) reasons.push(REASON.POLICY_ABSENT);
  else if (policy.internal && !allowInternal) reasons.push(REASON.INTERNAL_IDENTITY);
  else if (kind !== undefined && kind !== policy.kind) reasons.push(REASON.KIND_MISMATCH);

  const internal = !!(policy && policy.internal);
  const knownAuthority = typeof authority === 'string' && hasOwn(AUTHORITY_RANK, authority);
  if (!internal) {
    const entry = registryEntries.find(e => e.specialist === specialist && e.capability === capability) || null;
    if (!entry) reasons.push(REASON.REGISTRY_ABSENT);
    else if (entry.callable !== true) reasons.push(REASON.REGISTRY_NOT_CALLABLE);
    else if (!adapterResolvable(entry)) reasons.push(REASON.ADAPTER_UNRESOLVABLE);
    if (!APPROVED_SPECIALISTS.includes(specialist)) reasons.push(REASON.SPECIALIST_NOT_APPROVED);
    if (!contract.allowedSpecialists.includes(specialist)) reasons.push(REASON.CONTRACT_SPECIALIST_NOT_ALLOWED);
    if (!knownAuthority) reasons.push(REASON.AUTHORITY_NOT_IN_POLICY); // malformed or unknown is never permitted
    else {
      if (!policy || !policy.authorities.includes(authority)) reasons.push(REASON.AUTHORITY_NOT_IN_POLICY);
      if (!entry || !entry.authoritySupported.includes(authority)) reasons.push(REASON.AUTHORITY_UNSUPPORTED_BY_REGISTRY);
      if (AUTHORITY_RANK[authority] > AUTHORITY_RANK[MAX_AUTHORITY]) reasons.push(REASON.AUTHORITY_EXCEEDS_CEILING);
    }
  } else if (!knownAuthority || !policy.authorities.includes(authority) || AUTHORITY_RANK[authority] > AUTHORITY_RANK[MAX_AUTHORITY]) {
    reasons.push(REASON.AUTHORITY_NOT_IN_POLICY);
  }

  const providerSet = providerReasons(provider, policy, contract);
  reasons.push(...providerSet.reasons);
  if (!internal) reasons.push(...providerPolicyReasons(policy, contract, providerSet.provider));
  if (tenantPolicy && tenantBlocks(tenantPolicy, specialist, capability)) reasons.push(REASON.TENANT_POLICY_BLOCKED);

  const allowedActions = policy ? policy.actionClasses.filter(a => APPROVED_ACTION_CLASSES.includes(a) && contract.allowedActionClasses.includes(a)) : [];
  if (actionClasses.some(a => !allowedActions.includes(a))) reasons.push(REASON.ACTION_CLASS_UNAPPROVED);

  const finalProvider = reasons.length ? null : providerSet.provider;
  return { reasons, policy, provider: finalProvider };
}

/**
 * Package A's `providerPolicy` is an object whose VALUES must be approved providers; its KEYS have no
 * defined meaning there or in the approved specification. Package B therefore gives it exactly one
 * restrictive reading and refuses everything else:
 *   - `{}` (the default) constrains nothing;
 *   - an entry `"<specialist>:<capability>": "<provider>"` is a PIN, honoured only when the key is a
 *     non-internal entry of the closed eligibility policy and the value is already one of that entry's
 *     policy providers (and approved). A pin can only narrow: the candidate's provider must equal it.
 *   - any other entry (unknown key, internal key, provider outside the policy, non-string) makes EVERY
 *     specialist candidate ineligible (`provider_policy_unsupported`); it is never silently ignored.
 * It never adds a provider to `allowedProviders`, the closed policy or the approved set.
 */
function providerPolicyReasons(policy, contract, chosenProvider) {
  if (!policy) return [];
  const entries = Object.entries(contract.providerPolicy || {});
  const reasons = [];
  let pinned = null;
  for (const [key, value] of entries) {
    const target = hasOwn(ELIGIBILITY_POLICY, key) ? ELIGIBILITY_POLICY[key] : null;
    const supported = !!target && !target.internal && typeof value === 'string' && APPROVED_PROVIDERS.includes(value) && target.providers.includes(value);
    if (!supported) { reasons.push(REASON.PROVIDER_POLICY_UNSUPPORTED); continue; }
    if (key === `${policy.specialist}:${policy.capability}`) pinned = value;
  }
  if (!reasons.length && pinned !== null && chosenProvider !== null && chosenProvider !== pinned) reasons.push(REASON.PROVIDER_NOT_IN_CONTRACT);
  return [...new Set(reasons)];
}

/** A tenant policy can only remove candidates: blocked lists remove, allow lists intersect. It never adds. */
function tenantBlocks(tp, specialist, capability) {
  if (tp.blockedSpecialists.includes(specialist) || tp.blockedCapabilities.includes(capability)) return true;
  if (tp.allowedSpecialists !== null && !tp.allowedSpecialists.includes(specialist)) return true;
  if (tp.allowedCapabilities !== null && !tp.allowedCapabilities.includes(capability)) return true;
  return false;
}

function providerReasons(provider, policy, contract) {
  const reasons = [];
  if (!policy) return { reasons, provider: null };
  if (provider === undefined) {
    // Derived provider: the sorted intersection of policy, approved registry and contract.
    if (policy.providers.every(p => p === null)) return { reasons, provider: null };
    const derived = policy.providers.filter(p => typeof p === 'string' && APPROVED_PROVIDERS.includes(p) && contract.allowedProviders.includes(p)).sort();
    if (!derived.length) {
      reasons.push(policy.providers.some(p => typeof p === 'string' && APPROVED_PROVIDERS.includes(p)) ? REASON.PROVIDER_NOT_IN_CONTRACT : REASON.PROVIDER_NOT_APPROVED);
      return { reasons, provider: null };
    }
    return { reasons, provider: derived[0] };
  }
  if (provider === null) {
    if (!policy.providers.includes(null)) reasons.push(REASON.PROVIDER_MALFORMED);
    return { reasons, provider: null };
  }
  if (typeof provider !== 'string' || !provider || provider !== provider.trim()) { reasons.push(REASON.PROVIDER_MALFORMED); return { reasons, provider: null }; }
  if (isRetiredName(provider)) { reasons.push(REASON.PROVIDER_RETIRED); return { reasons, provider: null }; }
  if (!APPROVED_PROVIDERS.includes(provider)) reasons.push(REASON.PROVIDER_NOT_APPROVED);
  if (!policy.providers.includes(provider)) reasons.push(REASON.PROVIDER_NOT_IN_POLICY);
  if (!contract.allowedProviders.includes(provider)) reasons.push(REASON.PROVIDER_NOT_IN_CONTRACT);
  return { reasons, provider: reasons.length ? null : provider };
}

/** The ObjectivePlan error code each evaluator reason maps to (existing codes are preserved). */
const PLAN_CODE_BY_REASON = deepFreeze({
  [REASON.POLICY_ABSENT]: 'objective_plan_capability_unapproved',
  [REASON.INTERNAL_IDENTITY]: 'objective_plan_capability_unapproved',
  [REASON.KIND_MISMATCH]: 'objective_plan_capability_unapproved',
  [REASON.REGISTRY_ABSENT]: 'objective_plan_specialist_unapproved',
  [REASON.REGISTRY_NOT_CALLABLE]: 'objective_plan_specialist_unapproved',
  [REASON.SPECIALIST_NOT_APPROVED]: 'objective_plan_specialist_unapproved',
  [REASON.CONTRACT_SPECIALIST_NOT_ALLOWED]: 'objective_plan_specialist_unapproved',
  [REASON.ADAPTER_UNRESOLVABLE]: 'objective_plan_specialist_unapproved',
  [REASON.TENANT_POLICY_BLOCKED]: 'objective_plan_specialist_unapproved',
  [REASON.PROVIDER_POLICY_UNSUPPORTED]: 'objective_plan_provider_unapproved',
  [REASON.PROVIDER_MALFORMED]: 'objective_plan_provider_unapproved',
  [REASON.PROVIDER_RETIRED]: 'objective_plan_provider_retired',
  [REASON.PROVIDER_NOT_APPROVED]: 'objective_plan_provider_unapproved',
  [REASON.PROVIDER_NOT_IN_POLICY]: 'objective_plan_provider_unapproved',
  [REASON.PROVIDER_NOT_IN_CONTRACT]: 'objective_plan_provider_unapproved',
  [REASON.AUTHORITY_NOT_IN_POLICY]: 'objective_plan_authority_exceeded',
  [REASON.AUTHORITY_UNSUPPORTED_BY_REGISTRY]: 'objective_plan_authority_exceeded',
  [REASON.AUTHORITY_EXCEEDS_CEILING]: 'objective_plan_authority_exceeded',
  [REASON.ACTION_CLASS_UNAPPROVED]: 'objective_plan_action_unapproved',
});

const DEFAULT_REGISTRY_ENTRIES = registryEntriesOf(createDefaultCapabilityRegistry());

/**
 * Used by ObjectivePlan to validate one step against the SAME policy and the
 * SAME evaluator that selection uses. Order of reasons mirrors the original
 * plan checks (capability, specialist, authority-group, provider) and the
 * plan reports the FIRST failure in its historical order.
 */
function evaluateStepEligibility(step, contract) {
  const { reasons } = evaluateCandidate({
    specialist: step.specialist, capability: step.capability, kind: step.kind,
    authority: step.authority, provider: step.provider === undefined ? null : step.provider, allowInternal: true,
  }, contract, DEFAULT_REGISTRY_ENTRIES);
  const order = ['objective_plan_capability_unapproved', 'objective_plan_specialist_unapproved', 'objective_plan_provider_unapproved', 'objective_plan_provider_retired', 'objective_plan_authority_exceeded', 'objective_plan_action_unapproved'];
  const codes = [...new Set(reasons.map(r => PLAN_CODE_BY_REASON[r]))];
  codes.sort((a, b) => order.indexOf(a) - order.indexOf(b));
  return { eligible: reasons.length === 0, reasons, planCode: codes[0] || null };
}

/* -------------------------------------------------------------- selection */

const REQUEST_REQUIRED = Object.freeze(['tenantId', 'objectiveId', 'contract']);
const REQUEST_OPTIONAL = Object.freeze(['capability', 'authority', 'provider', 'specialist', 'actionClasses', 'tenantPolicy', 'budget']);
const TENANT_POLICY_FIELDS = Object.freeze(['blockedSpecialists', 'blockedCapabilities', 'allowedSpecialists', 'allowedCapabilities']);

/** Read each own data property exactly once. Accessors, inherited and unknown fields are structural misuse. */
function snapshotRequest(request) {
  if (!isPlain(request)) throw fail('specialist_selection_request_invalid', 'selection request must be an object');
  const proto = Object.getPrototypeOf(request);
  if (proto !== Object.prototype && proto !== null) throw fail('specialist_selection_request_invalid', 'selection request must be a plain object');
  const out = {};
  for (const key of Reflect.ownKeys(request)) {
    if (typeof key !== 'string' || (!REQUEST_REQUIRED.includes(key) && !REQUEST_OPTIONAL.includes(key))) {
      throw fail('specialist_selection_field_unknown', `selection does not accept field: ${String(key)}`);
    }
    const desc = Object.getOwnPropertyDescriptor(request, key);
    if (!desc || !('value' in desc)) throw fail('specialist_selection_request_invalid', `field ${key} must be a plain data property`);
    out[key] = desc.value;
  }
  for (const key of REQUEST_REQUIRED) if (!hasOwn(out, key)) throw fail('specialist_selection_binding_required', `${key} binding is required`);
  return out;
}

function verifiedContract(contract) {
  if (!isPlain(contract)) throw fail('specialist_selection_binding_required', 'contract binding is required');
  try {
    // Re-validated, never trusted: an unvalidated or mutated shape cannot widen anything.
    return validateObjectiveContract(contract, { allowExpired: true });
  } catch (e) {
    throw fail('specialist_selection_contract_invalid', `contract failed validation: ${e && e.code ? e.code : 'invalid'}`);
  }
}

/** Structural: a tenant policy is a closed plain object of identifier lists. Anything else throws. */
function normalizeTenantPolicy(raw) {
  const bad = (m) => fail('specialist_selection_tenant_policy_invalid', m);
  if (!isPlain(raw)) throw bad('tenantPolicy must be a plain object');
  const proto = Object.getPrototypeOf(raw);
  if (proto !== Object.prototype && proto !== null) throw bad('tenantPolicy must be a plain object');
  const out = { blockedSpecialists: [], blockedCapabilities: [], allowedSpecialists: null, allowedCapabilities: null };
  for (const key of Reflect.ownKeys(raw)) {
    if (typeof key !== 'string' || !TENANT_POLICY_FIELDS.includes(key)) throw bad(`tenantPolicy does not accept field: ${String(key)}`);
    const desc = Object.getOwnPropertyDescriptor(raw, key);
    if (!desc || !('value' in desc)) throw bad(`tenantPolicy.${key} must be a plain data property`);
    const v = desc.value;
    if (!Array.isArray(v) || v.length > 64 || v.some(x => identifier(x) === null)) throw bad(`tenantPolicy.${key} must be a list of identifiers`);
    out[key] = [...new Set(v)].sort();
  }
  return out;
}

/**
 * Static budget check against the contract caps only (no reservation, no write).
 * Unknown dimension or amount above cap => budget_exceeds_cap; equal to cap is accepted.
 */
function budgetReasons(raw, contract) {
  const reasons = []; const normalized = {};
  if (!isPlain(raw)) return { reasons: [REASON.BUDGET_MALFORMED], normalized };
  const proto = Object.getPrototypeOf(raw);
  if (proto !== Object.prototype && proto !== null) return { reasons: [REASON.BUDGET_MALFORMED], normalized };
  for (const dim of Reflect.ownKeys(raw).sort((a, b) => String(a).localeCompare(String(b)))) {
    const desc = typeof dim === 'string' ? Object.getOwnPropertyDescriptor(raw, dim) : null;
    if (!desc || !('value' in desc) || identifier(dim) === null) { reasons.push(REASON.BUDGET_MALFORMED); continue; }
    let amount;
    try { amount = toMicro(desc.value); } catch (e) { if (e instanceof BudgetValueError) { reasons.push(REASON.BUDGET_MALFORMED); continue; } throw e; }
    normalized[dim] = desc.value;
    if (!hasOwn(contract.budget.caps, dim)) { reasons.push(REASON.BUDGET_EXCEEDS_CAP); continue; }
    let cap;
    try { cap = toMicro(contract.budget.caps[dim]); } catch (e) { if (e instanceof BudgetValueError) { reasons.push(REASON.BUDGET_MALFORMED); continue; } throw e; }
    if (amount > cap) reasons.push(REASON.BUDGET_EXCEEDS_CAP);
  }
  return { reasons: [...new Set(reasons)], normalized };
}

function normalizeRequest(snap, contract) {
  const reasons = [];
  const norm = { capability: null, authority: null, provider: undefined, specialist: undefined, actionClasses: [] };

  if (!hasOwn(snap, 'capability') || snap.capability === undefined) reasons.push(REASON.CAPABILITY_MISSING);
  else if (identifier(snap.capability) === null) reasons.push(REASON.CAPABILITY_MALFORMED);
  else norm.capability = snap.capability;

  if (!hasOwn(snap, 'authority') || snap.authority === undefined) reasons.push(REASON.AUTHORITY_MISSING);
  else if (typeof snap.authority !== 'string' || identifier(snap.authority) === null) reasons.push(REASON.AUTHORITY_MALFORMED);
  else if (!AUTHORITY_LEVELS.includes(snap.authority)) reasons.push(REASON.AUTHORITY_UNKNOWN);
  else norm.authority = snap.authority;

  if (hasOwn(snap, 'specialist') && snap.specialist !== undefined) {
    if (identifier(snap.specialist) === null) reasons.push(REASON.SPECIALIST_MALFORMED);
    else norm.specialist = snap.specialist;
  }

  if (hasOwn(snap, 'provider') && snap.provider !== undefined) norm.provider = snap.provider; // judged per candidate

  if (hasOwn(snap, 'actionClasses') && snap.actionClasses !== undefined) {
    if (!Array.isArray(snap.actionClasses) || snap.actionClasses.some(a => identifier(a) === null)) reasons.push(REASON.ACTION_CLASS_MALFORMED);
    else norm.actionClasses = [...new Set(snap.actionClasses)].sort();
  }

  norm.tenantPolicy = null;
  if (hasOwn(snap, 'tenantPolicy') && snap.tenantPolicy !== undefined) norm.tenantPolicy = normalizeTenantPolicy(snap.tenantPolicy);

  norm.budget = {};
  if (hasOwn(snap, 'budget') && snap.budget !== undefined) {
    const b = budgetReasons(snap.budget, contract);
    reasons.push(...b.reasons);
    norm.budget = b.normalized;
  }

  if (isRetiredName(snap.specialist) || isRetiredName(snap.capability)) reasons.push(REASON.RETIRED_IDENTIFIER);
  if (internalIdentity(snap.specialist, snap.capability)) reasons.push(REASON.INTERNAL_IDENTITY);
  return { norm, reasons };
}

/**
 * `escalate` only when every violated constraint is one an operator can lawfully amend through the
 * existing contract-amendment path (contract allow-lists). Code-level policy, registry, authority,
 * provider-approval, retired/internal and malformed-input refusals are plain `refuse`.
 * This module recommends; it never escalates.
 */
const OPERATOR_AMENDABLE = deepFreeze([REASON.CONTRACT_SPECIALIST_NOT_ALLOWED, REASON.PROVIDER_NOT_IN_CONTRACT]);
function recommendationFor(reasons) {
  const detail = reasons.filter(r => r !== REASON.NO_ELIGIBLE);
  return detail.length > 0 && detail.every(r => OPERATOR_AMENDABLE.includes(r)) ? 'escalate' : 'refuse';
}

function build(body) {
  const withGrants = { schemaVersion: SELECTION_SCHEMA_VERSION, grants: GRANTS, ...body };
  return deepFreeze({ ...withGrants, fingerprint: fingerprint(withGrants) });
}

/**
 * Exactly one eligible candidate may be selected. More than one is unexpected under the closed policy
 * (one specialist per capability) and has no approved ranking policy, so it fails closed.
 */
function resolveSingleEligible(eligible) {
  if (eligible.length === 1) return { chosen: eligible[0], ambiguous: false };
  return { chosen: null, ambiguous: eligible.length > 1 };
}

/**
 * Final step: exactly one eligible candidate yields a selection; more than one is refused as ambiguous.
 * INTERNAL (D1): deliberately not exported — it mints `selected` records from candidates the CALLER
 * claims were judged, so exposing it would let any module mint an apparently authorized selection.
 */
function decideAmongEligible({ binding, requested, norm, registryEntries, explanationCandidates, refuse }, eligible) {
  const { chosen, ambiguous } = resolveSingleEligible(eligible);
  if (ambiguous) return refuse([REASON.AMBIGUOUS], explanationCandidates);
  return build({
    decision: 'selected', binding, requested, reason: null, reasons: [], recommendation: null,
    selection: {
      specialist: chosen.specialist, capability: chosen.capability, authority: norm.authority,
      provider: chosen.provider, providerClass: ELIGIBILITY_POLICY[capabilityKey(chosen.specialist, chosen.capability)].providerClass,
      kind: 'specialist', adapter: (registryEntries.find(e => e.specialist === chosen.specialist && e.capability === chosen.capability) || {}).adapter || null,
    },
    explanation: { constraintOrder: CONSTRAINT_ORDER, candidates: explanationCandidates },
  });
}

function makeSelector(registryEntries) {
  return function selectSpecialist(request) {
    const snap = snapshotRequest(request);
    const binding = {
      tenantId: bindingText(snap.tenantId, 'tenantId'),
      objectiveId: bindingText(snap.objectiveId, 'objectiveId'),
    };
    const contract = verifiedContract(snap.contract);
    binding.contractFingerprint = fingerprint(contract);
    const { norm, reasons: requestReasons } = normalizeRequest(snap, contract);
    const requested = {
      capability: norm.capability, authority: norm.authority, specialist: norm.specialist === undefined ? null : norm.specialist,
      provider: norm.provider === undefined ? null : norm.provider, actionClasses: norm.actionClasses, tenantPolicy: norm.tenantPolicy, budget: norm.budget,
    };

    const refuse = (reasons, candidates = []) => build({
      decision: 'refused', binding, requested, reason: reasons[0], reasons: [...new Set(reasons)],
      recommendation: recommendationFor([...new Set(reasons)]), selection: null, explanation: { constraintOrder: CONSTRAINT_ORDER, candidates },
    });

    if (requestReasons.length) return refuse(requestReasons);

    // Dormant registry entries cannot affect an unrelated selection or its explanation.
    // Keep one when its capability was requested so refusal remains explainable.
    const keys = new Map();
    for (const e of registryEntries) {
      if (e.callable !== true && e.capability !== norm.capability) continue;
      keys.set(capabilityKey(e.specialist, e.capability), { specialist: e.specialist, capability: e.capability });
    }
    for (const p of Object.values(ELIGIBILITY_POLICY)) if (!p.internal) keys.set(capabilityKey(p.specialist, p.capability), { specialist: p.specialist, capability: p.capability });
    const candidates = [...keys.entries()].sort(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0)).map(([, v]) => v);

    const evaluated = candidates.map((c) => {
      const r = evaluateCandidate({ ...c, authority: norm.authority, provider: norm.provider, actionClasses: norm.actionClasses, tenantPolicy: norm.tenantPolicy }, contract, registryEntries);
      const relevant = c.capability === norm.capability && (norm.specialist === undefined || c.specialist === norm.specialist);
      const rejected = [...new Set([
        ...(c.capability !== norm.capability ? [REASON.CAPABILITY_MISMATCH] : []),
        ...(c.capability === norm.capability && norm.specialist !== undefined && c.specialist !== norm.specialist ? [REASON.SPECIALIST_NOT_REQUESTED] : []),
        ...r.reasons,
      ])];
      return { specialist: c.specialist, capability: c.capability, relevant, eligible: rejected.length === 0, rejected, provider: r.provider };
    });
    const explanationCandidates = evaluated.map(({ provider, relevant, eligible, rejected, ...rest }) => ({
      ...rest, eligible, verdict: eligible ? 'eligible' : 'rejected', reason: eligible ? 'eligible' : rejected[0], rejected,
    }));
    const eligible = evaluated.filter(e => e.eligible);
    const relevant = evaluated.filter(e => e.relevant);

    if (!eligible.length) {
      const all = [...new Set(relevant.flatMap(e => e.rejected))];
      return refuse([REASON.NO_ELIGIBLE, ...(relevant.length ? all : [REASON.NO_CANDIDATE])], explanationCandidates);
    }
    return decideAmongEligible({ binding, requested, norm, registryEntries, explanationCandidates, refuse }, eligible);
  };
}

const CONSTRAINT_ORDER = deepFreeze(['identity', 'policy', 'registry_callable', 'contract_specialist', 'authority', 'provider', 'action_class']);

/**
 * Select the least-authority eligible specialist for one capability under one
 * contract. Deterministic and pure. Uses the package's default callable registry.
 */
const selectSpecialist = makeSelector(DEFAULT_REGISTRY_ENTRIES);

/**
 * Selector over an explicitly supplied registry instance. A registry can only REMOVE
 * candidates (callable / authoritySupported are intersected with the closed policy);
 * it can never add one. Exposed for tests of registry absence and non-callable entries;
 * production code uses `selectSpecialist`.
 */
function createSpecialistSelector(options = {}) {
  if (!isPlain(options) || Reflect.ownKeys(options).some(k => k !== 'registry')) throw fail('specialist_selection_request_invalid', 'createSpecialistSelector accepts only { registry }');
  const desc = Object.getOwnPropertyDescriptor(options, 'registry');
  const registry = desc && 'value' in desc ? desc.value : undefined;
  if (!(registry instanceof SpecialistCapabilityRegistry)) throw fail('specialist_selection_request_invalid', 'a SpecialistCapabilityRegistry is required');
  return makeSelector(registryEntriesOf(registry));
}

/**
 * Consumer-side authenticity check (D1, MAX-P0-005 PR-B1-R1).
 *
 * A selection fingerprint is an UNKEYED digest: anyone can recompute it, so it proves integrity only,
 * never that this evaluator produced the record. The result is therefore RE-DERIVED from authoritative
 * inputs the consumer holds (tenant, objective, validated contract, tenant policy) plus the request the
 * result records, using the same shared evaluator, and accepted only when the re-derived record is
 * identical. A forged `selected` record (wrong specialist, widened authority, fabricated provider,
 * ineligible candidate, tampered explanation) cannot survive this. No signing, no new policy registry.
 *
 * `tenantPolicy` is REQUIRED (explicit `null` = the tenant imposes none): the consumer, not the result,
 * is the authority on tenant policy. Results are produced against the default callable registry or a
 * registry that can only remove candidates, so a `selected` result re-derives identically here.
 */
function assertSelectionBinding(result, options) {
  if (!isPlain(options) || !hasOwn(options, 'tenantPolicy')) throw fail('specialist_selection_tenant_policy_required', 'assertSelectionBinding requires an explicit tenantPolicy (null when none)');
  const { tenantId, objectiveId, contract } = options;
  if (!isPlain(result) || result.schemaVersion !== SELECTION_SCHEMA_VERSION || !isPlain(result.binding) || typeof result.fingerprint !== 'string') {
    throw fail('specialist_selection_result_invalid', 'not a selection result');
  }
  const { fingerprint: claimed, ...body } = result;
  if (fingerprint(JSON.parse(JSON.stringify(body))) !== claimed) throw fail('specialist_selection_fingerprint_mismatch', 'selection result was altered');
  if (result.binding.tenantId !== bindingText(tenantId, 'tenantId')) throw fail('specialist_selection_tenant_mismatch', 'selection belongs to another tenant');
  if (result.binding.objectiveId !== bindingText(objectiveId, 'objectiveId')) throw fail('specialist_selection_objective_mismatch', 'selection belongs to another objective');
  const verified = verifiedContract(contract);
  if (result.binding.contractFingerprint !== fingerprint(verified)) throw fail('specialist_selection_contract_mismatch', 'selection was made under another contract');
  if (canonical(result.grants) !== canonical(GRANTS)) throw fail('specialist_selection_result_invalid', 'selection grants are not the fixed no-grant record');

  // Authoritative tenant policy: the recorded one must equal what the consumer holds.
  const authoritativePolicy = options.tenantPolicy === null ? null : normalizeTenantPolicy(options.tenantPolicy);
  if (canonical(result.requested && result.requested.tenantPolicy === undefined ? null : (result.requested || {}).tenantPolicy) !== canonical(authoritativePolicy)) {
    throw fail('specialist_selection_tenant_policy_mismatch', 'selection was made under a different tenant policy');
  }
  // Re-derive from the recorded request under the authoritative inputs.
  const rq = result.requested;
  if (!isPlain(rq)) throw fail('specialist_selection_result_invalid', 'selection request record is missing');
  const request = { tenantId, objectiveId, contract: verified };
  if (typeof rq.capability === 'string') request.capability = rq.capability;
  if (typeof rq.authority === 'string') request.authority = rq.authority;
  if (rq.specialist !== null && rq.specialist !== undefined) request.specialist = rq.specialist;
  if (rq.provider !== null && rq.provider !== undefined) request.provider = rq.provider;
  if (rq.actionClasses !== null && rq.actionClasses !== undefined) request.actionClasses = rq.actionClasses;
  if (options.tenantPolicy !== null) request.tenantPolicy = options.tenantPolicy; // raw: the selector normalizes it itself
  if (isPlain(rq.budget) && Object.keys(rq.budget).length) request.budget = rq.budget;
  let rederived;
  try { rederived = selectSpecialist(request); } catch (e) { throw fail('specialist_selection_result_forged', 'selection could not be re-derived from its recorded request'); }
  if (rederived.fingerprint !== claimed || canonical(rederived) !== canonical(JSON.parse(JSON.stringify(result)))) {
    throw fail('specialist_selection_result_forged', 'selection does not match the shared evaluator for its recorded request');
  }
  return result;
}

module.exports = {
  SELECTION_SCHEMA_VERSION, MAX_AUTHORITY, ROOT_SPECIALIST, INTERNAL_VERIFIER_SPECIALIST, INTERNAL_VERIFIER_CAPABILITY,
  SCOUT_POLICY_KEY, VERIFIER_POLICY_KEY, ELIGIBILITY_POLICY, GRANTS, REASON, CONSTRAINT_ORDER, PLAN_CODE_BY_REASON, OPERATOR_AMENDABLE,
  SpecialistSelectionError, selectSpecialist, createSpecialistSelector, assertSelectionBinding, evaluateStepEligibility, resolveSingleEligible,
};
