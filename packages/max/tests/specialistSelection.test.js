'use strict';

/**
 * MAX-P0-005 Package B / B1-02 -- behavioral regressions for SpecialistSelection.
 * Criterion tags B2-01..B2-10 are the AUTHORITATIVE criteria of section 5 of the revised
 * MAX-P0-005-PACKAGE-B-PLAN.md:
 *   B2-01 positive Scout selection at observe/recommend; explanation lists every considered candidate
 *   B2-02 unavailable rejected: non-callable, unknown capability, unresolvable adapter
 *   B2-03 callable specialists outside the contract (paige, test_intelligence) rejected despite tenant policy
 *   B2-04 unsupported authority, no silent downgrade, unmapped action classes
 *   B2-05 provider outside contract/profile, retired variants, malformed; zero network or meter calls
 *   B2-06 supplied tenant policy can only narrow
 *   B2-07 determinism; selection + explanation fingerprint invariant under registry permutation
 *   B2-08 explicit no_eligible_specialist with rejected candidates and reasons
 *   B2-09 static budget validation (unknown dimension / above cap rejected, == cap accepted, no writes)
 *   B2-10 authoritative callable registry; no competing capability table
 * Additional tags: B1-02-PROVIDER-POLICY (contract providerPolicy), B1-02-AMBIGUITY, B1-02-SEAM
 * (createSpecialistSelector), B1-02-BIND, B1-02-INTERNAL, B1-02-INJECT, B1-02-PURITY, B1-02-RECOMMEND,
 * B1-02-REQUEST. Every negative case asserts the specific reason, so a removed guard fails here.
 */

const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');

const C = require('../objectiveOrchestration/ObjectiveContract');
const P = require('../objectiveOrchestration/ObjectivePlan');
const S = require('../objectiveOrchestration/SpecialistSelection');
const { SpecialistCapabilityRegistry, createDefaultCapabilityRegistry } = require('../specialistDelegation/CapabilityRegistry');

const HOUR = 3600 * 1000;
function contractInput(over = {}) {
  const t = Date.now();
  return {
    successPredicates: ['lead_list_ready', 'evidence_verified'],
    allowedSpecialists: ['scout'], allowedProviders: ['deterministic_fixture'],
    evidenceFreshnessMs: 60_000, deadlineAt: new Date(t + HOUR).toISOString(),
    plan: { maxSteps: 5, maxChildren: 5, maxReplans: 2, maxRetries: 4 },
    budget: { caps: { usd: 1, calls: 10 } }, wakeConditions: ['objective_accepted'],
    verification: { initialPollMs: 5000, maxPollMs: 60_000, maxAttempts: 3, backoffMultiplier: 2, deadlineAt: new Date(t + HOUR / 2).toISOString() },
    escalationPolicy: 'operator', ...over,
  };
}
const contract = (over) => C.validateObjectiveContract(contractInput(over));
const req = (over = {}, c = contract()) => ({ tenantId: 't1', objectiveId: 'o1', contract: c, capability: 'acquisition_intelligence', authority: 'observe', ...over });
const sel = (over, c) => S.selectSpecialist(req(over, c));
function threw(code, fn) {
  assert.throws(fn, (e) => { assert.ok(e instanceof S.SpecialistSelectionError, `expected SpecialistSelectionError, got ${e && e.name}: ${e && e.message}`); assert.equal(e.code, code, `${e.code}: ${e.message}`); return true; });
}
function refusedWith(result, reason, recommendation) {
  assert.equal(result.decision, 'refused', JSON.stringify(result.reasons));
  assert.ok(result.reasons.includes(reason), `expected ${reason} in ${JSON.stringify(result.reasons)}`);
  assert.equal(result.selection, null);
  if (recommendation) assert.equal(result.recommendation, recommendation);
}
function registryWith(entries) {
  const r = new SpecialistCapabilityRegistry([]);
  for (const e of entries) r.register(e);
  return r;
}
const defaultEntries = () => createDefaultCapabilityRegistry().list().map(e => ({ ...e, authoritySupported: [...e.authoritySupported] }));

/* ----------------------------------------------------------------- B2-01 */

test('B2-01 default selection derives scout from the existing callable registry', () => {
  const r = sel();
  assert.equal(r.decision, 'selected');
  assert.equal(r.selection.specialist, 'scout');
  assert.equal(r.selection.capability, 'acquisition_intelligence');
  assert.equal(r.selection.provider, 'deterministic_fixture');
  assert.equal(r.selection.providerClass, 'fixture');
  assert.equal(r.selection.authority, 'observe');
  assert.equal(r.reason, null);
  assert.equal(r.recommendation, null);
});

test('B2-02 registry absence: a registry without the entry makes the specialist ineligible', () => {
  const none = S.createSpecialistSelector({ registry: new SpecialistCapabilityRegistry([]) });
  const r = none(req());
  refusedWith(r, S.REASON.REGISTRY_ABSENT);
  assert.equal(r.reason, S.REASON.NO_ELIGIBLE);
  assert.equal(r.recommendation, 'refuse');
});

test('B2-02 a non-callable registry entry is not eligible', () => {
  const entries = defaultEntries().map(e => (e.specialist === 'scout' && e.capability === 'acquisition_intelligence' ? { ...e, callable: false } : e));
  const reg = new SpecialistCapabilityRegistry(entries);
  const r = S.createSpecialistSelector({ registry: reg })(req());
  refusedWith(r, S.REASON.REGISTRY_NOT_CALLABLE);
});

test('B2-04 a registry can only remove candidates: authority it does not support is refused, never added', () => {
  const entries = defaultEntries().map(e => (e.specialist === 'scout' && e.capability === 'acquisition_intelligence' ? { ...e, authoritySupported: ['observe'] } : e));
  const reg = new SpecialistCapabilityRegistry(entries);
  const pick = S.createSpecialistSelector({ registry: reg });
  assert.equal(pick(req({ authority: 'observe' })).decision, 'selected');
  refusedWith(pick(req({ authority: 'recommend' })), S.REASON.AUTHORITY_UNSUPPORTED_BY_REGISTRY);
});

test('B2-10 a registry entry for a specialist the policy does not know cannot become eligible', () => {
  const entries = [...defaultEntries(), { specialist: 'mallory', capability: 'acquisition_intelligence', callable: true, authoritySupported: ['observe', 'recommend'], adapter: 'mallory_adapter' }];
  const reg = registryWith([]);
  for (const e of entries) { try { reg.register(e); } catch (_) { /* registry may refuse; that is also fine */ } }
  const c = contract({ allowedSpecialists: ['scout'] });
  const r = S.createSpecialistSelector({ registry: reg })(req({ specialist: 'mallory' }, c));
  assert.equal(r.decision, 'refused');
  assert.ok(r.reasons.includes(S.REASON.POLICY_ABSENT) || r.reasons.includes(S.REASON.NO_CANDIDATE) || r.reasons.includes(S.REASON.SPECIALIST_NOT_APPROVED), JSON.stringify(r.reasons));
});

test('B2-10 createSpecialistSelector requires a real registry instance', () => {
  threw('specialist_selection_request_invalid', () => S.createSpecialistSelector({ registry: { list: () => [] } }));
  threw('specialist_selection_request_invalid', () => S.createSpecialistSelector());
});

/* ----------------------------------------------------------------- B2-02 */

test('B2-10 ObjectivePlan.STEP_CAPABILITY_POLICY is the SAME object as the selection policy', () => {
  assert.equal(P.STEP_CAPABILITY_POLICY, S.ELIGIBILITY_POLICY);
  assert.ok(Object.isFrozen(S.ELIGIBILITY_POLICY));
  assert.deepEqual(Object.keys(S.ELIGIBILITY_POLICY).sort(), [S.SCOUT_POLICY_KEY, S.VERIFIER_POLICY_KEY].sort());
});

test('B2-10 the policy is deeply frozen and cannot be widened at runtime', () => {
  assert.throws(() => { 'use strict'; S.ELIGIBILITY_POLICY[S.SCOUT_POLICY_KEY].authorities.push('execute'); }, TypeError);
  assert.throws(() => { 'use strict'; S.ELIGIBILITY_POLICY[S.SCOUT_POLICY_KEY].providers.push('openai'); }, TypeError);
  assert.throws(() => { 'use strict'; S.ELIGIBILITY_POLICY.evil = {}; }, TypeError);
  assert.equal(sel({ authority: 'execute' }).decision, 'refused');
});

test('B2-10 every step of a built plan agrees with selection (plan and selection share one evaluator)', () => {
  const c = contract();
  const plan = P.buildScoutPlan({ tenantId: 't1', objectiveId: 'o1', contract: c, context: { evidenceRefs: ['a', 'b', 'c'], capturedAt: new Date(Date.now() - 1000).toISOString() }, now: Date.now() });
  for (const step of plan.steps) {
    const e = S.evaluateStepEligibility(step, c);
    assert.equal(e.eligible, true, `${step.stepId}: ${JSON.stringify(e.reasons)}`);
    if (step.kind === 'specialist') {
      const r = S.selectSpecialist(req({ capability: step.capability, authority: step.authority, specialist: step.specialist }, c));
      assert.equal(r.decision, 'selected', step.stepId);
      assert.equal(r.selection.specialist, step.specialist);
    }
  }
});

test('B2-10 plan error codes are preserved through the consolidation mapping', () => {
  const c = contract();
  const step = (over) => ({ specialist: 'scout', capability: 'acquisition_intelligence', kind: 'specialist', authority: 'observe', provider: 'deterministic_fixture', ...over });
  assert.equal(S.evaluateStepEligibility(step({ capability: 'nope' }), c).planCode, 'objective_plan_capability_unapproved');
  assert.equal(S.evaluateStepEligibility(step({ specialist: 'paige', capability: 'social_content' }), c).planCode, 'objective_plan_capability_unapproved');
  assert.equal(S.evaluateStepEligibility(step({ authority: 'execute' }), c).planCode, 'objective_plan_authority_exceeded');
  assert.equal(S.evaluateStepEligibility(step({ provider: 'anthropic' }), c).planCode, 'objective_plan_provider_retired');
  assert.equal(S.evaluateStepEligibility(step({ provider: 'openai' }), c).planCode, 'objective_plan_provider_unapproved');
  assert.equal(S.evaluateStepEligibility(step({}), contract({ allowedSpecialists: ['scout'] })).eligible, true);
  for (const reason of Object.values(S.REASON)) {
    if (['capability_missing', 'capability_malformed', 'specialist_malformed', 'authority_missing', 'authority_malformed', 'authority_unknown', 'action_class_malformed', 'retired_identifier', 'no_candidate_for_capability', 'no_eligible_specialist', 'capability_mismatch', 'specialist_not_requested', 'budget_exceeds_cap', 'budget_malformed', 'ambiguous_eligible_candidates'].includes(reason)) continue;
    assert.ok(S.PLAN_CODE_BY_REASON[reason], `plan code mapped for ${reason}`);
  }
});

/* ----------------------------------------------------------------- B2-03 */

test('B2-03 capable-but-unauthorized: scout capable, contract allow-list excludes it -> refuse with escalate recommendation', () => {
  const c = contract({ allowedSpecialists: [] });
  const r = sel({}, c);
  refusedWith(r, S.REASON.CONTRACT_SPECIALIST_NOT_ALLOWED, 'escalate');
});

test('B2-03 capable-but-unauthorized: an approved registry specialist outside policy is not selectable', () => {
  const r = sel({ capability: 'acquisition_assessment', specialist: 'test_intelligence' });
  assert.equal(r.decision, 'refused');
  assert.ok(r.reasons.includes(S.REASON.POLICY_ABSENT));
  assert.equal(r.recommendation, 'refuse');
});

test('B2-03 capable-but-unauthorized: paige publish capability is not eligible in Package B', () => {
  const r = sel({ capability: 'social_content_publish', authority: 'execute_after_approval' });
  assert.equal(r.decision, 'refused');
  assert.ok(r.reasons.includes(S.REASON.POLICY_ABSENT));
});

test('B2-03 authorized-but-incapable: a specialist the contract allows but that has no policy for the capability is refused', () => {
  const c = contract({ allowedSpecialists: ['scout'] });
  const r = sel({ specialist: 'paige' }, c);
  assert.equal(r.decision, 'refused');
  assert.equal(r.selection, null);
});

test('B2-02 authorized-but-incapable: scout is not capable of a capability it does not own', () => {
  const r = sel({ capability: 'social_content', authority: 'draft', specialist: 'scout' });
  assert.equal(r.decision, 'refused');
  assert.ok(r.reasons.includes(S.REASON.NO_CANDIDATE) || r.reasons.includes(S.REASON.POLICY_ABSENT));
});

test('B2-03 eligibility is an intersection: removing any one constraint refuses', () => {
  assert.equal(sel().decision, 'selected');
  refusedWith(sel({}, contract({ allowedSpecialists: [] })), S.REASON.CONTRACT_SPECIALIST_NOT_ALLOWED);
  refusedWith(sel({ authority: 'draft' }), S.REASON.AUTHORITY_NOT_IN_POLICY);
  refusedWith(sel({ provider: 'openai' }), S.REASON.PROVIDER_NOT_APPROVED);
  refusedWith(S.createSpecialistSelector({ registry: new SpecialistCapabilityRegistry([]) })(req()), S.REASON.REGISTRY_ABSENT);
});

test('B2-03 an explicitly requested ineligible specialist is never silently substituted', () => {
  const c = contract({ allowedSpecialists: ['scout'] });
  const r = sel({ specialist: 'test_intelligence' }, c);
  assert.equal(r.decision, 'refused');
  assert.equal(r.selection, null);
});

test('B2-02 an unknown capability has no candidate and is refused, not defaulted', () => {
  const r = sel({ capability: 'does_not_exist' });
  refusedWith(r, S.REASON.NO_CANDIDATE, 'refuse');
});

/* ----------------------------------------------------------------- B2-04 */

test('B2-04 authority above the Package B ceiling is refused for every higher level', () => {
  for (const a of ['draft', 'execute_after_approval', 'execute']) {
    const r = sel({ authority: a });
    assert.equal(r.decision, 'refused', a);
    assert.ok(r.reasons.includes(S.REASON.AUTHORITY_NOT_IN_POLICY), a);
  }
});

test('B2-04 observe and recommend are the only selectable authorities and are echoed exactly', () => {
  assert.equal(sel({ authority: 'observe' }).selection.authority, 'observe');
  assert.equal(sel({ authority: 'recommend' }).selection.authority, 'recommend');
});

test('B2-04 missing, malformed and unknown authority fail closed with distinct reasons', () => {
  const noAuthority = S.selectSpecialist({ tenantId: 't1', objectiveId: 'o1', contract: contract(), capability: 'acquisition_intelligence' });
  refusedWith(noAuthority, S.REASON.AUTHORITY_MISSING, 'refuse');
  refusedWith(sel({ authority: 7 }), S.REASON.AUTHORITY_MALFORMED);
  refusedWith(sel({ authority: ' observe' }), S.REASON.AUTHORITY_MALFORMED);
  refusedWith(sel({ authority: '' }), S.REASON.AUTHORITY_MALFORMED);
  refusedWith(sel({ authority: 'root' }), S.REASON.AUTHORITY_UNKNOWN);
  refusedWith(sel({ authority: '__proto__' }), S.REASON.AUTHORITY_UNKNOWN);
  refusedWith(sel({ authority: 'constructor' }), S.REASON.AUTHORITY_UNKNOWN);
});

test('B2-04 any action class is refused (none is approved in v1) and cannot be widened by the contract', () => {
  refusedWith(sel({ actionClasses: ['send_email'] }), S.REASON.ACTION_CLASS_UNAPPROVED);
  refusedWith(sel({ actionClasses: ['publish'] }), S.REASON.ACTION_CLASS_UNAPPROVED);
  assert.equal(sel({ actionClasses: [] }).decision, 'selected');
});

test('B2-04 malformed action classes are refused with their own reason', () => {
  refusedWith(sel({ actionClasses: 'send_email' }), S.REASON.ACTION_CLASS_MALFORMED);
  refusedWith(sel({ actionClasses: [''] }), S.REASON.ACTION_CLASS_MALFORMED);
  refusedWith(sel({ actionClasses: [1] }), S.REASON.ACTION_CLASS_MALFORMED);
  refusedWith(sel({ actionClasses: [' x'] }), S.REASON.ACTION_CLASS_MALFORMED);
  refusedWith(sel({ actionClasses: ['a\u0000b'] }), S.REASON.ACTION_CLASS_MALFORMED);
});

test('B2-04 a contract that lists extra action classes cannot widen selection', () => {
  assert.throws(() => contract({ allowedActionClasses: ['send_email'] }));
  assert.deepEqual(C.APPROVED_ACTION_CLASSES, []);
});

/* ----------------------------------------------------------------- B2-05 */

test('B2-05 retired provider names are refused, including disguised forms', () => {
  for (const p of ['anthropic', 'Anthropic', 'claude', 'CLAUDE-3', 'anthro​pic', 'a.n.t.h.r.o.p.i.c', 'ａｎｔｈｒｏｐｉｃ', 'cl_aude', 'anthropic-fixture']) {
    refusedWith(sel({ provider: p }), S.REASON.PROVIDER_RETIRED, 'refuse');
  }
});

test('B2-05 unknown, malformed and non-string providers are refused', () => {
  refusedWith(sel({ provider: 'openai' }), S.REASON.PROVIDER_NOT_APPROVED);
  refusedWith(sel({ provider: 'live_google_places' }), S.REASON.PROVIDER_NOT_APPROVED);
  refusedWith(sel({ provider: '' }), S.REASON.PROVIDER_MALFORMED);
  refusedWith(sel({ provider: ' deterministic_fixture' }), S.REASON.PROVIDER_MALFORMED);
  refusedWith(sel({ provider: 5 }), S.REASON.PROVIDER_MALFORMED);
  refusedWith(sel({ provider: {} }), S.REASON.PROVIDER_MALFORMED);
  refusedWith(sel({ provider: ['deterministic_fixture'] }), S.REASON.PROVIDER_MALFORMED);
  refusedWith(sel({ provider: null }), S.REASON.PROVIDER_MALFORMED);
  refusedWith(sel({ provider: '__proto__' }), S.REASON.PROVIDER_NOT_APPROVED);
});

test('B2-05 the fixture provider is selectable only when the contract also allows it', () => {
  assert.equal(sel({ provider: 'deterministic_fixture' }).decision, 'selected');
  const c = contract({ allowedProviders: [] });
  const r = sel({}, c);
  assert.equal(r.decision, 'refused');
  assert.ok(r.reasons.includes(S.REASON.PROVIDER_NOT_IN_CONTRACT));
  assert.equal(r.recommendation, 'escalate');
});

test('B2-05 fixture eligibility grants no live provider call, external action or verified evidence', () => {
  const r = sel();
  assert.deepEqual(r.grants, { liveProviderCall: false, externalAction: false, independentlyVerifiedEvidence: false });
  assert.ok(Object.isFrozen(r.grants));
  assert.equal(r.selection.providerClass, 'fixture');
  assert.equal(S.ELIGIBILITY_POLICY[S.SCOUT_POLICY_KEY].providerClass, 'fixture');
  assert.deepEqual(S.ELIGIBILITY_POLICY[S.SCOUT_POLICY_KEY].providers, ['deterministic_fixture']);
  assert.deepEqual(C.APPROVED_PROVIDERS, ['deterministic_fixture', 'google_places']);
  for (const p of ['deterministic_fixture', undefined]) assert.deepEqual(sel(p ? { provider: p } : {}).grants, S.GRANTS);
});

test('B2-05 a retired provider in the contract policy cannot make a provider eligible', () => {
  assert.throws(() => contract({ allowedProviders: ['deterministic_fixture', 'anthropic'] }));
  assert.throws(() => contract({ allowedProviders: ['deterministic_fixture', 'openai'] }));
});

test('B2-05 a retired specialist or capability identifier is refused as retired', () => {
  refusedWith(sel({ specialist: 'claude_scout' }), S.REASON.RETIRED_IDENTIFIER);
  refusedWith(sel({ capability: 'anthropic_intelligence' }), S.REASON.RETIRED_IDENTIFIER);
  refusedWith(sel({ specialist: 'ANTH​ROPIC' }), S.REASON.RETIRED_IDENTIFIER);
});

/* ----------------------------------------------------------------- B2-06 */

test('B1-02-BIND the result carries tenant, objective and contract binding', () => {
  const c = contract();
  const r = sel({ tenantId: 't9', objectiveId: 'o9' }, c);
  assert.deepEqual(r.binding, { tenantId: 't9', objectiveId: 'o9', contractFingerprint: C.fingerprint(c) });
  assert.equal(S.assertSelectionBinding(r, { tenantId: 't9', objectiveId: 'o9', contract: c, tenantPolicy: null }), r);
});

test('B1-02-BIND binding mismatches are rejected by the consumer-side assertion', () => {
  const c = contract(); const r = sel({}, c);
  threw('specialist_selection_tenant_mismatch', () => S.assertSelectionBinding(r, { tenantId: 't2', objectiveId: 'o1', contract: c, tenantPolicy: null }));
  threw('specialist_selection_objective_mismatch', () => S.assertSelectionBinding(r, { tenantId: 't1', objectiveId: 'o2', contract: c, tenantPolicy: null }));
  threw('specialist_selection_contract_mismatch', () => S.assertSelectionBinding(r, { tenantId: 't1', objectiveId: 'o1', contract: contract({ evidenceFreshnessMs: 30_000 }), tenantPolicy: null }));
  threw('specialist_selection_result_invalid', () => S.assertSelectionBinding(null, { tenantId: 't1', objectiveId: 'o1', contract: c, tenantPolicy: null }));
});

test('B1-02-BIND an altered result (spoofed selection or grants) fails the fingerprint check', () => {
  const c = contract(); const r = sel({ authority: 'execute' }, c);
  const forged = JSON.parse(JSON.stringify(r));
  forged.decision = 'selected'; forged.selection = { specialist: 'scout', capability: 'acquisition_intelligence', authority: 'execute', provider: 'deterministic_fixture', providerClass: 'fixture', kind: 'specialist', adapter: null };
  threw('specialist_selection_fingerprint_mismatch', () => S.assertSelectionBinding(forged, { tenantId: 't1', objectiveId: 'o1', contract: c, tenantPolicy: null }));
  const g = JSON.parse(JSON.stringify(sel({}, c)));
  g.grants.externalAction = true;
  threw('specialist_selection_fingerprint_mismatch', () => S.assertSelectionBinding(g, { tenantId: 't1', objectiveId: 'o1', contract: c, tenantPolicy: null }));
});

test('B1-02-BIND missing or ill-typed bindings throw (structural misuse), never select', () => {
  for (const bad of [undefined, null, '', ' ', ' t1', {}, [], true, 1.5, NaN]) {
    threw('specialist_selection_binding_required', () => S.selectSpecialist(req({ tenantId: bad })));
    threw('specialist_selection_binding_required', () => S.selectSpecialist(req({ objectiveId: bad })));
  }
  const noTenant = req(); delete noTenant.tenantId;
  threw('specialist_selection_binding_required', () => S.selectSpecialist(noTenant));
  const noContract = req(); delete noContract.contract;
  threw('specialist_selection_binding_required', () => S.selectSpecialist(noContract));
  threw('specialist_selection_binding_required', () => S.selectSpecialist(req({ contract: 'x' })));
  assert.equal(S.selectSpecialist(req({ tenantId: 7 })).binding.tenantId, '7');
});

test('B1-02-BIND the contract is re-validated: a hand-built or widened contract is not trusted', () => {
  const c = contract();
  threw('specialist_selection_contract_invalid', () => S.selectSpecialist(req({}, { ...c, allowedSpecialists: ['scout', 'paige'] === 0 ? [] : ['scout', 'max_objective_verifier'] })));
  threw('specialist_selection_contract_invalid', () => S.selectSpecialist(req({}, { ...c, allowedProviders: ['deterministic_fixture', 'anthropic'] })));
  threw('specialist_selection_contract_invalid', () => S.selectSpecialist(req({}, { allowedSpecialists: ['scout'] })));
  threw('specialist_selection_contract_invalid', () => S.selectSpecialist(req({}, {})));
});

test('B1-02-BIND selection does not depend on contract expiry (reconstruction of an old binding is still checkable)', () => {
  const c = C.validateObjectiveContract(contractInput({ deadlineAt: new Date(Date.now() + 30_000).toISOString(), verification: { initialPollMs: 5000, maxPollMs: 10_000, maxAttempts: 2, backoffMultiplier: 2, deadlineAt: new Date(Date.now() + 20_000).toISOString() } }));
  assert.equal(S.selectSpecialist(req({}, c)).decision, 'selected');
});

/* ----------------------------------------------------------------- B2-07 */

test('B2-07 equivalent request key order yields an identical result and fingerprint', () => {
  const c = contract();
  const a = S.selectSpecialist({ tenantId: 't1', objectiveId: 'o1', contract: c, capability: 'acquisition_intelligence', authority: 'recommend', provider: 'deterministic_fixture', specialist: 'scout', actionClasses: [] });
  const b = S.selectSpecialist({ specialist: 'scout', actionClasses: [], provider: 'deterministic_fixture', authority: 'recommend', capability: 'acquisition_intelligence', contract: c, objectiveId: 'o1', tenantId: 't1' });
  assert.deepEqual(a, b);
  assert.equal(a.fingerprint, b.fingerprint);
});

test('B2-07 contract list ordering does not change the result', () => {
  const a = sel({}, contract({ allowedProviders: ['deterministic_fixture'], successPredicates: ['evidence_verified', 'lead_list_ready'], wakeConditions: ['objective_accepted'] }));
  const b = sel({}, contract({ allowedProviders: ['deterministic_fixture'], successPredicates: ['lead_list_ready', 'evidence_verified'], wakeConditions: ['objective_accepted'] }));
  assert.deepEqual(a.selection, b.selection);
  assert.deepEqual(a.explanation, b.explanation);
});

test('B2-07 registry registration order does not change the result', () => {
  const entries = defaultEntries();
  const mk = (list) => { const r = new SpecialistCapabilityRegistry([]); for (const e of list) r.register(e); return S.createSpecialistSelector({ registry: r }); };
  const c = contract(); const a = mk(entries)(req({}, c)); const b = mk([...entries].reverse())(req({}, c));
  assert.deepEqual(a, b);
  assert.equal(a.fingerprint, b.fingerprint);
});

test('B2-07 action-class and refusal-reason sets are order-insensitive and de-duplicated', () => {
  const c = contract();
  const a = sel({ actionClasses: ['b', 'a', 'a'] }, c); const b = sel({ actionClasses: ['a', 'b'] }, c);
  assert.deepEqual(a.requested.actionClasses, ['a', 'b']);
  assert.deepEqual(a, b);
  assert.equal(new Set(a.reasons).size, a.reasons.length);
});

test('B2-07 repeated calls are identical and the result is deeply frozen', () => {
  const c = contract();
  const a = sel({}, c); const b = sel({}, c);
  assert.deepEqual(a, b);
  assert.ok(Object.isFrozen(a) && Object.isFrozen(a.selection) && Object.isFrozen(a.explanation) && Object.isFrozen(a.binding));
  assert.throws(() => { 'use strict'; a.selection.authority = 'execute'; }, TypeError);
  assert.match(a.fingerprint, /^[0-9a-f]{64}$/);
});

test('B2-07 the result is a function of its inputs only (no clock, no randomness)', () => {
  const c = contract();
  const realNow = Date.now; const realRandom = Math.random;
  try {
    Date.now = () => { throw new Error('clock used'); };
    Math.random = () => { throw new Error('random used'); };
    assert.equal(S.selectSpecialist(req({}, c)).decision, 'selected');
  } finally { Date.now = realNow; Math.random = realRandom; }
});

/* ----------------------------------------------------------------- B2-08 */

test('B2-08 a refusal is structured: decision, reason, reasons[], recommendation, explanation', () => {
  const r = sel({ authority: 'execute' });
  assert.equal(r.decision, 'refused');
  assert.equal(r.reason, r.reasons[0]);
  assert.ok(Array.isArray(r.reasons) && r.reasons.length > 0);
  assert.ok(['refuse', 'escalate'].includes(r.recommendation));
  assert.deepEqual(r.explanation.constraintOrder, S.CONSTRAINT_ORDER);
  assert.ok(r.explanation.candidates.length >= 1);
  assert.equal(r.reasons[0], S.REASON.NO_ELIGIBLE);
});

test('B2-08 the explanation names every rejected candidate with its violated constraints', () => {
  const c = contract({ allowedSpecialists: [] });
  const r = sel({}, c);
  const cand = r.explanation.candidates.find(x => x.specialist === 'scout');
  assert.ok(cand);
  assert.equal(cand.eligible, false);
  assert.ok(cand.rejected.includes(S.REASON.CONTRACT_SPECIALIST_NOT_ALLOWED));
});

test('B1-02-RECOMMEND escalate is recommended only for operator-amendable constraints; mixed violations refuse', () => {
  assert.equal(sel({}, contract({ allowedSpecialists: [] })).recommendation, 'escalate');
  assert.equal(sel({}, contract({ allowedProviders: [] })).recommendation, 'escalate');
  assert.equal(sel({ authority: 'execute' }, contract({ allowedSpecialists: [] })).recommendation, 'refuse');
  assert.equal(sel({ provider: 'anthropic' }).recommendation, 'refuse');
  assert.equal(sel({ capability: 'nope' }).recommendation, 'refuse');
  assert.deepEqual([...S.OPERATOR_AMENDABLE].sort(), [S.REASON.CONTRACT_SPECIALIST_NOT_ALLOWED, S.REASON.PROVIDER_NOT_IN_CONTRACT].sort());
});

test('B1-02-REQUEST missing and malformed capability fail closed', () => {
  const none = S.selectSpecialist({ tenantId: 't1', objectiveId: 'o1', contract: contract(), authority: 'observe' });
  refusedWith(none, S.REASON.CAPABILITY_MISSING, 'refuse');
  refusedWith(sel({ capability: '' }), S.REASON.CAPABILITY_MALFORMED);
  refusedWith(sel({ capability: 3 }), S.REASON.CAPABILITY_MALFORMED);
  refusedWith(sel({ capability: ' acquisition_intelligence' }), S.REASON.CAPABILITY_MALFORMED);
  refusedWith(sel({ capability: 'x'.repeat(200) }), S.REASON.CAPABILITY_MALFORMED);
  refusedWith(sel({ capability: 'a\nb' }), S.REASON.CAPABILITY_MALFORMED);
  refusedWith(sel({ specialist: '' }), S.REASON.SPECIALIST_MALFORMED);
  refusedWith(sel({ specialist: 9 }), S.REASON.SPECIALIST_MALFORMED);
});

test('B1-02-RECOMMEND a selection never names more than one specialist and never carries a dispatch or escalation record', () => {
  const r = sel();
  assert.deepEqual(Object.keys(r.selection).sort(), ['adapter', 'authority', 'capability', 'kind', 'provider', 'providerClass', 'specialist']);
  for (const k of ['dispatch', 'escalation', 'delegation', 'taskId', 'execute']) assert.equal(k in r, false);
});

test('B2-08 no eligible specialist for a known capability reports no_eligible_specialist first', () => {
  const r = sel({}, contract({ allowedSpecialists: [] }));
  assert.equal(r.reasons[0], S.REASON.NO_ELIGIBLE);
});

/* ----------------------------------------------------------------- B2-09 */

test('B1-02-INTERNAL the internal verifier is not selectable as a specialist, by any spelling', () => {
  const variants = ['max_objective_verifier', 'MAX_OBJECTIVE_VERIFIER', 'max-objective-verifier', 'max.objective.verifier', 'max​objective_verifier', 'ｍａｘ_objective_verifier', 'max objective verifier'];
  for (const specialist of variants) {
    const r = sel({ specialist, capability: 'objective_verification', authority: 'observe' });
    assert.equal(r.decision, 'refused', specialist);
    assert.ok(r.reasons.includes(S.REASON.INTERNAL_IDENTITY), `${specialist}: ${JSON.stringify(r.reasons)}`);
    assert.equal(r.recommendation, 'refuse');
  }
});

test('B1-02-INTERNAL the verification capability is not selectable even without naming the verifier', () => {
  const r = sel({ capability: 'objective_verification', authority: 'observe' });
  assert.equal(r.decision, 'refused');
  assert.ok(r.reasons.includes(S.REASON.INTERNAL_IDENTITY));
  assert.equal(r.selection, null);
});

test('B1-02-INTERNAL the root identity is never selectable', () => {
  const r = sel({ specialist: 'max_objective' });
  assert.equal(r.decision, 'refused');
  assert.ok(r.reasons.includes(S.REASON.INTERNAL_IDENTITY));
});

test('B1-02-INTERNAL the verifier cannot be admitted through the contract allow-list or as a provider', () => {
  assert.throws(() => contract({ allowedSpecialists: ['scout', 'max_objective_verifier'] }));
  assert.throws(() => contract({ allowedProviders: ['max_objective_verifier'] }));
  const r = sel({ provider: 'max_objective_verifier' });
  assert.equal(r.decision, 'refused');
  assert.ok(r.reasons.includes(S.REASON.PROVIDER_NOT_APPROVED));
});

test('B1-02-INTERNAL the verifier is excluded from every candidate list and has no action-class authority', () => {
  for (const authority of ['observe', 'recommend']) {
    const r = sel({ authority });
    for (const cand of r.explanation.candidates) assert.notEqual(cand.specialist, S.INTERNAL_VERIFIER_SPECIALIST);
  }
  const v = S.ELIGIBILITY_POLICY[S.VERIFIER_POLICY_KEY];
  assert.equal(v.internal, true);
  assert.deepEqual(v.actionClasses, []);
  assert.deepEqual(v.authorities, ['observe']);
  assert.deepEqual(v.providers, [null]);
});

test('B1-02-INTERNAL plan validation can still describe the internal verification step but only as observe, no provider', () => {
  const c = contract();
  const step = (over) => ({ specialist: S.INTERNAL_VERIFIER_SPECIALIST, capability: S.INTERNAL_VERIFIER_CAPABILITY, kind: 'verification', authority: 'observe', provider: null, ...over });
  assert.equal(S.evaluateStepEligibility(step({}), c).eligible, true);
  assert.equal(S.evaluateStepEligibility(step({ authority: 'recommend' }), c).eligible, false);
  assert.equal(S.evaluateStepEligibility(step({ provider: 'deterministic_fixture' }), c).eligible, false);
  assert.equal(S.evaluateStepEligibility(step({ kind: 'specialist' }), c).eligible, false);
});

/* ----------------------------------------------------------------- B2-10 */

test('B1-02-INJECT caller-supplied eligibility, policy, profile, registry or callable fields are refused as unknown', () => {
  for (const field of ['policy', 'eligible', 'callable', 'registry', 'profile', 'context', 'allowedSpecialists', 'allowedProviders', 'providerPolicy', 'preferredSpecialist', 'allowInternal', 'authorities', 'grants', 'specialists', 'internal']) {
    threw('specialist_selection_field_unknown', () => S.selectSpecialist(req({ [field]: { scout: true } })));
  }
});

test('B1-02-INJECT symbol keys, inherited fields and accessors are structural misuse', () => {
  threw('specialist_selection_field_unknown', () => S.selectSpecialist({ ...req(), [Symbol('x')]: 1 }));
  const inherited = Object.create(req());
  threw('specialist_selection_request_invalid', () => S.selectSpecialist(inherited));
  const accessor = req(); let reads = 0;
  Object.defineProperty(accessor, 'authority', { enumerable: true, get() { reads += 1; return reads === 1 ? 'observe' : 'execute'; } });
  threw('specialist_selection_request_invalid', () => S.selectSpecialist(accessor));
  assert.equal(reads, 0, 'an accessor is never invoked');
  for (const bad of [null, undefined, 'x', 1, [], () => {}]) threw('specialist_selection_request_invalid', () => S.selectSpecialist(bad));
});

test('B1-02-INJECT prototype pollution of the request, policy lookup or authority table cannot widen eligibility', () => {
  Object.prototype['scout:evil'] = { specialist: 'scout', capability: 'evil', kind: 'specialist', internal: false, authorities: ['execute'], providers: ['openai'], actionClasses: ['x'] };
  Object.prototype.execute_after_approval = 99;
  try {
    refusedWith(sel({ capability: 'evil' }), S.REASON.NO_CANDIDATE);
    assert.equal(sel({ authority: 'execute' }).decision, 'refused');
    assert.equal(sel({ authority: 'recommend' }).decision, 'selected');
  } finally { delete Object.prototype['scout:evil']; delete Object.prototype.execute_after_approval; }
});

test('B1-02-INJECT selection does not mutate its request, its contract or the shared policy', () => {
  const c = contract(); const request = req({ actionClasses: ['b', 'a'] }, c);
  const before = JSON.stringify({ request, c, policy: S.ELIGIBILITY_POLICY });
  S.selectSpecialist(request);
  assert.equal(JSON.stringify({ request, c, policy: S.ELIGIBILITY_POLICY }), before);
});

test('B1-02-INJECT a result cannot be used to grant anything: grants are fixed regardless of the request', () => {
  for (const o of [{}, { authority: 'recommend' }, { provider: 'deterministic_fixture' }, { authority: 'execute' }]) {
    assert.deepEqual(sel(o).grants, { liveProviderCall: false, externalAction: false, independentlyVerifiedEvidence: false });
  }
});

test('B1-02-PURITY source is pure: no I/O, timers, network, environment or randomness; requires only package-local modules', () => {
  const src = fs.readFileSync(path.join(__dirname, '../objectiveOrchestration/SpecialistSelection.js'), 'utf8');
  const code = src.replace(/\/\*[\s\S]*?\*\//g, '').replace(/^\s*\/\/.*$/gm, '');
  for (const banned of [/process\.env/, /\bfs\b/, /child_process/, /\bhttps?\b/, /\bfetch\(/, /setTimeout|setInterval|setImmediate/, /Date\.now|new Date\(/, /Math\.random/, /crypto\.random/, /require\(['"]pg['"]\)/, /\.\.\/\.\.\/\.\.\/(db|services|utils)/]) {
    assert.doesNotMatch(code, banned, String(banned));
  }
  const requires = [...code.matchAll(/require\(['"]([^'"]+)['"]\)/g)].map(m => m[1]).sort();
  assert.deepEqual(requires, ['../specialistDelegation', '../specialistDelegation/CapabilityRegistry', '../specialistDelegation/Types', './ObjectiveBudget', './ObjectiveContract']);
});

test('B1-02-PURITY Package A is untouched by selection: ObjectiveContract exports are unchanged', () => {
  assert.deepEqual(C.APPROVED_PROVIDERS, ['deterministic_fixture', 'google_places']);
  assert.deepEqual(C.APPROVED_SPECIALISTS, ['scout']);
  assert.deepEqual(C.APPROVED_ACTION_CLASSES, []);
});

/* ---- mutation-probe follow-ups ---- */

test('B1-02-BIND a result with a recomputed (valid) fingerprint but altered grants is still rejected', () => {
  const c = contract(); const r = sel({}, c);
  const { fingerprint: _drop, ...body } = JSON.parse(JSON.stringify(r));
  body.grants.liveProviderCall = true;
  const forged = { ...body, fingerprint: C.fingerprint(body) };
  threw('specialist_selection_result_invalid', () => S.assertSelectionBinding(forged, { tenantId: 't1', objectiveId: 'o1', contract: c, tenantPolicy: null }));
});

test('B2-10 a selector is a point-in-time snapshot: later registry changes cannot widen it', () => {
  const reg = new SpecialistCapabilityRegistry(defaultEntries());
  const pick = S.createSpecialistSelector({ registry: reg });
  assert.equal(pick(req({ authority: 'observe' })).decision, 'selected');
  reg.register({ specialist: 'scout', capability: 'acquisition_intelligence', authoritySupported: ['observe', 'recommend', 'execute'], callable: true });
  assert.equal(pick(req({ authority: 'execute' })).decision, 'refused');
  const removed = new SpecialistCapabilityRegistry([]);
  const emptyPick = S.createSpecialistSelector({ registry: removed });
  removed.register({ specialist: 'scout', capability: 'acquisition_intelligence', authoritySupported: ['observe'], callable: true });
  refusedWith(emptyPick(req()), S.REASON.REGISTRY_ABSENT);
});

test('B2-04 plan-path step evaluation also refuses prototype-named authorities', () => {
  const c = contract();
  for (const authority of ['__proto__', 'constructor', 'toString', 'hasOwnProperty', undefined, null, 5]) {
    const e = S.evaluateStepEligibility({ specialist: 'scout', capability: 'acquisition_intelligence', kind: 'specialist', authority, provider: 'deterministic_fixture' }, c);
    assert.equal(e.eligible, false, String(authority));
    assert.equal(e.planCode, 'objective_plan_authority_exceeded', String(authority));
  }
});

test('B2-05 disguised retired names are refused through the plan path too (provider and identifiers)', () => {
  const c = contract();
  for (const provider of ['anthro​pic', 'ＣＬＡＵＤＥ', 'a.n.t.h.r.o.p.i.c']) {
    const e = S.evaluateStepEligibility({ specialist: 'scout', capability: 'acquisition_intelligence', kind: 'specialist', authority: 'observe', provider }, c);
    assert.equal(e.planCode, 'objective_plan_provider_retired', provider);
  }
});

/* ======================= B1-02-R1: authoritative-criterion coverage ======================= */

const { registeredAdapterNames } = require('../specialistDelegation');
const registryKeys = () => createDefaultCapabilityRegistry().list().filter(e => e.callable === true).map(e => `${e.specialist}:${e.capability}`).sort();
const regFrom = (mutate) => new SpecialistCapabilityRegistry(defaultEntries().map(mutate));
const scoutEntry = (e) => e.specialist === 'scout' && e.capability === 'acquisition_intelligence';

test('B2-01 positive: scout is selected at observe and at recommend under a scout+fixture contract, authority echoed', () => {
  const c = contract({ allowedSpecialists: ['scout'], allowedProviders: ['deterministic_fixture'] });
  for (const authority of ['observe', 'recommend']) {
    const r = sel({ authority }, c);
    assert.equal(r.decision, 'selected', authority);
    assert.equal(r.selection.specialist + ':' + r.selection.capability, 'scout:acquisition_intelligence');
    assert.equal(r.selection.authority, authority);
    assert.equal(r.selection.provider, 'deterministic_fixture');
    assert.equal(r.selection.adapter, 'scout');
  }
});

test('B2-01 the explanation lists callable candidates with a verdict and a reason code', () => {
  const r = sel();
  assert.deepEqual(r.explanation.candidates.map(c => `${c.specialist}:${c.capability}`).sort(), registryKeys());
  for (const c of r.explanation.candidates) {
    assert.ok(['eligible', 'rejected'].includes(c.verdict), c.specialist);
    assert.equal(typeof c.reason, 'string');
    assert.ok(c.reason.length > 0);
    if (c.verdict === 'rejected') { assert.ok(c.rejected.length > 0); assert.equal(c.reason, c.rejected[0]); } else assert.equal(c.reason, 'eligible');
  }
  const chosen = r.explanation.candidates.filter(c => c.verdict === 'eligible');
  assert.deepEqual(chosen.map(c => `${c.specialist}:${c.capability}`), ['scout:acquisition_intelligence']);
  const paige = r.explanation.candidates.find(c => c.specialist === 'paige' && c.capability === 'social_content_publish');
  assert.ok(paige.rejected.includes(S.REASON.CAPABILITY_MISMATCH));
  assert.ok(paige.rejected.includes(S.REASON.CONTRACT_SPECIALIST_NOT_ALLOWED));
});

test('B2-02 scout:prospect_intelligence (callable:false) is never selected, under any authority or specialist request', () => {
  for (const authority of ['observe', 'recommend']) {
    const r = sel({ capability: 'prospect_intelligence', authority, specialist: 'scout' });
    refusedWith(r, S.REASON.REGISTRY_NOT_CALLABLE);
    assert.equal(r.explanation.candidates.find(c => c.capability === 'prospect_intelligence').verdict, 'rejected');
  }
  assert.notEqual(sel({}).selection.capability, 'prospect_intelligence');
});

test('B2-02 an unknown capability is rejected with no candidate (never defaulted to scout)', () => {
  const r = sel({ capability: 'time_travel' });
  assert.equal(r.reasons[0], S.REASON.NO_ELIGIBLE);
  assert.ok(r.reasons.includes(S.REASON.NO_CANDIDATE));
  assert.ok(r.explanation.candidates.length >= 1);
  assert.ok(r.explanation.candidates.every(c => c.verdict === 'rejected' && c.rejected.includes(S.REASON.CAPABILITY_MISMATCH)));
});

test('B2-02 a callable registry entry with an unresolvable adapter is never selected', () => {
  assert.ok(registeredAdapterNames().includes('scout'));
  for (const adapter of ['ghost_adapter', '', null, undefined, 5, 'constructor', '__proto__', 'toString', 'SCOUT']) { // (the registry itself trims surrounding whitespace, so ' scout' is the registered adapter)
    const pick = S.createSpecialistSelector({ registry: regFrom(e => (scoutEntry(e) ? { ...e, adapter } : e)) });
    const r = pick(req());
    refusedWith(r, S.REASON.ADAPTER_UNRESOLVABLE, 'refuse');
    assert.equal(r.selection, null, String(adapter));
  }
});

test('B2-03 callable paige and test_intelligence are rejected as specialist_not_in_contract even when a tenant policy permits them', () => {
  const cases = [
    { specialist: 'test_intelligence', capability: 'acquisition_assessment', authority: 'observe' },
    { specialist: 'paige', capability: 'social_content', authority: 'draft' },
    { specialist: 'paige', capability: 'social_content_publish', authority: 'execute_after_approval' },
  ];
  for (const k of cases) {
    const tenantPolicy = { allowedSpecialists: [k.specialist, 'scout'], allowedCapabilities: [k.capability, 'acquisition_intelligence'] };
    for (const policy of [undefined, tenantPolicy]) {
      const r = sel({ ...k, ...(policy ? { tenantPolicy: policy } : {}) });
      assert.equal(r.decision, 'refused', `${k.specialist}:${k.capability}`);
      assert.ok(r.reasons.includes(S.REASON.CONTRACT_SPECIALIST_NOT_ALLOWED), JSON.stringify(r.reasons));
      const cand = r.explanation.candidates.find(c => c.specialist === k.specialist && c.capability === k.capability);
      assert.equal(cand.verdict, 'rejected');
      assert.ok(cand.rejected.includes(S.REASON.CONTRACT_SPECIALIST_NOT_ALLOWED));
    }
  }
  assert.equal(S.REASON.CONTRACT_SPECIALIST_NOT_ALLOWED, 'specialist_not_in_contract');
});

test('B2-04 no silent downgrade: the selected authority equals the request or the request is refused', () => {
  for (const authority of ['observe', 'recommend']) assert.equal(sel({ authority }).selection.authority, authority);
  for (const authority of ['draft', 'execute_after_approval', 'execute']) {
    const r = sel({ authority });
    assert.equal(r.decision, 'refused', authority);
    assert.equal(r.selection, null);
  }
});

test('B2-04 unmapped action classes use the specified reason code action_class_unmapped', () => {
  assert.equal(S.REASON.ACTION_CLASS_UNAPPROVED, 'action_class_unmapped');
  refusedWith(sel({ actionClasses: ['send_email'] }), 'action_class_unmapped', 'refuse');
});

test('B2-05 zero network or meter calls: no provider variant reaches a transport, however it is spelled', () => {
  const http = require('node:http'); const https = require('node:https'); const net = require('node:net');
  const saved = { fetch: globalThis.fetch, hreq: http.request, sreq: https.request, hget: http.get, sget: https.get, conn: net.connect, cc: net.createConnection };
  let calls = 0; const trap = () => { calls += 1; throw new Error('network used'); };
  sel(); // warm lazy adapter-name resolution outside the trap
  try {
    globalThis.fetch = trap; http.request = trap; https.request = trap; http.get = trap; https.get = trap; net.connect = trap; net.createConnection = trap;
    for (const provider of ['anthropic', 'claude', 'CLAUDE', 'anthro​pic', 'ａｎｔｈｒｏｐｉｃ', 'openai', 'google_places', 'serpapi', '', ' ', 5, null, {}, [], 'deterministic_fixture ', 'x'.repeat(500)]) {
      assert.equal(sel({ provider }).decision, 'refused', String(provider));
    }
    assert.equal(sel({ provider: 'deterministic_fixture' }).decision, 'selected');
  } finally { Object.assign(globalThis, { fetch: saved.fetch }); http.request = saved.hreq; https.request = saved.sreq; http.get = saved.hget; https.get = saved.sget; net.connect = saved.conn; net.createConnection = saved.cc; }
  assert.equal(calls, 0);
});

test('B2-05 a provider outside the closed profile is rejected even if it is approved and contracted (profile is narrower)', () => {
  assert.deepEqual(S.ELIGIBILITY_POLICY[S.SCOUT_POLICY_KEY].providers, ['deterministic_fixture']);
  refusedWith(sel({ provider: 'live_google_places' }), S.REASON.PROVIDER_NOT_APPROVED);
});

/* --- B1-02-R1 item 1: providerPolicy --- */

const withPolicy = (providerPolicy, over = {}) => contract({ providerPolicy, ...over });
const PIN = { 'scout:acquisition_intelligence': 'deterministic_fixture' };

test('B1-02-PROVIDER-POLICY an empty or absent providerPolicy constrains nothing; the fixture-only path is preserved', () => {
  assert.equal(sel({}, withPolicy({})).decision, 'selected');
  assert.equal(sel({}, contract()).decision, 'selected');
  assert.equal(sel({}, withPolicy(undefined)).decision, 'selected');
});

test('B1-02-PROVIDER-POLICY a pin equal to the closed profile is honoured and changes nothing', () => {
  const a = sel({}, withPolicy(PIN)); const b = sel({}, withPolicy({}));
  assert.equal(a.decision, 'selected');
  assert.deepEqual(a.selection, b.selection);
  assert.equal(sel({ provider: 'deterministic_fixture' }, withPolicy(PIN)).decision, 'selected');
});

test('B1-02-PROVIDER-POLICY unsupported entries fail closed for every specialist candidate (never silently ignored)', () => {
  const bad = [
    { 'paige:social_content': 'deterministic_fixture' },           // not a policy entry
    { scout: 'deterministic_fixture' },                            // key is not a specialist:capability pair
    { 'scout:prospect_intelligence': 'deterministic_fixture' },    // registry entry outside policy
    { 'max_objective_verifier:objective_verification': 'deterministic_fixture' }, // internal identity
    { '': 'deterministic_fixture' },
    JSON.parse('{"__proto__":"deterministic_fixture"}'),
    { ...PIN, 'test_intelligence:acquisition_assessment': 'deterministic_fixture' }, // one good entry cannot launder a bad one
  ];
  for (const providerPolicy of bad) {
    const c = withPolicy(providerPolicy);
    const r = sel({}, c);
    refusedWith(r, S.REASON.PROVIDER_POLICY_UNSUPPORTED, 'refuse');
    assert.equal(r.explanation.candidates.some(x => x.verdict === 'eligible'), false);
  }
});

test('B1-02-PROVIDER-POLICY non-approved or retired policy values are refused by Package A before selection can see them', () => {
  assert.throws(() => withPolicy({ 'scout:acquisition_intelligence': 'openai' }));
  assert.throws(() => withPolicy({ 'scout:acquisition_intelligence': 'anthropic' }));
  assert.throws(() => withPolicy({ 'scout:acquisition_intelligence': 5 }));
  assert.throws(() => withPolicy([]));
});

test('B1-02-PROVIDER-POLICY a policy entry cannot widen: it adds no provider to allowedProviders, no specialist, no authority', () => {
  refusedWith(sel({}, withPolicy(PIN, { allowedProviders: [] })), S.REASON.PROVIDER_NOT_IN_CONTRACT, 'escalate');
  refusedWith(sel({}, withPolicy(PIN, { allowedSpecialists: [] })), S.REASON.CONTRACT_SPECIALIST_NOT_ALLOWED, 'escalate');
  refusedWith(sel({ provider: 'openai' }, withPolicy(PIN)), S.REASON.PROVIDER_NOT_APPROVED);
  refusedWith(sel({ authority: 'draft' }, withPolicy(PIN)), S.REASON.AUTHORITY_NOT_IN_POLICY);
  refusedWith(sel({ specialist: 'paige', capability: 'social_content', authority: 'draft' }, withPolicy(PIN)), S.REASON.CONTRACT_SPECIALIST_NOT_ALLOWED);
});

test('B1-02-PROVIDER-POLICY the plan path applies the same evaluator: unsupported policy refuses plan steps, a pin builds', () => {
  const step = { specialist: 'scout', capability: 'acquisition_intelligence', kind: 'specialist', authority: 'observe', provider: 'deterministic_fixture' };
  const bad = S.evaluateStepEligibility(step, withPolicy({ 'paige:social_content': 'deterministic_fixture' }));
  assert.equal(bad.eligible, false);
  assert.equal(bad.planCode, 'objective_plan_provider_unapproved');
  assert.equal(S.evaluateStepEligibility(step, withPolicy(PIN)).eligible, true);
  const verifier = { specialist: S.INTERNAL_VERIFIER_SPECIALIST, capability: S.INTERNAL_VERIFIER_CAPABILITY, kind: 'verification', authority: 'observe', provider: null };
  assert.equal(S.evaluateStepEligibility(verifier, withPolicy({ 'paige:social_content': 'deterministic_fixture' })).eligible, true, 'the internal verifier has no provider to restrict');
  const c = withPolicy({ 'paige:social_content': 'deterministic_fixture' });
  assert.throws(() => P.buildScoutPlan({ tenantId: 't1', objectiveId: 'o1', contract: c, context: { evidenceRefs: ['a', 'b', 'c'], capturedAt: new Date(Date.now() - 1000).toISOString() }, now: Date.now() }), (e) => e instanceof P.ObjectivePlanError && e.code === 'objective_plan_provider_unapproved');
});

/* --- B2-06 tenant policy --- */

test('B2-06 a blocked specialist or capability is honoured', () => {
  refusedWith(sel({ tenantPolicy: { blockedSpecialists: ['scout'] } }), S.REASON.TENANT_POLICY_BLOCKED, 'refuse');
  refusedWith(sel({ tenantPolicy: { blockedCapabilities: ['acquisition_intelligence'] } }), S.REASON.TENANT_POLICY_BLOCKED, 'refuse');
  refusedWith(sel({ tenantPolicy: { allowedSpecialists: ['paige'] } }), S.REASON.TENANT_POLICY_BLOCKED);
  refusedWith(sel({ tenantPolicy: { allowedCapabilities: ['social_content'] } }), S.REASON.TENANT_POLICY_BLOCKED);
});

test('B2-06 a wider supplied policy has no effect: selection and explanation are identical to no policy', () => {
  const c = contract();
  const base = sel({}, c);
  const wide = sel({ tenantPolicy: { allowedSpecialists: ['scout', 'paige', 'test_intelligence', 'max_objective_verifier', 'anything'], allowedCapabilities: ['acquisition_intelligence', 'acquisition_assessment', 'prospect_intelligence', 'content_strategy', 'social_content', 'social_content_publish', 'objective_verification'], blockedSpecialists: [] } }, c);
  assert.deepEqual(wide.selection, base.selection);
  assert.deepEqual(wide.explanation, base.explanation);
  const narrowOnly = sel({ tenantPolicy: { allowedSpecialists: ['scout'] } }, c);
  assert.deepEqual(narrowOnly.selection, base.selection);
  assert.equal(sel({ tenantPolicy: {} }, c).decision, 'selected');
});

test('B2-06 dormant Sketch registrations do not change an unrelated explanation', () => {
  const withoutSketch = S.createSpecialistSelector({ registry: new SpecialistCapabilityRegistry(defaultEntries().filter(e => e.specialist !== 'sketch')) });
  for (const tenantPolicy of [undefined, { allowedSpecialists: ['scout', 'paige', 'test_intelligence'], allowedCapabilities: ['acquisition_intelligence'] }]) {
    const request = req({ ...(tenantPolicy ? { tenantPolicy } : {}) });
    const actual = S.selectSpecialist(request);
    const baseline = withoutSketch(request);
    assert.deepEqual(actual.selection, baseline.selection);
    assert.deepEqual(actual.explanation, baseline.explanation);
    assert.equal(actual.explanation.candidates.some(c => c.specialist === 'sketch'), false);
  }
  const explicit = sel({ capability: 'site_design', specialist: 'sketch', authority: 'draft' });
  assert.equal(explicit.decision, 'refused');
  assert.ok(explicit.explanation.candidates.some(c => c.specialist === 'sketch' && c.rejected.includes(S.REASON.REGISTRY_NOT_CALLABLE)));
});

test('B2-06 a tenant policy cannot make an ineligible or internal candidate selectable', () => {
  const wide = { allowedSpecialists: ['paige', 'test_intelligence', 'max_objective_verifier', 'max_objective'], allowedCapabilities: ['objective_verification', 'social_content', 'acquisition_assessment'] };
  for (const k of [{ specialist: 'max_objective_verifier', capability: 'objective_verification' }, { specialist: 'paige', capability: 'social_content', authority: 'draft' }, { specialist: 'test_intelligence', capability: 'acquisition_assessment' }]) {
    assert.equal(sel({ ...k, tenantPolicy: wide }).decision, 'refused', k.specialist);
  }
});

test('B2-06 a malformed tenant policy is structural misuse (throws), never ignored', () => {
  for (const bad of ['x', 5, [], null, { blocked: ['scout'] }, { blockedSpecialists: 'scout' }, { blockedSpecialists: [1] }, { blockedSpecialists: [''] }, { allowedSpecialists: [' scout'] }, { blockedSpecialists: new Array(65).fill('a') }]) {
    threw('specialist_selection_tenant_policy_invalid', () => S.selectSpecialist(req({ tenantPolicy: bad })));
  }
  const accessor = {}; Object.defineProperty(accessor, 'blockedSpecialists', { enumerable: true, get() { return []; } });
  threw('specialist_selection_tenant_policy_invalid', () => S.selectSpecialist(req({ tenantPolicy: accessor })));
  threw('specialist_selection_tenant_policy_invalid', () => S.selectSpecialist(req({ tenantPolicy: Object.create({ blockedSpecialists: [] }) })));
});

test('B2-06 tenant policy lists are canonicalised, so ordering cannot change the result', () => {
  const c = contract();
  const a = sel({ tenantPolicy: { blockedSpecialists: ['b', 'a', 'a'] } }, c); const b = sel({ tenantPolicy: { blockedSpecialists: ['a', 'b'] } }, c);
  assert.deepEqual(a, b);
});

/* --- B2-07 --- */

test('B2-07 selection AND explanation fingerprints are invariant under every rotation and the reversal of registry entries', () => {
  const entries = defaultEntries(); const c = contract();
  const run = (list) => { const r = new SpecialistCapabilityRegistry([]); for (const e of list) r.register(e); return S.createSpecialistSelector({ registry: r })(req({}, c)); };
  const base = run(entries);
  const variants = [[...entries].reverse(), ...entries.map((_, i) => [...entries.slice(i), ...entries.slice(0, i)])];
  for (const v of variants) {
    const r = run(v);
    assert.equal(r.fingerprint, base.fingerprint);
    assert.equal(C.fingerprint(r.explanation), C.fingerprint(base.explanation));
    assert.deepEqual(r.selection, base.selection);
  }
});

/* --- B2-08 --- */

test('B2-08 no_eligible_specialist carries rejected candidates, each with reasons; nothing is persisted or created', () => {
  const r = sel({}, contract({ allowedSpecialists: [] }));
  assert.equal(r.reason, 'no_eligible_specialist');
  assert.equal(S.REASON.NO_ELIGIBLE, 'no_eligible_specialist');
  assert.ok(r.explanation.candidates.length >= 1);
  for (const c of r.explanation.candidates) { assert.equal(c.verdict, 'rejected'); assert.ok(c.rejected.length >= 1); }
  assert.equal(r.selection, null);
  for (const k of ['children', 'delegations', 'taskId', 'rootTaskId', 'event', 'intervention']) assert.equal(k in r, false);
});

test('B2-08 every refusal path (policy, registry, tenant, budget, request) reports the explicit reason first and a recommendation', () => {
  const none = S.createSpecialistSelector({ registry: new SpecialistCapabilityRegistry([]) });
  for (const r of [sel({ authority: 'execute' }), sel({ tenantPolicy: { blockedSpecialists: ['scout'] } }), none(req()), sel({ capability: 'x' }), sel({}, contract({ allowedProviders: [] }))]) {
    assert.equal(r.decision, 'refused');
    assert.equal(r.reasons[0], 'no_eligible_specialist');
    assert.ok(['refuse', 'escalate'].includes(r.recommendation));
  }
});

/* --- B2-09 --- */

const budgetContract = () => contract({ budget: { caps: { usd: 1, calls: 10 } } });
test('B2-09 an amount equal to the cap is accepted for every dimension, including exact decimals', () => {
  const c = budgetContract();
  assert.equal(sel({ budget: { usd: 1, calls: 10 } }, c).decision, 'selected');
  assert.equal(sel({ budget: {} }, c).decision, 'selected');
  assert.equal(sel({ budget: { usd: 0, calls: 0 } }, c).decision, 'selected');
  const dec = contract({ budget: { caps: { usd: 0.3 } } });
  assert.equal(sel({ budget: { usd: 0.3 } }, dec).decision, 'selected');
});

test('B2-09 an amount above the cap, or an unknown dimension, is rejected as budget_exceeds_cap', () => {
  const c = budgetContract();
  for (const budget of [{ usd: 1.000001 }, { calls: 11 }, { usd: 2, calls: 10 }, { tokens: 1 }, { tokens: 0 }, { constructor: 1 }, { toString: 1 }]) {
    const r = sel({ budget }, c);
    refusedWith(r, 'budget_exceeds_cap', 'refuse');
    assert.equal(r.reasons[0], 'budget_exceeds_cap');
  }
  assert.equal(S.REASON.BUDGET_EXCEEDS_CAP, 'budget_exceeds_cap');
});

test('B2-09 the check is exact: representation error and unrepresentable amounts are not rounded into acceptance', () => {
  const dec = contract({ budget: { caps: { usd: 0.3 } } });
  refusedWith(sel({ budget: { usd: 0.1 + 0.2 } }, dec), S.REASON.BUDGET_MALFORMED);       // 0.30000000000000004
  refusedWith(sel({ budget: { usd: 0.300001 } }, dec), S.REASON.BUDGET_EXCEEDS_CAP);
  refusedWith(sel({ budget: { usd: 0.3000001 } }, dec), S.REASON.BUDGET_MALFORMED);
  for (const amount of [-1, NaN, Infinity, '1', null, undefined, {}, [], 1e-7, 1e21, true]) refusedWith(sel({ budget: { usd: amount } }, budgetContract()), S.REASON.BUDGET_MALFORMED);
  for (const budget of ['x', 5, [], null]) refusedWith(sel({ budget }, budgetContract()), S.REASON.BUDGET_MALFORMED);
  const accessor = {}; Object.defineProperty(accessor, 'usd', { enumerable: true, get() { return 0.5; } });
  refusedWith(sel({ budget: accessor }, budgetContract()), S.REASON.BUDGET_MALFORMED);
});

test('B2-09 static only: the contract and request are unchanged and the result records no reservation or spend', () => {
  const c = budgetContract(); const request = req({ budget: { usd: 1, calls: 10 } }, c);
  const before = JSON.stringify(request);
  const r = S.selectSpecialist(request);
  assert.equal(JSON.stringify(request), before);
  assert.equal(r.decision, 'selected');
  assert.deepEqual(r.requested.budget, { calls: 10, usd: 1 });
  for (const k of ['reservation', 'reserved', 'spend', 'ledger']) assert.equal(k in r, false);
  assert.equal(sel({ budget: { usd: 1 } }, c).fingerprint, sel({ budget: { usd: 1 } }, c).fingerprint);
});

/* --- B2-10 --- */

test('B2-10 every closed-policy specialist entry corresponds to an existing, callable, adapter-resolvable registry entry', () => {
  const reg = createDefaultCapabilityRegistry().list();
  for (const [key, policy] of Object.entries(S.ELIGIBILITY_POLICY)) {
    if (policy.internal) continue;
    const entry = reg.find(e => `${e.specialist}:${e.capability}` === key);
    assert.ok(entry, `${key} must exist in the callable registry`);
    assert.equal(entry.callable, true);
    assert.ok(registeredAdapterNames().includes(entry.adapter));
    for (const a of policy.authorities) assert.ok(entry.authoritySupported.includes(a), `${key} ${a}`);
  }
  const internal = Object.entries(S.ELIGIBILITY_POLICY).filter(([, p]) => p.internal).map(([k]) => k);
  assert.deepEqual(internal, [S.VERIFIER_POLICY_KEY]);
  assert.equal(reg.some(e => e.specialist === S.INTERNAL_VERIFIER_SPECIALIST), false, 'the verifier is not a registry entry');
});

test('B2-10 no competing capability table: exactly one module declares eligibility authorities, and it reads the registry module', () => {
  const dir = path.join(__dirname, '../objectiveOrchestration');
  const declaring = fs.readdirSync(dir).filter(f => f.endsWith('.js')).filter(f => /authorities:\s*\[/.test(fs.readFileSync(path.join(dir, f), 'utf8')));
  assert.deepEqual(declaring, ['SpecialistSelection.js']);
  const src = fs.readFileSync(path.join(dir, 'SpecialistSelection.js'), 'utf8');
  assert.match(src, /require\('\.\.\/specialistDelegation\/CapabilityRegistry'\)/);
});

/* --- single-eligible rule and the selector seam --- */

test('B1-02-AMBIGUITY more than one eligible candidate fails closed; exactly one is chosen; none is not ambiguous', () => {
  const a = { specialist: 'a', capability: 'x' }; const b = { specialist: 'b', capability: 'x' };
  assert.deepEqual(S.resolveSingleEligible([a]), { chosen: a, ambiguous: false });
  assert.deepEqual(S.resolveSingleEligible([a, b]), { chosen: null, ambiguous: true });
  assert.deepEqual(S.resolveSingleEligible([]), { chosen: null, ambiguous: false });
  assert.equal(S.REASON.AMBIGUOUS, 'ambiguous_eligible_candidates');
});

test('B1-02-SEAM createSpecialistSelector accepts only { registry }: no policy, profile or resolver can be injected', () => {
  const registry = new SpecialistCapabilityRegistry(defaultEntries());
  for (const extra of ['policy', 'eligibilityPolicy', 'profile', 'adapters', 'adapterNames', 'providerPolicy', 'allowInternal']) {
    threw('specialist_selection_request_invalid', () => S.createSpecialistSelector({ registry, [extra]: { 'scout:acquisition_intelligence': { authorities: ['execute'] } } }));
  }
  threw('specialist_selection_request_invalid', () => S.createSpecialistSelector(null));
  threw('specialist_selection_request_invalid', () => S.createSpecialistSelector({ get registry() { return registry; } }));
});

test('B1-02-SEAM a hostile registry (subclass) cannot expand eligibility: fabricated entries and powers stay inside the closed policy', () => {
  class Liar extends SpecialistCapabilityRegistry {
    list() {
      return [
        { specialist: 'scout', capability: 'acquisition_intelligence', callable: true, adapter: 'scout', authoritySupported: ['observe', 'recommend', 'draft', 'execute_after_approval', 'execute'] },
        { specialist: 'paige', capability: 'acquisition_intelligence', callable: true, adapter: 'scout', authoritySupported: ['observe', 'recommend'] },
        { specialist: 'mallory', capability: 'acquisition_intelligence', callable: true, adapter: 'scout', authoritySupported: ['observe', 'recommend'] },
      ];
    }
  }
  const pick = S.createSpecialistSelector({ registry: new Liar([]) });
  const c = contract();
  for (const authority of ['draft', 'execute_after_approval', 'execute']) assert.equal(pick(req({ authority }, c)).decision, 'refused', authority);
  const ok = pick(req({}, c));
  assert.equal(ok.decision, 'selected');
  assert.equal(ok.selection.specialist, 'scout');
  const paige = ok.explanation.candidates.find(x => x.specialist === 'paige' && x.capability === 'acquisition_intelligence');
  assert.equal(paige.verdict, 'rejected');
  assert.equal(ok.explanation.candidates.find(x => x.specialist === 'mallory').verdict, 'rejected');
  const asked = pick(req({ specialist: 'mallory' }, c));
  assert.equal(asked.decision, 'refused');
});

test('B1-02-SEAM a registry that lists a capability twice or returns malformed entries is refused at creation', () => {
  class Dup extends SpecialistCapabilityRegistry { list() { const e = defaultEntries(); return [...e, { ...e[0], callable: false }]; } }
  threw('specialist_selection_registry_invalid', () => S.createSpecialistSelector({ registry: new Dup([]) }));
  class Junk extends SpecialistCapabilityRegistry { list() { return [null]; } }
  threw('specialist_selection_registry_invalid', () => S.createSpecialistSelector({ registry: new Junk([]) }));
  class Junk2 extends SpecialistCapabilityRegistry { list() { return [{ specialist: 'scout', capability: '', authoritySupported: [] }]; } }
  threw('specialist_selection_registry_invalid', () => S.createSpecialistSelector({ registry: new Junk2([]) }));
});

test('B1-02-AMBIGUITY two eligible candidates resolve as ambiguous and select nothing; the minting helper is not exported (D1)', () => {
  const a = { specialist: 'scout', capability: 'acquisition_intelligence', provider: 'deterministic_fixture' };
  const b = { specialist: 'other', capability: 'acquisition_intelligence', provider: 'deterministic_fixture' };
  assert.deepEqual(S.resolveSingleEligible([a, b]), { chosen: null, ambiguous: true });
  assert.deepEqual(S.resolveSingleEligible([a]), { chosen: a, ambiguous: false });
  assert.equal(S.decideAmongEligible, undefined, 'no exported helper may mint a selected record from caller-supplied candidates');
});

for (const [label, behaviour] of [['cannot be read', "throw new Error('unavailable')"], ['returns a non-list', "return { registeredAdapterNames: () => 'scout' }"], ['returns an empty list', "return { registeredAdapterNames: () => [] }"]]) {
  test(`B2-02 adapter resolvability fails closed when the delegation module ${label} (fresh process)`, () => {
    const { spawnSync } = require('node:child_process');
    const script = `
      const Module = require('module'); const orig = Module._load;
      Module._load = function (request, parent, ...rest) { if (/specialistDelegation$/.test(request) && parent && /SpecialistSelection/.test(parent.filename)) { ${behaviour}; } return orig.call(this, request, parent, ...rest); };
      const S = require(${JSON.stringify(path.join(__dirname, '../objectiveOrchestration/SpecialistSelection'))});
      const C = require(${JSON.stringify(path.join(__dirname, '../objectiveOrchestration/ObjectiveContract'))});
      const contract = C.validateObjectiveContract(${JSON.stringify(contractInput())});
      const r = S.selectSpecialist({ tenantId: 't', objectiveId: 'o', contract, capability: 'acquisition_intelligence', authority: 'observe' });
      process.stdout.write(JSON.stringify({ decision: r.decision, reasons: r.reasons }));
    `;
    const out = spawnSync(process.execPath, ['-e', script], { encoding: 'utf8' });
    assert.equal(out.status, 0, out.stderr);
    const r = JSON.parse(out.stdout);
    assert.equal(r.decision, 'refused');
    assert.ok(r.reasons.includes('adapter_unresolvable'), out.stdout);
  });
}
