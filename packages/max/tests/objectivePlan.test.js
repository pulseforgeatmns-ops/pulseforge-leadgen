'use strict';

/**
 * MAX-P0-005 Package B / B1-01 -- behavioral regressions for ObjectivePlan.
 * Tags: B3-01..B3-06 (acceptance criteria) and R1/R2/R6 (mandatory refinements
 * 1, 2 and 6). Every negative case asserts the specific refusal code, so a
 * guard that is removed or weakened fails here rather than passing by accident.
 */

const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');

const C = require('../objectiveOrchestration/ObjectiveContract');
const P = require('../objectiveOrchestration/ObjectivePlan');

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
const NOW = Date.now();
const fresh = () => ({ evidenceRefs: ['ref-a', 'ref-b', 'ref-c'], capturedAt: new Date(NOW - 1000).toISOString() });
function build(c = contract(), over = {}) {
  return P.buildScoutPlan({ tenantId: 't1', objectiveId: 'o1', contract: c, context: fresh(), now: NOW, ...over });
}
const clone = (v) => JSON.parse(JSON.stringify(v));
function mutate(plan, fn, { keepFingerprint = false } = {}) { const p = clone(plan); if (!keepFingerprint) delete p.fingerprint; fn(p, (id) => p.steps.find(s => s.stepId === id)); return p; }
function refused(code, fn) {
  assert.throws(fn, (e) => { assert.ok(e instanceof P.ObjectivePlanError, `expected ObjectivePlanError, got ${e && e.name}: ${e && e.message}`); assert.equal(e.code, code, `${e.code}: ${e.message}`); return true; });
}
const validate = (plan, c = contract(), opts = {}) => P.validateObjectivePlan(plan, c, { ...BIND, now: NOW, tenantId: 't1', objectiveId: 'o1', ...opts });
const BIND = { tenantId: 't1', objectiveId: 'o1' };

/* ----------------------------------------------------------------- B3-01 */

test('B3-01 a template-built plan validates and carries the contract binding', () => {
  const c = contract();
  const v = validate(build(c), c);
  assert.equal(v.schemaVersion, 1);
  assert.equal(v.revision, 1);
  assert.equal(v.template, P.SCOUT_TEMPLATE);
  assert.equal(v.contractFingerprint, C.fingerprint(c));
  assert.deepEqual(v.steps.map(s => s.stepId), ['observe', 'recommend', 'verify']);
  assert.match(v.fingerprint, /^[0-9a-f]{64}$/);
});

test('B3-01 strict schema: unknown fields are refused at every level', () => {
  const c = contract(); const plan = build(c);
  refused('objective_plan_unknown_field', () => validate({ ...plan, extra: 1 }, c));
  refused('objective_plan_unknown_field', () => validate(mutate(plan, (p, s) => { s('observe').surprise = true; }), c));
  refused('objective_plan_unknown_field', () => validate(mutate(plan, (p) => { p.completion.extra = 1; }), c));
  refused('objective_plan_unknown_field', () => validate(mutate(plan, (p, s) => { s('observe').actionClass = 'send_email'; }), c));
  refused('objective_plan_unknown_field', () => validate(mutate(plan, (p, s) => { s('observe').input.leak = 'x'; }), c));
  refused('objective_plan_unknown_field', () => validate(mutate(plan, (p, s) => { s('verify').input = { x: 1 }; }), c));
});

test('B3-01 missing required fields, wrong types and unsupported versions are refused', () => {
  const c = contract(); const plan = build(c);
  for (const k of ['schemaVersion', 'revision', 'template', 'tenantId', 'objectiveId', 'contractFingerprint', 'steps', 'completion']) {
    const p = clone(plan); delete p[k];
    assert.throws(() => validate(p, c), P.ObjectivePlanError, `missing ${k}`);
  }
  for (const bad of [null, undefined, [], 'plan', 7]) assert.throws(() => validate(bad, c), P.ObjectivePlanError);
  refused('objective_plan_version_unsupported', () => validate({ ...plan, schemaVersion: 2 }, c));
  refused('objective_plan_template_unapproved', () => validate({ ...plan, template: 'free_form' }, c));
  refused('objective_plan_replan_unsupported', () => validate({ ...plan, revision: 2 }, c));
  refused('objective_plan_tenant_mismatch', () => validate(plan, c, { tenantId: 'other' }));
  refused('objective_plan_objective_mismatch', () => validate(plan, c, { objectiveId: 'other' }));
  refused('objective_plan_contract_mismatch', () => validate(plan, contract({ escalationPolicy: 'different' })));
});

/* ----------------------------------------------------------------- B3-02 */

test('B3-02 the Scout template is deterministic and has the reviewed shape', () => {
  const c = contract();
  const a = build(c); const b = build(c);
  assert.deepEqual(a, b);
  assert.equal(P.planFingerprint(a), P.planFingerprint(b));
  const [observe, recommend, verify] = a.steps;
  assert.deepEqual([observe.authority, recommend.authority, verify.authority], ['observe', 'recommend', 'observe']);
  assert.deepEqual(recommend.dependsOn, ['observe']);
  assert.deepEqual(verify.dependsOn, ['recommend']);
  assert.equal(verify.provider, null);
  assert.equal(observe.provider, 'deterministic_fixture');
  assert.deepEqual(verify.coversPredicates, c.successPredicates);
  for (const s of a.steps) assert.equal(s.deadlineAt, c.deadlineAt);
});

test('B3-02 the template refuses what the contract cannot hold or permit', () => {
  refused('objective_plan_infeasible', () => build(contract({ plan: { maxSteps: 2, maxChildren: 5, maxReplans: 0, maxRetries: 0 } })));
  refused('objective_plan_infeasible', () => build(contract({ plan: { maxSteps: 5, maxChildren: 2, maxReplans: 0, maxRetries: 0 } })));
  refused('objective_plan_specialist_unapproved', () => build(contract({ allowedSpecialists: [] })));
  refused('objective_plan_provider_unapproved', () => build(contract({ allowedProviders: [] })));
  refused('objective_plan_replan_unsupported', () => build(contract(), { revision: 2 }));
  refused('objective_plan_context_stale', () => build(contract(), { context: { evidenceRefs: ['r'], capturedAt: new Date(NOW - 61_000).toISOString() } }));
  assert.throws(() => build(contract(), { context: { evidenceRefs: ['r'], capturedAt: 'yesterday' } }), P.ObjectivePlanError);
  assert.throws(() => build(contract(), { context: { capturedAt: new Date(NOW).toISOString() } }), P.ObjectivePlanError);
  assert.throws(() => build(contract(), { context: { surprise: 1 } }), P.ObjectivePlanError);
});

test('B3-02 a plan built without context validates and carries empty step input', () => {
  const c = contract();
  const v = validate(P.buildScoutPlan({ tenantId: 't1', objectiveId: 'o1', contract: c, now: NOW }), c);
  assert.deepEqual(v.steps.find(s => s.stepId === 'observe').input, {});
});

/* ----------------------------------------------------------------- B3-03 */

test('B3-03 R6 fingerprints ignore only semantically unordered ordering', () => {
  const c = contract(); const plan = build(c);
  const base = P.planFingerprint(plan);
  assert.equal(P.planFingerprint({ ...plan, steps: [...plan.steps].reverse() }), base, 'step declaration order is not semantic');
  const shuffled = mutate(plan, (p, s) => {
    s('verify').coversPredicates.reverse();
    p.completion.requiredPredicates.reverse();
  });
  assert.equal(P.planFingerprint(shuffled), base);
  // dependsOn is a set: add a second edge in both orders.
  const wide = (order) => mutate(plan, (p, s) => { s('verify').dependsOn = order; });
  assert.equal(P.planFingerprint(wide(['recommend', 'observe'])), P.planFingerprint(wide(['observe', 'recommend'])));
});

test('B3-03 R6 meaningful ordering is preserved and changes the fingerprint', () => {
  const c = contract(); const plan = build(c);
  const reordered = mutate(plan, (p, s) => { s('observe').input.evidenceRefs.reverse(); s('recommend').input = {}; });
  assert.notEqual(P.planFingerprint(reordered), P.planFingerprint(plan));
  assert.deepEqual(validate(reordered, c).steps.find(s => s.stepId === 'observe').input.evidenceRefs, ['ref-c', 'ref-b', 'ref-a']);
});

test('B3-03 R6 the builder preserves ranked evidence order end to end', () => {
  const c = contract();
  const ranked = ['zeta', 'alpha', 'mid'];
  const plan = build(c, { context: { evidenceRefs: ranked, capturedAt: new Date(NOW - 1).toISOString() } });
  assert.deepEqual(plan.steps.find(s => s.stepId === 'observe').input.evidenceRefs, ranked);
  assert.deepEqual(derive(plan, c)[0].immutableInput.input.evidenceRefs, ranked);
});

test('B3-03 any semantic change changes the fingerprint; embedded fingerprints are verified', () => {
  const c = contract(); const plan = build(c); const base = P.planFingerprint(plan);
  for (const fn of [
    (p, s) => { s('observe').retryBudget = 0; },
    (p, s) => { s('observe').budget.usd = 0.1; },
    (p, s) => { s('observe').authority = 'recommend'; },
    (p, s) => { s('observe').input.capturedAt = new Date(NOW - 2000).toISOString(); },
    (p) => { p.objectiveId = 'o2'; },
    (p) => { p.tenantId = 't2'; },
  ]) assert.notEqual(P.planFingerprint(mutate(plan, fn)), base);
  const v = validate(plan, c);
  assert.equal(validate(v, c).fingerprint, v.fingerprint, 'a validated plan re-validates to itself');
  refused('objective_plan_fingerprint_mismatch', () => validate({ ...clone(v), fingerprint: 'f'.repeat(64) }, c));
  refused('objective_plan_fingerprint_mismatch', () => validate(mutate(v, (p, s) => { s('observe').retryBudget = 0; }, { keepFingerprint: true }), c));
});

/* ----------------------------------------------------------------- B3-04 */

test('B3-04 dependency validation rejects unknown, self, duplicate and cyclic edges', () => {
  const c = contract(); const plan = build(c);
  refused('objective_plan_unknown_dependency', () => validate(mutate(plan, (p, s) => { s('verify').dependsOn = ['recommend', 'ghost']; }), c));
  refused('objective_plan_cycle', () => validate(mutate(plan, (p, s) => { s('recommend').dependsOn = ['recommend']; }), c));
  refused('objective_plan_cycle', () => validate(mutate(plan, (p, s) => { s('observe').dependsOn = ['recommend']; }), c));
  refused('objective_plan_cycle', () => validate(mutate(plan, (p, s) => { s('observe').dependsOn = ['verify']; }), c));
  refused('objective_plan_duplicate_step', () => validate(mutate(plan, (p) => { p.steps.push(clone(p.steps[0])); }), c));
  assert.throws(() => validate(mutate(plan, (p, s) => { s('verify').dependsOn = ['recommend', 'recommend']; }), c), P.ObjectivePlanError);
  // stepId grammar is pinned for the intended reason by the dedicated F-STEPID test below.
});

test('B3-04 steps the completion verifier does not depend on are refused', () => {
  const c = contract(); const plan = build(c);
  const orphan = mutate(plan, (p) => {
    p.steps.push({ ...clone(p.steps[0]), stepId: 'stray', dependsOn: [], budget: {}, retryBudget: 0, input: {} });
  });
  refused('objective_plan_orphan_step', () => validate(orphan, c));
  refused('objective_plan_verifier_invalid', () => validate(mutate(plan, (p) => { p.completion.verifierStepId = 'recommend'; }), c));
  refused('objective_plan_verifier_invalid', () => validate(mutate(plan, (p) => { p.completion.verifierStepId = 'missing'; }), c));
});

test('B3-04 a dependent that expires before its dependency is refused', () => {
  const c = contract(); const plan = build(c);
  const early = new Date(NOW + 1000).toISOString();
  refused('objective_plan_deadline_exceeded', () => validate(mutate(plan, (p, s) => { s('recommend').deadlineAt = early; }), c));
  assert.ok(validate(mutate(plan, (p, s) => { s('observe').deadlineAt = early; }), c), 'a dependency may expire before its dependent');
});

/* ----------------------------------------------------------------- B3-05 */

test('B3-05 R1 budgets are enforced per dimension in aggregate across all steps', () => {
  const c = contract(); const plan = build(c);
  const exact = mutate(plan, (p, s) => { s('observe').budget.usd = 0.5; s('recommend').budget.usd = 0.5; });
  assert.ok(validate(exact, c), 'sum equal to the cap is allowed');
  refused('objective_plan_budget_exceeded', () => validate(mutate(plan, (p, s) => { s('observe').budget.usd = 0.5; s('recommend').budget.usd = 0.500001; }), c));
  // Each step is individually within the cap; only the aggregate breaks it.
  refused('objective_plan_budget_exceeded', () => validate(mutate(plan, (p, s) => { s('observe').budget.calls = 6; s('recommend').budget.calls = 6; }), c));
  refused('objective_plan_budget_exceeded', () => validate(mutate(plan, (p, s) => { s('verify').budget.usd = 0.9; }), c));
  refused('objective_plan_budget_exceeded', () => validate(mutate(plan, (p, s) => { s('observe').budget.invented = 1; }), c));
  assert.throws(() => validate(mutate(plan, (p, s) => { s('observe').budget.usd = -0.1; }), c), P.ObjectivePlanError);
  assert.throws(() => validate(mutate(plan, (p, s) => { s('observe').budget.usd = '0.1'; }), c), P.ObjectivePlanError);
  assert.throws(() => validate(mutate(plan, (p, s) => { s('observe').budget.usd = 1e-9; }), c), P.ObjectivePlanError);
  assert.throws(() => validate(mutate(plan, (p, s) => { s('observe').budget = []; }), c), P.ObjectivePlanError);
});

test('B3-05 the template never allocates more than any contract cap, whatever the cap', () => {
  for (const caps of [{ usd: 1 }, { usd: 0.1, calls: 7 }, { usd: 0.000003 }, { n: 0 }, { a: 100, b: 0.333333, c: 1e6 }]) {
    const c = contract({ budget: { caps } });
    const v = validate(build(c), c);
    for (const [dim, cap] of Object.entries(caps)) {
      const sum = v.steps.reduce((t, s) => t + Math.round(s.budget[dim] * 1e6), 0);
      assert.ok(sum <= Math.floor(cap * 1e6 + 1e-6), `${dim}: ${sum} > cap`);
    }
  }
});

test('B3-05 retry budgets are bounded per step and in aggregate', () => {
  const c = contract(); const plan = build(c);
  assert.ok(validate(mutate(plan, (p, s) => { s('observe').retryBudget = 4; s('recommend').retryBudget = 0; }), c));
  refused('objective_plan_retry_exceeded', () => validate(mutate(plan, (p, s) => { s('observe').retryBudget = 3; s('recommend').retryBudget = 2; }), c));
  refused('objective_plan_retry_exceeded', () => validate(mutate(plan, (p, s) => { s('observe').retryBudget = 5; }), c));
  assert.throws(() => validate(mutate(plan, (p, s) => { s('observe').retryBudget = -1; }), c), P.ObjectivePlanError);
  assert.throws(() => validate(mutate(plan, (p, s) => { s('observe').retryBudget = 1.5; }), c), P.ObjectivePlanError);
});

test('B3-05 step and child ceilings come from the contract, never wider', () => {
  const c = contract({ plan: { maxSteps: 3, maxChildren: 3, maxReplans: 0, maxRetries: 0 } });
  assert.ok(validate(build(c), c));
  const extra = (c2) => mutate(build(c2), (p) => {
    p.steps.push({ ...clone(p.steps[0]), stepId: 'extra', dependsOn: [], budget: {}, retryBudget: 0, input: {} });
    p.steps.find(s => s.stepId === 'verify').dependsOn.push('extra');
  });
  refused('objective_plan_step_ceiling', () => validate(extra(c), c));
  const wideSteps = contract({ plan: { maxSteps: 3, maxChildren: 64 > C.MAX_CHILDREN ? C.MAX_CHILDREN : 64, maxReplans: 0, maxRetries: 0 } });
  refused('objective_plan_step_ceiling', () => validate(extra(wideSteps), wideSteps));
  const narrowKids = contract({ plan: { maxSteps: 10, maxChildren: 3, maxReplans: 0, maxRetries: 0 } });
  refused('objective_plan_child_ceiling', () => validate(extra(narrowKids), narrowKids));
  assert.equal(P.planningLimits(contract({ plan: { maxSteps: C.MAX_STEPS, maxChildren: C.MAX_CHILDREN, maxReplans: C.MAX_REPLANS, maxRetries: C.MAX_RETRIES } })).maxChildren, C.MAX_CHILDREN);
  assert.throws(() => contract({ plan: { maxSteps: C.MAX_STEPS + 1, maxChildren: 1, maxReplans: 0, maxRetries: 0 } }));
});

test('B3-05 R2 planning limits are objective-specific; refusals, attempts and replans are distinct', () => {
  const lim = (maxReplans) => P.planningLimits(contract({ plan: { maxSteps: 5, maxChildren: 5, maxReplans, maxRetries: 0 } }));
  assert.equal(lim(0).maxRefusals, 1);
  assert.equal(lim(2).maxRefusals, 3);
  assert.equal(lim(C.MAX_REPLANS).maxRefusals, C.MAX_REPLANS, 'the global ceiling narrows, never widens');
  assert.equal(lim(2).replansSupported, false);
  const c = contract();
  assert.equal(P.planningBudget(c, { attempts: 0, refusals: 0 }).allowed, true);
  assert.equal(P.planningBudget(c, { attempts: 0, refusals: 2 }).allowed, true, 'refusals do not consume the initial attempt');
  assert.equal(P.planningBudget(c, { attempts: 0, refusals: 3 }).reason, 'refusal_limit_reached');
  assert.equal(P.planningBudget(c, { attempts: 1, refusals: 0 }).reason, 'initial_attempt_consumed');
  assert.equal(P.planningBudget(c, { attempts: 0, refusals: 0 }, 'replan').reason, 'replan_unsupported');
  assert.equal(P.planningBudget(contract({ plan: { maxSteps: 5, maxChildren: 5, maxReplans: 0, maxRetries: 0 } }), { attempts: 0, refusals: 1 }).allowed, false);
});

test('R3-F7 the refusal ceiling is exactly min(8, maxReplans + 1) for every approved maxReplans', () => {
  for (let m = 0; m <= C.MAX_REPLANS; m++) {
    const c = contract({ plan: { maxSteps: 5, maxChildren: 5, maxReplans: m, maxRetries: 0 } });
    const ceiling = Math.min(8, m + 1);
    assert.equal(P.planningLimits(c).maxRefusals, ceiling, `maxReplans ${m}`);
    assert.equal(P.planningBudget(c, { attempts: 0, refusals: ceiling - 1 }).allowed, true, `${ceiling - 1} refusals still allowed`);
    assert.equal(P.planningBudget(c, { attempts: 0, refusals: ceiling }).reason, 'refusal_limit_reached', `${ceiling} refusals exhausts`);
    assert.equal(P.planningBudget(c, { attempts: 0, refusals: ceiling + 5 }).reason, 'refusal_limit_reached');
  }
  assert.equal(C.MAX_REPLANS, 8, 'premise: the global ceiling is 8');
});

test('R3-F7 refusal-versus-attempt precedence is explicit: refusal ceiling > replan unsupported > attempt consumed', () => {
  const c = contract({ plan: { maxSteps: 5, maxChildren: 5, maxReplans: 1, maxRetries: 0 } }); // ceiling 2
  const reason = (counters, kind) => P.planningBudget(c, counters, kind).reason;
  // refusal ceiling wins over a consumed attempt and over a replan request
  assert.equal(reason({ attempts: 1, refusals: 2 }), 'refusal_limit_reached');
  assert.equal(reason({ attempts: 1, refusals: 2 }, 'replan'), 'refusal_limit_reached');
  assert.equal(reason({ attempts: 0, refusals: 2 }, 'replan'), 'refusal_limit_reached');
  // replan unsupported wins over a consumed attempt
  assert.equal(reason({ attempts: 1, refusals: 1 }, 'replan'), 'replan_unsupported');
  assert.equal(reason({ attempts: 0, refusals: 1 }, 'replan'), 'replan_unsupported');
  // attempt consumed only when nothing earlier applies
  assert.equal(reason({ attempts: 1, refusals: 1 }), 'initial_attempt_consumed');
  assert.equal(reason({ attempts: 7, refusals: 0 }), 'initial_attempt_consumed');
  // a refusal is never an attempt: refusals below the ceiling leave the attempt available
  assert.equal(P.planningBudget(c, { attempts: 0, refusals: 1 }).allowed, true);
  // allowed results carry no reason; refused results always do
  assert.equal(P.planningBudget(c, { attempts: 0, refusals: 0 }).reason, null);
});

test('R3-F7 planning counters are validated without coercion and unused inputs are refused', () => {
  const c = contract();
  const ok = { attempts: 0, refusals: 0 };
  const refusedCounter = (fn) => refused('objective_plan_counter_invalid', fn);
  for (const bad of [-1, 1.5, '1', null, undefined, true, false, [], {}, NaN, Infinity, -Infinity, 2 ** 53, 10n, '', ' ']) {
    refusedCounter(() => P.planningBudget(c, { ...ok, attempts: bad }));
    refusedCounter(() => P.planningBudget(c, { ...ok, refusals: bad }));
  }
  refusedCounter(() => P.planningBudget(c, { refusals: 0 }));            // attempts missing
  refusedCounter(() => P.planningBudget(c, { attempts: 0 }));            // refusals missing
  refusedCounter(() => P.planningBudget(c, {}));
  refusedCounter(() => P.planningBudget(c));
  for (const bad of [null, 0, 'x', [], true]) refusedCounter(() => P.planningBudget(c, bad));
  // the former `replans` counter is not read by anything, so it is refused rather than ignored
  for (const extra of ['replans', 'deduplicated', 'refusalId', 'replay', 'persisted', 'now']) refusedCounter(() => P.planningBudget(c, { ...ok, [extra]: 0 }));
  for (const kind of ['', 'INITIAL', 'refusal', 'retry', null, 0, true, {}, []]) refusedCounter(() => P.planningBudget(c, ok, kind));
  assert.equal(P.planningBudget(c, ok, undefined).allowed, true, 'kind defaults to initial only when omitted');
  // contract plan fields are not coerced either
  const raw = { plan: { maxSteps: 5, maxChildren: 5, maxReplans: '2', maxRetries: 0 } };
  assert.throws(() => P.planningLimits(raw), P.ObjectivePlanError);
  assert.throws(() => P.planningBudget(raw, ok), P.ObjectivePlanError);
  assert.throws(() => P.planningLimits({}), P.ObjectivePlanError);
});

test('R3-F7 the pure module holds no refusal state and claims no durable identity or deduplication', () => {
  const c = contract(); const ok = { attempts: 0, refusals: 0 };
  const before = JSON.stringify(P.planningBudget(c, ok));
  for (let i = 0; i < 5; i++) assert.equal(JSON.stringify(P.planningBudget(c, ok)), before, 'pure: repeated identical calls never accumulate');
  const r = P.planningBudget(c, ok);
  assert.deepEqual(Object.keys(r).sort(), ['allowed', 'limits', 'reason']);
  assert.equal(JSON.stringify(r).match(/refusalId|dedup|persist|replay|ledger/i), null);
  assert.equal(Object.keys(P).some(k => /ledger|refusalStore|recordRefusal|dedup/i.test(k)), false);
  assert.ok(Object.isFrozen(r.limits));
});

test('B3-05 serialized size is bounded for the plan and for each step input', () => {
  const big = contract({ plan: { maxSteps: C.MAX_STEPS, maxChildren: C.MAX_CHILDREN, maxReplans: 0, maxRetries: 0 } });
  const plan = build(big);
  const refs = (i) => Array.from({ length: P.MAX_EVIDENCE_REFS }, (_, j) => `${i}-${j}-`.padEnd(128, 'x'));
  const huge = mutate(plan, (p) => {
    const verify = p.steps.find(s => s.stepId === 'verify');
    for (let i = 0; i < 31; i += 1) {
      p.steps.push({ ...clone(p.steps[0]), stepId: `s${i}`, dependsOn: [], budget: {}, retryBudget: 0, input: { evidenceRefs: refs(i), capturedAt: new Date(NOW - 1000).toISOString() } });
      verify.dependsOn.push(`s${i}`);
    }
  });
  refused('objective_plan_too_large', () => validate(huge, big));
  refused('objective_plan_too_large', () => validate(mutate(plan, (p, s) => { s('observe').input.pad = 'a'.repeat(P.MAX_STEP_INPUT_BYTES + 1); }), big));
  assert.throws(() => validate(mutate(plan, (p, s) => { s('observe').input.evidenceRefs = Array.from({ length: 11 }, (_, i) => `r${i}`); }), big), P.ObjectivePlanError);
  assert.throws(() => validate(mutate(plan, (p, s) => { s('observe').input.evidenceRefs = ['x'.repeat(129)]; }), big), P.ObjectivePlanError);
  assert.throws(() => validate(mutate(plan, (p, s) => { s('observe').input.evidenceRefs = ['dup', 'dup']; }), big), P.ObjectivePlanError);
});

/* ----------------------------------------------------------------- B3-06 */

test('B3-06 step and objective deadlines are validated', () => {
  const c = contract(); const plan = build(c);
  const late = new Date(new Date(c.deadlineAt).getTime() + 1).toISOString();
  refused('objective_plan_deadline_exceeded', () => validate(mutate(plan, (p, s) => { s('verify').deadlineAt = late; }), c));
  assert.throws(() => validate(mutate(plan, (p, s) => { s('observe').deadlineAt = 'tomorrow'; }), c), P.ObjectivePlanError);
  assert.throws(() => validate(mutate(plan, (p, s) => { s('observe').deadlineAt = '2030-01-01'; }), c), P.ObjectivePlanError);
  // A passed deadline is refused for a new plan, but an already admitted plan replays.
  const after = new Date(c.deadlineAt).getTime() + 1;
  refused('objective_plan_deadline_exceeded', () => P.validateObjectivePlan(plan, c, { ...BIND, now: after }));
  assert.ok(P.reconstructObjectivePlan(plan, c, { tenantId: 't1', objectiveId: 'o1' }), 'reconstruction never reads a clock');
  refused('objective_plan_deadline_exceeded', () => P.validateObjectivePlan(plan, c, { ...BIND, now: new Date(c.deadlineAt).getTime() }));
  assert.throws(() => P.validateObjectivePlan(plan, c, { ...BIND }), P.ObjectivePlanError, 'now must be supplied');
});

test('B3-06 evidence freshness boundary: fresh iff 0 <= age <= freshnessMs; 0 is never unlimited', () => {
  const at = new Date(NOW - 5000).toISOString();
  assert.equal(P.evidenceFresh(at, NOW, 5000), true, 'age == freshness is fresh');
  assert.equal(P.evidenceFresh(at, NOW, 4999), false, 'age == freshness + 1 is stale');
  assert.equal(P.evidenceFresh(new Date(NOW).toISOString(), NOW, 0), true, 'age 0 with freshness 0');
  assert.equal(P.evidenceFresh(new Date(NOW - 1).toISOString(), NOW, 0), false, 'freshness 0 is not unlimited');
  assert.equal(P.evidenceFresh(new Date(NOW + 1).toISOString(), NOW, 1e9), false, 'future capture is stale');
  assert.throws(() => P.evidenceFresh(at, NOW, -1), P.ObjectivePlanError);
  assert.throws(() => P.evidenceFresh('not-a-time', NOW, 1), P.ObjectivePlanError);
  const zero = contract({ evidenceFreshnessMs: 0 });
  refused('objective_plan_context_stale', () => build(zero));
  assert.ok(build(zero, { context: { evidenceRefs: ['r'], capturedAt: new Date(NOW).toISOString() } }));
  const c = contract(); const plan = build(c);
  refused('objective_plan_context_stale', () => validate(plan, c, { now: NOW + 120_000 }));
  assert.ok(P.reconstructObjectivePlan(plan, c, { tenantId: 't1', objectiveId: 'o1' }), 'reconstruction is not re-judged on freshness');
  refused('objective_plan_context_stale', () => validate(mutate(plan, (p, s) => { delete s('observe').input.capturedAt; }), c));
});

/* ------------------------------------------------- completion coverage */

test('B3-05 every required completion predicate must be covered', () => {
  const c = contract(); const plan = build(c);
  refused('objective_plan_predicate_uncovered', () => validate(mutate(plan, (p, s) => { s('verify').coversPredicates = ['lead_list_ready']; }), c));
  refused('objective_plan_predicate_uncovered', () => validate(mutate(plan, (p) => { p.completion.requiredPredicates = ['lead_list_ready']; }), c));
  refused('objective_plan_predicate_uncovered', () => validate(mutate(plan, (p) => { p.completion.requiredPredicates.push('extra_goal'); }), c));
  refused('objective_plan_predicate_unknown', () => validate(mutate(plan, (p, s) => { s('verify').coversPredicates = ['lead_list_ready', 'evidence_verified', 'invented']; }), c));
  assert.throws(() => validate(mutate(plan, (p) => { p.completion.requiredPredicates = []; }), c), P.ObjectivePlanError);
  // Coverage is verification authority: no upstream specialist step may claim any of it (F5).
  refused('objective_plan_verification_authority', () => validate(mutate(plan, (p, s) => { s('observe').coversPredicates = ['lead_list_ready']; }), c));
});

/* -------------------------------------------- specialist/provider/authority */

test('B3-04 specialists, providers, authority and action classes are explicit and closed', () => {
  const c = contract(); const plan = build(c);
  const rebind = (c2) => ({ ...plan, contractFingerprint: C.fingerprint(c2) });
  const noSpecialist = contract({ allowedSpecialists: [] });
  refused('objective_plan_specialist_unapproved', () => validate(rebind(noSpecialist), noSpecialist));
  const noProvider = contract({ allowedProviders: [] });
  refused('objective_plan_provider_unapproved', () => validate(rebind(noProvider), noProvider));
  // A callable registry capability that the plan policy has not reviewed is still refused.
  refused('objective_plan_capability_unapproved', () => validate(mutate(plan, (p, s) => { s('observe').specialist = 'paige'; s('observe').capability = 'social_content_publish'; }), c));
  refused('objective_plan_capability_unapproved', () => validate(mutate(plan, (p, s) => { s('observe').capability = 'acquisition_assessment'; }), c));
  refused('objective_plan_capability_unapproved', () => validate(mutate(plan, (p, s) => { s('verify').kind = 'specialist'; }), c));
  refused('objective_plan_capability_unapproved', () => validate(mutate(plan, (p, s) => { s('observe').specialist = '__proto__'; }), c));
  // Providers: only the reviewed fixture, only when the contract lists it, never null for a specialist.
  for (const provider of ['openai', 'gemini', '', 'deterministic_fixture ', 7, undefined]) {
    assert.throws(() => validate(mutate(plan, (p, s) => { s('observe').provider = provider; }), c), P.ObjectivePlanError, `provider ${String(provider)}`);
  }
  refused('objective_plan_provider_unapproved', () => validate(mutate(plan, (p, s) => { s('observe').provider = null; }), c));
  refused('objective_plan_provider_unapproved', () => validate(mutate(plan, (p, s) => { s('verify').provider = 'deterministic_fixture'; }), c));
  // Authority never exceeds recommend; execute is never inferred; no silent downgrade by name tricks.
  for (const authority of ['draft', 'execute_after_approval', 'execute', 'admin', 'constructor', '', null]) {
    assert.throws(() => validate(mutate(plan, (p, s) => { s('observe').authority = authority; }), c), P.ObjectivePlanError, `authority ${String(authority)}`);
  }
  refused('objective_plan_authority_exceeded', () => validate(mutate(plan, (p, s) => { s('observe').authority = 'execute'; }), c));
  refused('objective_plan_authority_exceeded', () => validate(mutate(plan, (p, s) => { s('verify').authority = 'recommend'; }), c));
});

test('B3-04 Anthropic can never appear in a plan structure', () => {
  const c = contract(); const plan = build(c);
  for (const field of ['provider', 'capability', 'specialist', 'kind']) {
    for (const value of ['anthropic', 'Claude', 'claude-3', 'my-ANTHROPIC-fixture']) {
      refused('objective_plan_provider_retired', () => validate(mutate(plan, (p, s) => { s('observe')[field] = value; }), c));
    }
  }
  refused('objective_plan_provider_retired', () => validate({ ...plan, template: 'claude_template' }, c));
  assert.throws(() => contract({ allowedProviders: ['anthropic'] }), (e) => e.code === 'objective_contract_provider_retired');
  // Free-text evidence references are data, not provider structure.
  const ok = build(c, { context: { evidenceRefs: ['Claude Cafe lead'], capturedAt: new Date(NOW - 1).toISOString() } });
  assert.ok(validate(ok, c));
});

test('B3-04 a hostile contract or plan cannot be admitted through prototype tricks', () => {
  const c = contract(); const plan = build(c);
  refused('objective_plan_budget_exceeded', () => validate(mutate(plan, (p, s) => { s('observe').budget.constructor = 1; }), c));
  refused('objective_plan_budget_exceeded', () => validate(mutate(plan, (p, s) => { s('observe').budget.toString = 1; }), c));
  const proto = JSON.parse(JSON.stringify(plan).replace('"retryBudget":2', '"__proto__":{"x":1},"retryBudget":2'));
  assert.throws(() => validate(proto, c), P.ObjectivePlanError);
  assert.equal({}.x, undefined, 'validation never pollutes Object.prototype');
});

/* ------------------------------------------------ pure child derivation */

function derive(plan, c, over = {}) {
  return P.deriveChildTaskInputs({ plan, contract: c, tenantId: 't1', objectiveId: 'o1', rootTaskId: 'root-1', now: NOW, ...over });
}
function reconstruct(plan, c, over = {}) {
  return P.reconstructChildTaskInputs({ plan, contract: c, tenantId: 't1', objectiveId: 'o1', rootTaskId: 'root-1', ...over });
}

test('B3-06 child derivation is pure, deterministic and dependency-ordered', () => {
  const c = contract(); const plan = build(c);
  const a = derive(plan, c);
  const b = derive(clone(plan), c);
  assert.deepEqual(a, b);
  assert.deepEqual(a.map(x => x.executionScope.stepId), ['observe', 'recommend', 'verify']);
  assert.deepEqual(derive({ ...plan, steps: [...plan.steps].reverse() }, c), a, 'declaration order cannot change the derivation');
  assert.ok(Object.isFrozen(a) && Object.isFrozen(a[0]) && Object.isFrozen(a[0].immutableInput));
});

test('B3-06 derived children are tenant-bound, mission-less and carry exactly the validated step', () => {
  const c = contract(); const plan = build(c);
  const v = validate(plan, c);
  const [observe, recommend, verify] = derive(plan, c);
  for (const child of [observe, recommend, verify]) {
    assert.equal(child.tenantId, 't1');
    assert.equal(child.objectiveId, 'o1');
    assert.equal(child.missionId, null);
    assert.equal(child.parentTaskId, 'root-1');
    assert.deepEqual(child.dependencyTaskIds, []);
    assert.equal(child.executionScope.missionOwnership, 'none');
    assert.equal(child.immutableInput.planFingerprint, v.fingerprint);
    assert.equal(child.immutableInput.contractFingerprint, C.fingerprint(c));
  }
  assert.equal(observe.logicalKey, 'objective-step:v1:2:o1:r1:observe');
  assert.deepEqual(recommend.dependencyRefs, [{ kind: 'objective_step', stepId: 'observe', logicalKey: observe.logicalKey }]);
  assert.deepEqual(observe.dependencyRefs, []);
  assert.equal(observe.specialist, 'scout');
  assert.equal(verify.specialist, P.INTERNAL_VERIFIER_SPECIALIST);
  assert.equal(verify.executionScope.role, P.VERIFIER_SCOPE_ROLE);
  assert.equal(observe.executionScope.role, P.STEP_SCOPE_ROLE);
  assert.equal(observe.retryBudget, 2);
  assert.equal(observe.deadlineAt, c.deadlineAt);
  assert.deepEqual(observe.immutableInput.input.evidenceRefs, ['ref-a', 'ref-b', 'ref-c']);
  assert.equal(observe.immutableInput.authority, 'observe');
  assert.equal(observe.immutableInput.provider, 'deterministic_fixture');
  // Never authority-bearing beyond the step: no action class, no execution fields.
  for (const child of [observe, recommend, verify]) {
    for (const k of ['actionClass', 'executionMode', 'allowedActionClasses']) assert.equal(Object.hasOwn(child.immutableInput, k), false);
  }
});

test('B3-06 derivation refuses a foreign tenant/objective, a tampered plan and a blank root', () => {
  const c = contract(); const plan = build(c);
  refused('objective_plan_tenant_mismatch', () => derive(plan, c, { tenantId: 't2' }));
  refused('objective_plan_objective_mismatch', () => derive(plan, c, { objectiveId: 'o2' }));
  refused('objective_plan_budget_exceeded', () => derive(mutate(plan, (p, s) => { s('observe').budget.usd = 5; }), c));
  refused('objective_plan_authority_exceeded', () => derive(mutate(plan, (p, s) => { s('recommend').authority = 'execute'; }), c));
  refused('objective_plan_contract_mismatch', () => derive(plan, contract({ escalationPolicy: 'other' })));
  assert.throws(() => derive(plan, c, { rootTaskId: '' }), P.ObjectivePlanError);
  assert.throws(() => derive(plan, c, { rootTaskId: undefined }), P.ObjectivePlanError);
});

test('B3-06 the same plan under a different contract revision never derives equal children', () => {
  const c1 = contract(); const c2 = contract({ escalationPolicy: 'different' });
  const p1 = build(c1); const p2 = build(c2);
  assert.notEqual(derive(p1, c1)[0].immutableInput.planFingerprint, derive(p2, c2)[0].immutableInput.planFingerprint);
});

/* ------------------------------------------------------------- purity */

test('B3-06 the module is pure: it neither reads the clock nor randomness, and never mutates inputs', () => {
  const c = contract();
  const realNow = Date.now; const realRandom = Math.random;
  const ctx = Object.freeze({ evidenceRefs: Object.freeze(['r1']), capturedAt: new Date(NOW - 10).toISOString() });
  Date.now = () => { throw new Error('clock read'); };
  Math.random = () => { throw new Error('random read'); };
  try {
    const plan = P.buildScoutPlan({ tenantId: 't1', objectiveId: 'o1', contract: c, context: ctx, now: NOW });
    const frozen = JSON.parse(JSON.stringify(plan));
    const deepFreeze = (v) => { if (v && typeof v === 'object') { Object.freeze(v); Object.values(v).forEach(deepFreeze); } return v; };
    deepFreeze(plan);
    const valid = P.validateObjectivePlan(plan, c, { ...BIND, now: NOW });
    P.deriveChildTaskInputs({ plan, contract: c, tenantId: 't1', objectiveId: 'o1', rootTaskId: 'root', now: NOW });
    P.reconstructChildTaskInputs({ plan, contract: c, tenantId: 't1', objectiveId: 'o1', rootTaskId: 'root' });
    assert.deepEqual(JSON.parse(JSON.stringify(plan)), frozen, 'input plan is untouched');
    assert.ok(Object.isFrozen(valid) && Object.isFrozen(valid.steps));
  } finally { Date.now = realNow; Math.random = realRandom; }
});

test('B3-06 source has no I/O, timer, provider, persistence or environment access', () => {
  const src = fs.readFileSync(path.join(__dirname, '../objectiveOrchestration/ObjectivePlan.js'), 'utf8')
    .replace(/\/\*[\s\S]*?\*\//g, '').replace(/\/\/.*$/gm, '');
  const requires = [...src.matchAll(/require\(\s*['"]([^'"]+)['"]\s*\)/g)].map(m => m[1]);
  assert.deepEqual(requires.sort(), ['./ObjectiveBudget', './ObjectiveContract', './SpecialistSelection']); // B1-02: eligibility policy is owned by SpecialistSelection
  for (const banned of [/\bDate\.now\b/, /new Date\(\s*\)/, /\bsetTimeout\b/, /\bsetInterval\b/, /\bsetImmediate\b/, /Math\.random/, /process\.env/, /\bfetch\b/, /\bawait\b/, /\basync\b/, /\bpool\b/, /\.query\(/]) {
    assert.equal(banned.test(src), false, `banned construct: ${banned}`);
  }
});

/* ====================================================== B1-01-R1 (F1/F5/F6/F9) */

const { createDefaultCapabilityRegistry } = require('../specialistDelegation/CapabilityRegistry');

test('R1-F1 derived children are never root-shaped and the verifier has a distinct, non-routable identity', () => {
  const c = contract(); const kids = derive(build(c), c);
  for (const k of kids) assert.equal(P.isRootShaped(k), false, `${k.executionScope.stepId} must not be root-shaped`);
  const verify = kids.find(k => k.executionScope.stepId === 'verify');
  assert.equal(verify.specialist, P.INTERNAL_VERIFIER_SPECIALIST);
  assert.equal(verify.executionScope.role, P.VERIFIER_SCOPE_ROLE);
  assert.notEqual(verify.specialist, 'max_objective');
  assert.notEqual(verify.executionScope.role, 'root');
  assert.equal(kids.find(k => k.executionScope.stepId === 'observe').executionScope.role, P.STEP_SCOPE_ROLE);
  // The root itself is still root-shaped (mirror is faithful both ways).
  assert.equal(P.isRootShaped(C.rootTaskInput({ tenantId: 't1', objective: { id: 'o1' }, contract: c })), true);
});

test('R1-F1 isRootShaped mirrors the Package A predicate text (migration, ownership, ledger)', () => {
  const root = path.join(__dirname, '..', '..', '..');
  const mig = fs.readFileSync(path.join(root, 'migrations', '2026-11-27-max-p0-005-package-a-contract-roots.sql'), 'utf8');
  assert.match(mig, /mission_id IS NULL/);
  assert.match(mig, /specialist\s*=\s*'max_objective'/);
  assert.match(mig, /execution_scope\s*->>\s*'role'\s*=\s*'root'/);
  const ledger = fs.readFileSync(path.join(root, 'services', 'maxReliability', 'externalActionLedger.js'), 'utf8');
  assert.match(ledger, /specialist === 'max_objective'\s*\|\|\s*owner\.rows\[0\]\.execution_scope\?\.role === 'root'/);
  const own = fs.readFileSync(path.join(root, 'services', 'maxReliability', 'durableExecutionOwnership.js'), 'utf8');
  assert.match(own, /max_objective/); assert.match(own, /'root'/);
  const mk = (specialist, role, mission = null) => ({ missionId: mission, objectiveId: 'o', specialist, executionScope: { role } });
  assert.equal(P.isRootShaped(mk('max_objective', 'x')), true);
  assert.equal(P.isRootShaped(mk('scout', 'root')), true);
  assert.equal(P.isRootShaped(mk('scout', 'step')), false);
  assert.equal(P.isRootShaped(mk('max_objective', 'root', 'm1')), false);
});

test('R1-F1 the internal verifier is not routable and confers no authority', () => {
  const V = P.INTERNAL_VERIFIER_SPECIALIST;
  assert.ok(!createDefaultCapabilityRegistry().list().some(e => e.specialist === V), 'not in capability registry');
  assert.ok(!C.APPROVED_SPECIALISTS.includes(V));
  refused('objective_contract_specialist_unapproved', () => { throw (() => { try { contract({ allowedSpecialists: [V] }); } catch (e) { const x = new P.ObjectivePlanError(e.code, e.message); return x; } })(); }) ;
  const c = contract(); const v = build(c).steps.find(s => s.stepId === 'verify');
  assert.equal(v.provider, null); assert.equal(v.authority, 'observe');
  assert.equal(v.actionClass == null, true);
  // A plan can never carry a synthetic verification result.
  for (const f of ['verified', 'result', 'outcome', 'evidence']) {
    refused('objective_plan_unknown_field', () => validate(mutate(build(c), (p, s) => { s('verify')[f] = true; }), c));
  }
});

test('R1-F5 a specialist step cannot become the verifier or cover predicates', () => {
  const c = contract(); const plan = build(c);
  refused('objective_plan_verification_authority', () => validate(mutate(plan, (p, s) => { s('recommend').coversPredicates = ['lead_list_ready', 'evidence_verified']; }), c));
  refused('objective_plan_verifier_invalid', () => validate(mutate(plan, (p) => { p.completion.verifierStepId = 'recommend'; }), c));
  refused('objective_plan_verifier_invalid', () => validate(mutate(plan, (p, s) => { s('recommend').coversPredicates = []; p.completion.verifierStepId = 'recommend'; s('verify').coversPredicates = []; }), c));
  // Both at once: specialist verifies everything and is named verifier -> still refused.
  refused('objective_plan_verification_authority', () => validate(mutate(plan, (p, s) => { s('recommend').coversPredicates = ['lead_list_ready', 'evidence_verified']; p.completion.verifierStepId = 'recommend'; }), c));
});

test('R1-F5 adversarial coverage claims: partial, relabelled, unknown and verifier-emptied', () => {
  const c = contract(); const plan = build(c); const all = c.successPredicates;
  refused('objective_plan_verification_authority', () => validate(mutate(plan, (p, s) => { s('observe').coversPredicates = [all[0]]; }), c));
  refused('objective_plan_verification_authority', () => validate(mutate(plan, (p, s) => { s('observe').coversPredicates = all; s('verify').coversPredicates = []; }), c));
  // A specialist step relabelled as a verification step is refused by the capability policy.
  refused('objective_plan_capability_unapproved', () => validate(mutate(plan, (p, s) => { s('recommend').kind = 'verification'; s('recommend').coversPredicates = all; }), c));
  // The verifier may not claim a predicate the contract does not require.
  refused('objective_plan_predicate_unknown', () => validate(mutate(plan, (p, s) => { s('verify').coversPredicates = [...all, 'invented']; }), c));
  // The Package A root specialist is never a valid plan identity for any step.
  for (const id of ['observe', 'recommend', 'verify']) {
    refused('objective_plan_capability_unapproved', () => validate(mutate(plan, (p, s) => { s(id).specialist = 'max_objective'; }), c));
  }
});

test('R1-F6 non-observe steps cannot smuggle input into the reviewed template', () => {
  const c = contract(); const plan = build(c);
  refused('objective_plan_template_mismatch', () => validate(mutate(plan, (p, s) => { s('recommend').input = { evidenceRefs: ['x'], capturedAt: new Date(NOW - 1).toISOString() }; }), c));
});

test('R1-F6 the reviewed template structure is enforced, not just its name', () => {
  const c = contract(); const plan = build(c);
  assert.deepEqual(plan.steps.map(s => [s.stepId, `${s.specialist}:${s.capability}`, s.authority, s.dependsOn]),
    P.SCOUT_TEMPLATE_SHAPE.map(t => [t.stepId, t.policy, t.authority, t.dependsOn]));
  const M = 'objective_plan_template_mismatch';
  // verify-only plan (no observation or recommendation) must not pass as the template
  refused(M, () => validate(mutate(plan, (p) => { p.steps = p.steps.filter(s => s.stepId === 'verify'); p.steps[0].dependsOn = []; }), c));
  refused(M, () => validate(mutate(plan, (p, s) => { p.steps = p.steps.filter(x => x.stepId !== 'recommend'); s('verify').dependsOn = ['observe']; }), c));
  // swapped authorities / capabilities on otherwise valid, reachable steps
  refused(M, () => validate(mutate(plan, (p, s) => { s('observe').authority = 'recommend'; }), c));
  refused(M, () => validate(mutate(plan, (p, s) => { s('recommend').authority = 'observe'; }), c));
  // reachable but unreviewed dependency shapes
  refused(M, () => validate(mutate(plan, (p, s) => { s('verify').dependsOn = ['recommend', 'observe']; }), c));
  // a larger contract retry ceiling does not let the verifier take retries
  const big = contract({ plan: { maxSteps: 5, maxChildren: 5, maxReplans: 2, maxRetries: 9 } });
  refused(M, () => validate(mutate(build(big), (p, s) => { s('verify').retryBudget = 1; }), big));
  // verifier completion binding
  refused('objective_plan_verifier_invalid', () => validate(mutate(plan, (p) => { p.completion.verifierStepId = 'observe'; }), c));
  refused('objective_plan_predicate_uncovered', () => validate(mutate(plan, (p, s) => { s('verify').coversPredicates = ['lead_list_ready']; }), c));
});

test('R1-F6 extra steps cannot masquerade as the template', () => {
  const c = contract(); const plan = build(c);
  // Reachable extra step in the chain (not an orphan) -> template mismatch.
  const chained = mutate(plan, (p, s) => {
    p.steps.push({ ...clone(s('observe')), stepId: 'extra', dependsOn: ['observe'], retryBudget: 0 });
    s('verify').dependsOn = ['recommend', 'extra'];
  });
  refused('objective_plan_template_mismatch', () => validate(chained, c));
  // Unreachable extras are refused as orphans before the template check.
  for (const dep of [['verify'], ['observe']]) {
    refused('objective_plan_orphan_step', () => validate(mutate(plan, (p, s) => { p.steps.push({ ...clone(s('observe')), stepId: 'extra', dependsOn: dep, retryBudget: 0 }); }), c));
  }
});

test('R1-F9 child logical keys cannot collide with roots or each other, even for hostile objective ids', () => {
  const ids = ['o1', 'O', 'O:plan:r1:step', 'a:b', 'root', ':root', 'x:root', 'objective:o1:root', '1:a', '3:abc', 'a:r1:observe', 'a'.repeat(256), 'é:ü', '10:aaaaaaaaaa'];
  const seen = new Map();
  for (const id of ids) {
    const root = C.rootLogicalKey(id);
    assert.ok(!seen.has(root), `root collision ${id}`); seen.set(root, `root:${id}`);
    for (const rev of [1, 2, 10]) for (const sid of ['observe', 'recommend', 'verify', 'root', 'step']) {
      const k = P.stepLogicalKey(id, rev, sid);
      assert.ok(!seen.has(k), `${seen.get(k)} collides with child ${id}/${rev}/${sid}`);
      seen.set(k, `child:${id}/${rev}/${sid}`);
      assert.ok(!k.startsWith('objective:'), 'child namespace is disjoint from the root key format');
    }
  }
  // Review R10: root key of objective 'O:plan:r1:step' vs child of 'O' step 'root'.
  assert.notEqual(C.rootLogicalKey('O:plan:r1:step'), P.stepLogicalKey('O', 1, 'root'));
});

test('R1-F9 stepLogicalKey validates its inputs and derivation works for colon-bearing ids', () => {
  refused('objective_plan_step_id_invalid', () => P.stepLogicalKey('o1', 1, 'Bad:Id'));
  assert.throws(() => P.stepLogicalKey('', 1, 'observe'), P.ObjectivePlanError);
  assert.throws(() => P.stepLogicalKey('o1', 0, 'observe'), P.ObjectivePlanError);
  assert.throws(() => P.stepLogicalKey('o1', 1.5, 'observe'), P.ObjectivePlanError);
  const c = contract(); const plan = build(c, { objectiveId: 'a:b:root' });
  const kids = derive(plan, c, { objectiveId: 'a:b:root' });
  assert.equal(new Set(kids.map(k => k.logicalKey)).size, 3);
  assert.ok(kids.every(k => k.logicalKey !== C.rootLogicalKey('a:b:root')));
});

test('R1-STEPID a malformed step id is refused for the identifier reason, not a dependency error', () => {
  const c = contract(); const plan = build(c);
  for (const bad of ['Observe', 'a:b', 'x y', 'a'.repeat(40), 'observe\n', 'observe ', ' observe', '1observe', '', '_observe', 'ob-serve', 'obsérve', '__proto__', 'observe\u0000', 'a'.repeat(33)]) {
    const renamed = mutate(plan, (p, s) => {
      s('observe').stepId = bad;
      s('recommend').dependsOn = [bad];
    });
    refused('objective_plan_step_id_invalid', () => validate(renamed, c));
  }
  // Boundary: 32 chars is well-formed (identifier-valid); non-strings are never identifiers.
  assert.doesNotThrow(() => P.stepLogicalKey('o', 1, 'a'.repeat(32)));
  for (const bad of ['observe\n', 'a'.repeat(33), 'Observe']) assert.throws(() => P.stepLogicalKey('o', 1, bad), (e) => e.code === 'objective_plan_step_id_invalid', JSON.stringify(bad));
  for (const nonString of [5, null, {}, [], true]) {
    assert.throws(() => validate(mutate(plan, (p, s) => { s('observe').stepId = nonString; }), c), P.ObjectivePlanError);
  }
  assert.throws(() => validate(mutate(plan, (p) => { p.completion.verifierStepId = 'verify\n'; }), c), P.ObjectivePlanError);
  // A well-formed but unreviewed id passes identifier validation and fails the template.
  refused('objective_plan_template_mismatch', () => validate(mutate(plan, (p, s) => { s('observe').stepId = 'obs'; s('recommend').dependsOn = ['obs']; }), c));
});

test('R1 maxChildren is documented as a temporary total-children cap', () => {
  assert.equal(P.planningLimits(contract()).childCeilingSemantics, 'total_materialized_children_v1_temporary');
});

/* ======================= B1-01-R2 (F2, F3, F4, F8, odd retries) ======================= */

// Independent oracle: decimal text via toFixed(6), never the module's arithmetic.
const toMicro = (n) => { const [w, f] = n.toFixed(6).split('.'); return BigInt(w) * 1_000_000n + BigInt(f); };
const fromMicro = (m) => Number(`${m / 1_000_000n}.${(m % 1_000_000n).toString().padStart(6, '0')}`);
const REPRESENTATIVE_CAPS = [0, 1, 2, 10, 100, 3074, 25000, 50000, 100000, 0.5, 0.1, 0.3, 0.7, 0.000001, 0.000002, 0.000003,
  0.333333, 0.999999, 1.000001, 7.000001, 1024.666666, 12345.678901, 99999.999999, 123456789.123456, 999999999.999999, 1e9];

test('R2-F2 the builder allocates exactly floor(cap/3) micro-units per specialist step for every representative cap', () => {
  for (const cap of REPRESENTATIVE_CAPS) {
    const c = contract({ budget: { caps: { usd: cap } } });
    const plan = build(c); // builder self-validates; this is the F2 false-rejection regression (e.g. 3074)
    const m = toMicro(cap);
    const share = m / 3n;
    const byId = Object.fromEntries(plan.steps.map(s => [s.stepId, s]));
    assert.equal(toMicro(byId.observe.budget.usd), share, `cap ${cap}: observe share`);
    assert.equal(toMicro(byId.recommend.budget.usd), share, `cap ${cap}: recommend share`);
    assert.equal(byId.verify.budget.usd, 0);
    assert.ok(share * 2n <= m, `cap ${cap}: aggregate within cap`);
    assert.ok(validate(plan, c), `cap ${cap}: validates`);
  }
});

test('R2-F2 floor-to-ceil and wrong-share allocations are pinned (mutation guards)', () => {
  // cap 3074 has 3074000000 micro; 3074000000 % 3 == 2 so floor != ceil != round.
  const c = contract({ budget: { caps: { usd: 3074 } } });
  const s = build(c).steps.find(x => x.stepId === 'observe');
  assert.equal(s.budget.usd, 1024.666666, 'floor(3074e6/3) micro, not ceil (1024.666667) and not a half');
  assert.notEqual(s.budget.usd, 1024.666667);
  const c2 = contract({ budget: { caps: { usd: 0.000003, calls: 100000 } } });
  const p2 = build(c2).steps.find(x => x.stepId === 'recommend');
  assert.deepEqual(p2.budget, { usd: 0.000001, calls: 33333.333333 });
  // cap 1 -> 333333 micro each (not 333334, not 500000)
  assert.equal(build(contract({ budget: { caps: { usd: 1 } } })).steps[0].budget.usd, 0.333333);
});

test('R2-F2 builder output is already validated (frozen, fingerprinted) and never invalid', () => {
  const c = contract(); const plan = build(c);
  assert.ok(Object.isFrozen(plan) && Object.isFrozen(plan.steps));
  assert.equal(plan.fingerprint, P.planFingerprint(plan));
  assert.deepEqual(validate(plan, c), plan);
});

test('R2-F2 one-micro-unit boundary: aggregate == cap passes, +1 micro fails, for every representative cap', () => {
  for (const cap of REPRESENTATIVE_CAPS.filter(x => x > 0)) {
    const c = contract({ budget: { caps: { usd: cap } } });
    const plan = build(c); const m = toMicro(cap);
    const split = (a, b) => mutate(plan, (p, s) => { s('observe').budget.usd = fromMicro(a); s('recommend').budget.usd = fromMicro(b); });
    const half = m / 2n;
    assert.ok(validate(split(half, m - half), c), `cap ${cap}: exactly at cap`);
    refused('objective_plan_budget_exceeded', () => validate(split(half, m - half + 1n), c));       // +1 micro
    refused('objective_plan_budget_exceeded', () => validate(split(half + 1n, m - half + 1n), c));  // +2 micro (reviewer's two-micro overrun)
    refused('objective_plan_budget_exceeded', () => validate(mutate(plan, (p, s) => { s('verify').budget.usd = 0.000001; s('observe').budget.usd = fromMicro(m); }), c));
  }
});

test('R2-F2 floating-point sums that are exact in decimal are accepted (no false rejection)', () => {
  const c = contract({ budget: { caps: { usd: 0.3 } } });
  const plan = build(c);
  assert.equal(0.1 + 0.2 === 0.3, false, 'premise: float addition is inexact');
  assert.ok(validate(mutate(plan, (p, s) => { s('observe').budget.usd = 0.1; s('recommend').budget.usd = 0.2; }), c));
  refused('objective_plan_budget_exceeded', () => validate(mutate(plan, (p, s) => { s('observe').budget.usd = 0.1; s('recommend').budget.usd = 0.200001; }), c));
});

test('R2-F8 excess precision and near-multiples are refused, never rounded (precision bypass)', () => {
  const c = contract({ budget: { caps: { usd: 100000 } } }); const plan = build(c);
  for (const bad of [1e-7, 4e-7, 4.9999999e-7, 0.1 + 0.2, 0.5000004, 100000.00000000001, 50000.0000001, 0.0000005, 1 / 3, 2 / 3 * 1000]) {
    refused('objective_plan_budget_unrepresentable', () => validate(mutate(plan, (p, s) => { s('observe').budget.usd = bad; }), c));
  }
  // The reviewer's near-multiple bypass: two steps each a hair over half the cap in float-noise.
  refused('objective_plan_budget_unrepresentable', () => validate(mutate(plan, (p, s) => { s('observe').budget.usd = 50000.00000000001; s('recommend').budget.usd = 50000; }), c));
});

test('R2-F8 unsupported magnitudes and non-finite values are refused for steps and for contract caps', () => {
  const c = contract({ budget: { caps: { usd: 1e9 } } }); const plan = build(c);
  for (const bad of [1e9 + 1, 1e10, 1e21, 1e300, Number.MAX_SAFE_INTEGER, Number.MAX_VALUE, Infinity, -Infinity, NaN, -1, -1e-6, '1', null, true, [], {}]) {
    assert.throws(() => validate(mutate(plan, (p, s) => { s('observe').budget.usd = bad; }), c), (e) => e instanceof P.ObjectivePlanError, String(JSON.stringify(bad)));
  }
  { const raw = { ...plan, steps: plan.steps.map(x => ({ ...x, budget: { ...x.budget } })) }; delete raw.fingerprint; raw.steps[0].budget.usd = 10n; assert.throws(() => validate(raw, c), P.ObjectivePlanError); }
  refused('objective_plan_budget_unrepresentable', () => validate(mutate(plan, (p, s) => { s('observe').budget.usd = 1e9 + 1; }), c));
  // Package A still admits these caps; Package B refuses to plan under them.
  for (const cap of [1e9 + 1, 1e12, 0.1234567, 1e-9, 1e21]) {
    const big = contract({ budget: { caps: { usd: cap } } });
    refused('objective_plan_budget_unrepresentable', () => build(big));
  }
  assert.ok(build(contract({ budget: { caps: { usd: 1e9 } } })));
  assert.ok(build(contract({ budget: { caps: { usd: 999999999.999999 } } })));
  assert.ok(build(contract({ budget: { caps: { usd: 0.000001 } } })));
});

test('R2-F8 aggregate enforcement holds at maximum magnitude (no unsafe-integer wrap)', () => {
  const c = contract({ budget: { caps: { usd: 1e9, calls: 999999999.999999 } } }); const plan = build(c);
  const maxed = mutate(plan, (p, s) => { s('observe').budget.usd = 1e9; s('recommend').budget.usd = 0.000001; });
  refused('objective_plan_budget_exceeded', () => validate(maxed, c));
  refused('objective_plan_budget_exceeded', () => validate(mutate(plan, (p, s) => { s('observe').budget.calls = 999999999.999999; s('recommend').budget.calls = 999999999.999999; }), c));
  assert.ok(validate(mutate(plan, (p, s) => { s('observe').budget.usd = 1e9; s('recommend').budget.usd = 0; }), c));
});

test('R2-odd-retries odd maxRetries splits to floor(n/2) per specialist step and never exceeds the contract', () => {
  for (const n of [0, 1, 2, 3, 5, 7, 19, 20]) {
    const c = contract({ plan: { maxSteps: 5, maxChildren: 5, maxReplans: 0, maxRetries: n } });
    const plan = build(c);
    const r = Object.fromEntries(plan.steps.map(s => [s.stepId, s.retryBudget]));
    assert.deepEqual(r, { observe: Math.floor(n / 2), recommend: Math.floor(n / 2), verify: 0 }, `maxRetries ${n}`);
    assert.ok(r.observe + r.recommend <= n);
    if (n > 0) refused('objective_plan_retry_exceeded', () => validate(mutate(plan, (p, s) => { s('observe').retryBudget = Math.ceil(n / 2); s('recommend').retryBudget = Math.ceil(n / 2) + (n % 2 ? 0 : 1); }), c));
  }
});

/* ---- F3: strict timestamps -------------------------------------------------- */

const BAD_NOW = [null, undefined, '', ' ', true, false, [], {}, NaN, Infinity, -Infinity, '5', '1700000000000', '2030-01-01T00:00:00.000Z', 10n, new Date(NaN), () => 1, Symbol.iterator];
const BAD_TS = [null, undefined, '', ' ', true, false, 0, 1e12, [], {}, NaN, Infinity, -Infinity, '2030-01-01', '2030-01-01T00:00:00Z',
  '2030-01-01T00:00:00.000+00:00', ' 2030-01-01T00:00:00.000Z', '2030-01-01T00:00:00.000Z ', '2030-13-01T00:00:00.000Z', '2030-02-30T00:00:00.000Z', 'tomorrow', '+275760-09-13T00:00:00.001Z'];

test('R2-F3 `now` is never coerced: every malformed clock is refused by every admission entry point', () => {
  const c = contract(); const plan = build(c);
  for (const bad of BAD_NOW) {
    const label = typeof bad === 'bigint' ? 'bigint' : (typeof bad === 'symbol' || typeof bad === 'function' ? typeof bad : String(JSON.stringify(bad)));
    refused('objective_plan_now_invalid', () => P.validateObjectivePlan(plan, c, { ...BIND, now: bad })); // label: label
    refused('objective_plan_now_invalid', () => P.buildScoutPlan({ tenantId: 't1', objectiveId: 'o1', contract: c, now: bad }));
    refused('objective_plan_now_invalid', () => derive(plan, c, { now: bad }));
    assert.throws(() => P.evidenceFresh(new Date(NOW - 1).toISOString(), bad, 60_000), (e) => e.code === 'objective_plan_now_invalid', label);
  }
  assert.ok(P.validateObjectivePlan(plan, c, { ...BIND, now: new Date(NOW) }), 'a valid Date is accepted');
  assert.ok(P.validateObjectivePlan(plan, c, { ...BIND, now: NOW }), 'a finite number is accepted');
});

test('R2-F3 malformed `now` can neither admit an expired plan nor make stale evidence fresh', () => {
  const c = contract(); const plan = build(c);
  const expired = new Date(c.deadlineAt).getTime() + 1;
  refused('objective_plan_deadline_exceeded', () => P.validateObjectivePlan(plan, c, { ...BIND, now: expired }));
  for (const bad of [null, '', false, [], 0 === 1 ? 0 : '0']) refused('objective_plan_now_invalid', () => P.validateObjectivePlan(plan, c, { ...BIND, now: bad }));
  // Previously Number(null) === 0 let a clock of "0" pass the deadline test and make any capture look fresh.
  for (const bad of [null, '', false, []]) assert.throws(() => P.evidenceFresh(new Date(NOW).toISOString(), bad, 0), P.ObjectivePlanError);
});

test('R2-F3 malformed timestamps in context, step deadlines and step input are refused (no coercion)', () => {
  const c = contract(); const plan = build(c);
  for (const bad of BAD_TS) {
    assert.throws(() => validate(mutate(plan, (p, s) => { s('observe').deadlineAt = bad; }), c), P.ObjectivePlanError, `deadline ${String(typeof bad === 'object' ? JSON.stringify(bad) : bad)}`);
    assert.throws(() => validate(mutate(plan, (p, s) => { s('observe').input.capturedAt = bad; }), c), P.ObjectivePlanError, `capturedAt ${String(typeof bad === 'object' ? JSON.stringify(bad) : bad)}`);
    assert.throws(() => build(c, { context: { evidenceRefs: ['r'], capturedAt: bad } }), P.ObjectivePlanError, `context ${String(typeof bad === 'object' ? JSON.stringify(bad) : bad)}`);
    assert.throws(() => P.evidenceFresh(bad, NOW, 60_000), P.ObjectivePlanError);
    assert.throws(() => P.reconstructObjectivePlan(mutate(plan, (p, s) => { s('observe').deadlineAt = bad; }), c, { tenantId: 't1', objectiveId: 'o1' }), P.ObjectivePlanError);
  }
});

test('R2-F3 zero-freshness semantics are preserved under strict parsing', () => {
  const z = contract({ evidenceFreshnessMs: 0 });
  assert.ok(build(z, { context: { evidenceRefs: ['r'], capturedAt: new Date(NOW).toISOString() } }));
  refused('objective_plan_context_stale', () => build(z, { context: { evidenceRefs: ['r'], capturedAt: new Date(NOW - 1).toISOString() } }));
  refused('objective_plan_context_stale', () => build(z, { context: { evidenceRefs: ['r'], capturedAt: new Date(NOW + 1).toISOString() } }));
  assert.equal(P.evidenceFresh(new Date(NOW).toISOString(), new Date(NOW), 0), true);
  assert.equal(P.evidenceFresh(new Date(NOW - 1).toISOString(), NOW, 0), false);
});

/* ---- F4: explicit bindings; admission vs reconstruction ---------------------- */

test('R2-F4 derivation requires every binding explicitly; missing bindings are refused', () => {
  const c = contract(); const plan = build(c);
  const full = { plan, contract: c, tenantId: 't1', objectiveId: 'o1', rootTaskId: 'root-1', now: NOW };
  for (const [fn, name] of [[P.deriveChildTaskInputs, 'admission'], [P.reconstructChildTaskInputs, 'reconstruction']]) {
    for (const key of ['plan', 'contract', 'tenantId', 'objectiveId', 'rootTaskId']) {
      for (const bad of [undefined, null, '', ' ', true, {}, []]) {
        const args = { ...full, [key]: bad }; if (name === 'reconstruction') delete args.now;
        assert.throws(() => fn(args), (e) => (e instanceof P.ObjectivePlanError && /^objective_plan_/.test(e.code)) || (key === 'contract' && e instanceof C.ObjectiveContractError), `${name} ${key}=${JSON.stringify(bad)}`);
      }
      const missing = { ...full }; delete missing[key]; if (name === 'reconstruction') delete missing.now;
      refused('objective_plan_binding_required', () => fn(missing));
    }
  }
  assert.throws(() => P.deriveChildTaskInputs(), P.ObjectivePlanError);
  assert.throws(() => P.reconstructChildTaskInputs(), P.ObjectivePlanError);
  assert.throws(() => P.reconstructObjectivePlan(plan, c), P.ObjectivePlanError);
  assert.throws(() => P.reconstructObjectivePlan(plan, c, { tenantId: 't1' }), P.ObjectivePlanError);
  assert.throws(() => P.reconstructObjectivePlan(plan, c, { objectiveId: 'o1' }), P.ObjectivePlanError);
});

test('R2-F4 conflicting bindings are refused with specific codes in both modes', () => {
  const c = contract(); const plan = build(c);
  for (const fn of [derive, reconstruct]) {
    refused('objective_plan_tenant_mismatch', () => fn(plan, c, { tenantId: 't2' }));
    refused('objective_plan_objective_mismatch', () => fn(plan, c, { objectiveId: 'o2' }));
    refused('objective_plan_contract_mismatch', () => fn(plan, contract({ escalationPolicy: 'other' })));
    refused('objective_plan_template_unapproved', () => fn({ ...plan, template: 'x' }, c));
  }
});

test('R2-F4 there is no replay bypass: the option is removed and unknown options are refused', () => {
  const c = contract(); const plan = build(c);
  const expired = new Date(c.deadlineAt).getTime() + 1;
  for (const opt of [{ replay: true }, { replay: false }, { admission: false }, { trusted: true }, { allowExpired: true }, { persisted: true }]) {
    refused('objective_plan_option_unknown', () => P.validateObjectivePlan(plan, c, { ...BIND, now: NOW, ...opt }));
    refused('objective_plan_option_unknown', () => P.reconstructObjectivePlan(plan, c, { tenantId: 't1', objectiveId: 'o1', ...opt }));
    refused('objective_plan_option_unknown', () => derive(plan, c, opt));
    refused('objective_plan_option_unknown', () => reconstruct(plan, c, opt));
  }
  // A caller-supplied boolean cannot relax admission: an expired plan stays refused whatever is passed.
  refused('objective_plan_option_unknown', () => P.validateObjectivePlan(plan, c, { ...BIND, now: expired, replay: true }));
  refused('objective_plan_deadline_exceeded', () => P.validateObjectivePlan(plan, c, { ...BIND, now: expired }));
  refused('objective_plan_deadline_exceeded', () => derive(plan, c, { now: expired }));
  // reconstruction takes no clock at all
  refused('objective_plan_option_unknown', () => P.reconstructObjectivePlan(plan, c, { tenantId: 't1', objectiveId: 'o1', now: NOW }));
  refused('objective_plan_option_unknown', () => reconstruct(plan, c, { now: NOW }));
  assert.equal(Object.keys(P).some(k => /replay/i.test(k)), false);
});

test('R2-F4 admission and reconstruction are separate: reconstruction skips only the clock, never the structure', () => {
  const c = contract(); const plan = build(c);
  const expired = new Date(c.deadlineAt).getTime() + 1;
  refused('objective_plan_deadline_exceeded', () => derive(plan, c, { now: expired }));
  refused('objective_plan_context_stale', () => derive(plan, c, { now: NOW + 120_000 }));
  assert.deepEqual(reconstruct(plan, c), derive(plan, c), 'same plan, same children');
  assert.equal(P.reconstructObjectivePlan(plan, c, { tenantId: 't1', objectiveId: 'o1' }).fingerprint, plan.fingerprint);
  // Structure is still enforced during reconstruction.
  refused('objective_plan_budget_exceeded', () => reconstruct(mutate(plan, (p, s) => { s('observe').budget.usd = 5; }), c));
  refused('objective_plan_template_mismatch', () => reconstruct(mutate(plan, (p, s) => { s('observe').authority = 'recommend'; }), c));
  refused('objective_plan_fingerprint_mismatch', () => reconstruct(mutate(plan, (p, s) => { s('observe').retryBudget = 0; }, { keepFingerprint: true }), c));
  refused('objective_plan_budget_unrepresentable', () => reconstruct(mutate(plan, (p, s) => { s('observe').budget.usd = 1e-7; }), c));
  // Reconstruction output claims no persisted acceptance.
  assert.equal(Object.keys(reconstruct(plan, c)[0]).some(k => /persisted|replay|trusted/i.test(k)), false);
  assert.equal(JSON.stringify(reconstruct(plan, c)).match(/persisted|replay|trusted/i), null);
});

test('R2-F4 admission and reconstruction require a contract object (no silent unbound validation)', () => {
  const plan = build();
  for (const bad of [undefined, null, '', 'x', 0, true, []]) {
    refused('objective_plan_binding_required', () => P.validateObjectivePlan(plan, bad, { ...BIND, now: NOW }));
    refused('objective_plan_binding_required', () => P.reconstructObjectivePlan(plan, bad, { tenantId: 't1', objectiveId: 'o1' }));
  }
});

/* ---- B1-02 follow-up: planningBudget counter snapshot (accessor regression) ---- */

test('B1-02 planningBudget reads each counter exactly once: a validated value is the used value', () => {
  const c = contract(); // ceiling 3
  const reads = { attempts: 0, refusals: 0 };
  const flaky = (key, first, later) => ({ get [key]() { return reads[key]++ === 0 ? first : later; } });
  // refusals: 0 on the first read, NaN afterwards. Before the snapshot fix `NaN >= ceiling` was false -> allowed.
  const counters = Object.defineProperties({ attempts: 0 }, Object.getOwnPropertyDescriptors(flaky('refusals', 0, NaN)));
  assert.deepEqual(P.planningBudget(c, counters).allowed, true);
  assert.equal(reads.refusals, 1, 'refusals read exactly once');
  // The reverse order: the first (validated) read is exhausting; a later benign value must not undo the refusal.
  reads.refusals = 0;
  const exhausting = Object.defineProperties({ attempts: 0 }, Object.getOwnPropertyDescriptors(flaky('refusals', 3, 0)));
  assert.equal(P.planningBudget(c, exhausting).reason, 'refusal_limit_reached');
  assert.equal(reads.refusals, 1);
  // attempts accessor: the validated first value (1) decides, never a later 0.
  reads.attempts = 0;
  const consumed = Object.defineProperties({ refusals: 0 }, Object.getOwnPropertyDescriptors(flaky('attempts', 1, 0)));
  assert.equal(P.planningBudget(c, consumed).reason, 'initial_attempt_consumed');
  assert.equal(reads.attempts, 1);
  // An accessor whose FIRST value is invalid is refused outright (no second chance).
  reads.refusals = 0;
  const invalidFirst = Object.defineProperties({ attempts: 0 }, Object.getOwnPropertyDescriptors(flaky('refusals', NaN, 0)));
  refused('objective_plan_counter_invalid', () => P.planningBudget(c, invalidFirst));
  assert.equal(reads.refusals, 1);
});
