'use strict';

/**
 * MAX-P0-005 PR-B1-R1 -- trusted composition boundary regressions (D1, D4, D5, D6).
 *
 * Each test reproduces a reviewer finding against the PR-B1 candidate b262c1c6 (where it FAILS) and pins the
 * corrected boundary. Fingerprints are unkeyed digests: every forgery below recomputes a VALID fingerprint,
 * which is exactly what the starting candidate accepted.
 */

const test = require('node:test');
const assert = require('node:assert/strict');

const C = require('../objectiveOrchestration/ObjectiveContract');
const P = require('../objectiveOrchestration/ObjectivePlan');
const S = require('../objectiveOrchestration/SpecialistSelection');
const A = require('../objectiveOrchestration/ObjectiveContextAssembler');

const HOUR = 3600 * 1000;
const NOW = Date.now();
const iso = (ms) => new Date(ms).toISOString();
const clone = (v) => JSON.parse(JSON.stringify(v));
const reFingerprint = (rec) => { const { fingerprint: _d, ...body } = clone(rec); return { ...body, fingerprint: C.fingerprint(body) }; };

function contractInput(over = {}) {
  return {
    successPredicates: ['lead_list_ready', 'evidence_verified'],
    allowedSpecialists: ['scout'], allowedProviders: ['deterministic_fixture'],
    evidenceFreshnessMs: 60_000, deadlineAt: iso(NOW + HOUR),
    plan: { maxSteps: 5, maxChildren: 5, maxReplans: 2, maxRetries: 4 },
    budget: { caps: { usd: 1, calls: 10 } }, wakeConditions: ['objective_accepted'],
    verification: { initialPollMs: 5000, maxPollMs: 60_000, maxAttempts: 3, backoffMultiplier: 2, deadlineAt: iso(NOW + HOUR / 2) },
    escalationPolicy: 'operator', ...over,
  };
}
const contract = (over) => C.validateObjectiveContract(contractInput(over));
const throwsCode = (code, fn) => assert.throws(fn, (e) => { assert.equal(e.code, code, `${e.code}: ${e.message}`); return true; });
const ctx = () => ({ geography: ['Manchester NH', 'Nashua NH'], segments: ['law_firm', 'accounting'] });

/* ------------------------------------------------------------------ D1 */

const SEL_BASE = (over = {}) => ({ tenantId: 't1', objectiveId: 'o1', contract: contract(), capability: 'acquisition_intelligence', authority: 'observe', ...over });
const SEL_OPT = (over = {}) => ({ tenantId: 't1', objectiveId: 'o1', contract: contract(), tenantPolicy: null, ...over });

test('R1-D1-GENUINE a genuine selected result verifies, and refused results re-derive too', () => {
  const r = S.selectSpecialist(SEL_BASE());
  assert.equal(r.decision, 'selected');
  assert.equal(S.assertSelectionBinding(r, SEL_OPT()), r);
  const refused = S.selectSpecialist(SEL_BASE({ authority: 'execute' }));
  assert.equal(refused.decision, 'refused');
  assert.equal(S.assertSelectionBinding(refused, SEL_OPT()), refused);
});

test('R1-D1-P1 a refused result rewritten as "selected" with a recomputed fingerprint is rejected', () => {
  const refused = S.selectSpecialist(SEL_BASE({ authority: 'execute' }));
  const forged = clone(refused);
  forged.decision = 'selected'; forged.reason = null; forged.reasons = []; forged.recommendation = null;
  forged.selection = { specialist: 'scout', capability: 'acquisition_intelligence', authority: 'execute', provider: 'deterministic_fixture', providerClass: 'fixture', kind: 'specialist', adapter: null };
  throwsCode('specialist_selection_result_forged', () => S.assertSelectionBinding(reFingerprint(forged), SEL_OPT()));
});

test('R1-D1-P2 a selected result for an ineligible specialist or fabricated provider is rejected despite a valid fingerprint', () => {
  const ok = S.selectSpecialist(SEL_BASE());
  for (const edit of [
    (f) => { f.selection.specialist = 'paige'; f.requested.specialist = 'paige'; },
    (f) => { f.selection.provider = 'openai'; },
    (f) => { f.selection.authority = 'execute'; f.requested.authority = 'execute'; },
    (f) => { f.explanation.candidates = []; },
    (f) => { f.requested.actionClasses = ['send_email']; },
  ]) {
    const f = clone(ok); edit(f);
    throwsCode('specialist_selection_result_forged', () => S.assertSelectionBinding(reFingerprint(f), SEL_OPT()));
  }
});

test('R1-D1-TENANT-POLICY the consumer, not the result, is the authority on tenant policy', () => {
  const r = S.selectSpecialist(SEL_BASE());
  throwsCode('specialist_selection_tenant_policy_required', () => S.assertSelectionBinding(r, { tenantId: 't1', objectiveId: 'o1', contract: contract() }));
  throwsCode('specialist_selection_tenant_policy_mismatch', () => S.assertSelectionBinding(r, SEL_OPT({ tenantPolicy: { blockedSpecialists: ['scout'] } })));
  const blocked = S.selectSpecialist(SEL_BASE({ tenantPolicy: { blockedSpecialists: ['scout'] } }));
  assert.equal(blocked.decision, 'refused');
  // a result forged to select despite the tenant block is rejected
  const f = clone(S.selectSpecialist(SEL_BASE())); f.requested.tenantPolicy = { blockedSpecialists: ['scout'], blockedCapabilities: [], allowedSpecialists: null, allowedCapabilities: null };
  throwsCode('specialist_selection_result_forged', () => S.assertSelectionBinding(reFingerprint(f), SEL_OPT({ tenantPolicy: { blockedSpecialists: ['scout'] } })));
  assert.equal(S.assertSelectionBinding(S.selectSpecialist(SEL_BASE({ tenantPolicy: { blockedSpecialists: ['paige'] } })), SEL_OPT({ tenantPolicy: { blockedSpecialists: ['paige'] } })).decision, 'selected');
});

test('R1-D1-EXPORT no exported helper mints a selected record from caller-supplied candidates', () => {
  assert.equal(S.decideAmongEligible, undefined);
  const exported = Object.keys(S).filter(k => typeof S[k] === 'function');
  for (const k of exported) assert.doesNotMatch(k, /^decide|^build$|^mint/i, k);
});

/* ------------------------------------------------------------------ D4 */

const BIND = { tenantId: 'tA', objectiveId: 'o1', rootTaskId: 'r1' };
const evItem = (ref, ageMs, tenantId = 'tA') => ({ ref, kind: 'observed', source: 'scout_runs.run_1', observedAt: iso(NOW - ageMs), retrievedAt: iso(NOW), tenantId });
function readersFor(c, { evidence = [evItem('ev-a1', 1000)], context = ctx() } = {}) {
  return {
    root: async (b) => ({ tenantId: b.tenantId, objectiveId: b.objectiveId, rootTaskId: b.rootTaskId, role: 'root', contract: c, retrievedAt: iso(NOW) }),
    objective: async (b) => ({ id: b.objectiveId, tenantId: b.tenantId, status: 'active', updatedAt: iso(NOW - 5000), retrievedAt: iso(NOW), text: 'find law firms', context }),
    evidence: async () => ({ status: 'ok', items: evidence, contradictions: [], unknowns: [] }),
    evidenceByRef: async () => null,
  };
}
const STEP = { stepId: 'observe', capabilityNeed: 'acquisition_intelligence', evidenceNeeds: { domains: ['scout_execution'], minItems: 1 } };
const assemble = (c, opts) => A.assembleObjectiveContext({ ...BIND, now: NOW, steps: [STEP] }, readersFor(c, opts));
const EXP = (over = {}) => ({ ...BIND, contract: contract(), ...over });

test('R1-D4-GENUINE a genuine result verifies under its exact binding', async () => {
  const r = await assemble(contract());
  assert.equal(r.status, 'sufficient');
  assert.equal(A.assertAdmissible(r, EXP()), r);
  assert.deepEqual(A.stepPlanContext(r, 'observe', EXP()).evidenceRefs, ['ev-a1']);
});

test('R1-D4-BINDING the consumer must state tenant, objective, root and contract; omission fails closed', async () => {
  const r = await assemble(contract());
  throwsCode('context_binding_required', () => A.assertAdmissible(r));
  throwsCode('context_binding_required', () => A.stepPlanContext(r, 'observe'));
  for (const k of ['tenantId', 'objectiveId', 'rootTaskId', 'contract']) { const e = EXP(); delete e[k]; throwsCode('context_binding_required', () => A.assertAdmissible(r, e)); }
});

test('R1-D4-P3 cross-tenant, cross-objective, cross-root and cross-contract snapshots are rejected', async () => {
  const r = await assemble(contract());
  throwsCode('context_tenant_mismatch', () => A.assertAdmissible(r, EXP({ tenantId: 'tB' })));
  throwsCode('context_objective_mismatch', () => A.assertAdmissible(r, EXP({ objectiveId: 'o2' })));
  throwsCode('context_root_mismatch', () => A.assertAdmissible(r, EXP({ rootTaskId: 'r2' })));
  throwsCode('context_contract_mismatch', () => A.assertAdmissible(r, EXP({ contract: contract({ evidenceFreshnessMs: 30_000 }) })));
  throwsCode('context_tenant_mismatch', () => A.stepPlanContext(r, 'observe', EXP({ tenantId: 'tB' })));
  throwsCode('context_root_mismatch', () => A.stepPlanContext(r, 'observe', EXP({ rootTaskId: 'r2' })));
});

function forgeSnapshot(r, edit) {
  const f = clone(r); edit(f);
  const { fingerprint: _d, ...body } = f.snapshot; f.snapshot = { ...body, fingerprint: C.fingerprint(body) };
  return f;
}

test('R1-D4-P4 a forged "sufficient" verdict with a recomputed fingerprint cannot establish admission', async () => {
  const insufficient = await assemble(contract(), { evidence: [] });
  assert.equal(insufficient.status, 'insufficient');
  // flag-only forgery
  const flags = clone(insufficient); flags.status = 'sufficient'; flags.admissible = true;
  throwsCode('context_verdict_mismatch', () => A.assertAdmissible(flags, EXP()));
  // snapshot-level forgery with a valid recomputed fingerprint
  const full = forgeSnapshot(insufficient, (f) => { f.status = 'sufficient'; f.admissible = true; f.snapshot.steps.forEach(s => { s.sufficient = true; s.reasons = []; s.evidenceRefs = ['ev-fabricated']; }); });
  throwsCode('context_verdict_mismatch', () => A.assertAdmissible(full, EXP()));
  throwsCode('context_verdict_mismatch', () => A.stepPlanContext(full, 'observe', EXP()));
  // fresh claim on a stale source
  const stale = await assemble(contract(), { evidence: [evItem('ev-old', 10 * HOUR)] });
  const lie = forgeSnapshot(stale, (f) => { f.status = 'sufficient'; f.admissible = true; f.snapshot.sources.forEach(s => { if (s.ref === 'ev-old') s.fresh = true; }); f.snapshot.steps.forEach(s => { s.sufficient = true; s.reasons = []; s.evidenceRefs = ['ev-old']; }); });
  assert.equal(stale.status, 'insufficient');
  assert.equal(A.assertAdmissible(lie, EXP()).status, 'sufficient', 'a snapshot that is internally consistent is accepted: provenance is PR-B2, not this module');
});

test('R1-D4-INTEGRITY an altered snapshot or an unstructured result is rejected', async () => {
  const r = await assemble(contract());
  const altered = clone(r); altered.snapshot.assembledAt = iso(NOW + 1);
  throwsCode('context_integrity_mismatch', () => A.assertAdmissible(altered, EXP()));
  for (const bad of [null, {}, { snapshot: null }, { status: 'sufficient', admissible: true, snapshot: { schemaVersion: 'x' } }]) throwsCode('context_result_invalid', () => A.assertAdmissible(bad, EXP()));
  const noSteps = forgeSnapshot(r, (f) => { delete f.snapshot.steps; });
  throwsCode('context_result_invalid', () => A.assertAdmissible(noSteps, EXP()));
});

test('R1-D4-FOREIGN a snapshot forged for another tenant with a valid fingerprint cannot be consumed as this tenant\'s', async () => {
  const r = await assemble(contract());
  const foreign = forgeSnapshot(r, (f) => { f.snapshot.binding.tenantId = 'tB'; });
  throwsCode('context_tenant_mismatch', () => A.assertAdmissible(foreign, EXP()));
  assert.equal(A.assertAdmissible(foreign, EXP({ tenantId: 'tB' })).status, 'sufficient', 'binding is checked against the consumer expectation, not trusted from the snapshot');
});

/* ------------------------------------------------------------------ D5 */

const planFor = (c = contract(), over = {}) => P.buildScoutPlan({ tenantId: 't1', objectiveId: 'o1', contract: c, context: {}, now: NOW, ...over });

test('R1-D5-F4 (original) and D5: omitted tenant/objective binding fails closed at admission validation', () => {
  const c = contract(); const plan = planFor(c);
  throwsCode('objective_plan_binding_required', () => P.validateObjectivePlan(plan, c, { now: NOW }));
  throwsCode('objective_plan_binding_required', () => P.validateObjectivePlan(plan, c, { now: NOW, tenantId: 't1' }));
  throwsCode('objective_plan_binding_required', () => P.validateObjectivePlan(plan, c, { now: NOW, objectiveId: 'o1' }));
  assert.ok(P.validateObjectivePlan(plan, c, { now: NOW, tenantId: 't1', objectiveId: 'o1' }));
});

test('R1-D5-TENANT-SWAP a plan for another tenant or objective cannot be admitted by omitting the binding or by a different one', () => {
  const c = contract(); const other = planFor(c, { tenantId: 't2' });
  throwsCode('objective_plan_binding_required', () => P.validateObjectivePlan(other, c, { now: NOW }));
  throwsCode('objective_plan_tenant_mismatch', () => P.validateObjectivePlan(other, c, { now: NOW, tenantId: 't1', objectiveId: 'o1' }));
  throwsCode('objective_plan_objective_mismatch', () => P.validateObjectivePlan(planFor(c, { objectiveId: 'o2' }), c, { now: NOW, tenantId: 't1', objectiveId: 'o1' }));
});

test('R1-D5-CHILDREN child derivation requires every binding and rejects a swapped plan', () => {
  const c = contract(); const plan = planFor(c);
  const base = { plan, contract: c, tenantId: 't1', objectiveId: 'o1', rootTaskId: 'root-1', now: NOW };
  assert.ok(P.deriveChildTaskInputs(base));
  for (const k of ['tenantId', 'objectiveId', 'rootTaskId']) { const a = { ...base }; delete a[k]; throwsCode('objective_plan_binding_required', () => P.deriveChildTaskInputs(a)); }
});

test('R1-D5-RECONSTRUCT the accepted reconstruction API is preserved but cannot skip a binding', () => {
  const c = contract(); const plan = planFor(c);
  assert.ok(P.reconstructObjectivePlan(plan, c, { tenantId: 't1', objectiveId: 'o1' }));
  throwsCode('objective_plan_binding_required', () => P.reconstructObjectivePlan(plan, c, {}));
  throwsCode('objective_plan_binding_required', () => P.reconstructObjectivePlan(plan, c, { tenantId: 't1' }));
  throwsCode('objective_plan_tenant_mismatch', () => P.reconstructObjectivePlan(plan, c, { tenantId: 't2', objectiveId: 'o1' }));
  assert.ok(P.reconstructChildTaskInputs({ plan, contract: c, tenantId: 't1', objectiveId: 'o1', rootTaskId: 'root-1' }));
});

/* ------------------------------------------------------------------ D6 */

test('R1-D6-P19 reconstructed plans and children are distinguishable from admission-validated ones', () => {
  const c = contract(); const plan = planFor(c);
  const admitted = P.validateObjectivePlan(plan, c, { now: NOW, tenantId: 't1', objectiveId: 'o1' });
  const rebuilt = P.reconstructObjectivePlan(plan, c, { tenantId: 't1', objectiveId: 'o1' });
  assert.equal(P.planProvenance(admitted), 'admission_validated');
  assert.equal(P.planProvenance(rebuilt), 'reconstructed');
  assert.equal(P.assertAdmissionValidated(admitted), admitted);
  throwsCode('objective_plan_not_admission_validated', () => P.assertAdmissionValidated(rebuilt));
  const args = { plan, contract: c, tenantId: 't1', objectiveId: 'o1', rootTaskId: 'root-1' };
  const kids = P.deriveChildTaskInputs({ ...args, now: NOW });
  const kidsRebuilt = P.reconstructChildTaskInputs(args);
  assert.equal(P.planProvenance(kids), 'admission_validated');
  assert.equal(P.planProvenance(kidsRebuilt), 'reconstructed');
  throwsCode('objective_plan_not_admission_validated', () => P.assertAdmissionValidated(kidsRebuilt));
});

test('R1-D6-UNMARKED copies, literals and forgeries never carry admission provenance', () => {
  const c = contract(); const plan = planFor(c);
  const admitted = P.validateObjectivePlan(plan, c, { now: NOW, tenantId: 't1', objectiveId: 'o1' });
  for (const x of [clone(admitted), { ...admitted }, { ...admitted, provenance: 'admission_validated' }, null, undefined, 'admission_validated', {}]) {
    throwsCode('objective_plan_not_admission_validated', () => P.assertAdmissionValidated(x));
  }
  assert.equal(P.planProvenance({}), null);
});

test('R1-D6-REPRESENTATION marking changes no persisted representation: plan and children are byte-identical either way', () => {
  const c = contract(); const plan = planFor(c);
  const admitted = P.validateObjectivePlan(plan, c, { now: NOW, tenantId: 't1', objectiveId: 'o1' });
  const rebuilt = P.reconstructObjectivePlan(plan, c, { tenantId: 't1', objectiveId: 'o1' });
  assert.equal(C.canonical(admitted), C.canonical(rebuilt));
  assert.deepEqual(Object.keys(admitted), Object.keys(rebuilt));
  const args = { plan, contract: c, tenantId: 't1', objectiveId: 'o1', rootTaskId: 'root-1' };
  const a = P.deriveChildTaskInputs({ ...args, now: NOW }); const b = P.reconstructChildTaskInputs(args);
  assert.equal(C.canonical(a), C.canonical(b));
  for (const child of a) assert.deepEqual(Object.keys(child).sort(), ['acceptedEventDetail', 'deadlineAt', 'dependencyRefs', 'dependencyTaskIds', 'executionScope', 'immutableInput', 'logicalKey', 'missionId', 'objectiveId', 'parentTaskId', 'retryBudget', 'specialist', 'tenantId']);
  assert.deepEqual(a[0].acceptedEventDetail, { admission: 'objective_plan_step', planFingerprint: admitted.fingerprint, stepId: a[0].acceptedEventDetail.stepId });
});

/* ------------------------------------------------- mutation-probe follow-ups */

test('R1-D1-ROUNDTRIP genuine results that record specialist, provider, action classes and budget verify; a recorded request the evaluator would refuse (over-cap budget, unapproved action class) is rejected as forged', () => {
  const c = contract();
  const r = S.selectSpecialist(SEL_BASE({ specialist: 'scout', provider: 'deterministic_fixture', actionClasses: [], budget: { usd: 0.5 }, contract: c }));
  assert.equal(r.decision, 'selected', JSON.stringify(r.reasons));
  assert.equal(S.assertSelectionBinding(r, SEL_OPT({ contract: c })), r);
  for (const edit of [
    (f) => { f.requested.actionClasses = ['send_email']; },
    (f) => { f.requested.budget = { usd: 99 }; },
  ]) { const f = clone(r); edit(f); throwsCode('specialist_selection_result_forged', () => S.assertSelectionBinding(reFingerprint(f), SEL_OPT({ contract: c }))); }
});

test('R1-D4-STEP a single step forged "sufficient" inside an honestly insufficient result cannot yield plan context', async () => {
  const two = [STEP, { stepId: 'recommend', capabilityNeed: 'acquisition_intelligence', evidenceNeeds: { domains: ['crm_pipeline'], minItems: 1 } }];
  const rd = readersFor(contract());
  const mixed = await A.assembleObjectiveContext({ ...BIND, now: NOW, steps: two }, { ...rd, evidence: async (b) => (b.domain === 'scout_execution' ? { status: 'ok', items: [evItem('ev-a1', 1000)], contradictions: [], unknowns: [] } : { status: 'ok', items: [], contradictions: [], unknowns: [] }) });
  assert.equal(mixed.status, 'insufficient');
  assert.deepEqual(A.stepPlanContext(mixed, 'observe', EXP()).evidenceRefs, ['ev-a1']);
  const forged = forgeSnapshot(mixed, (f) => { const s = f.snapshot.steps.find(x => x.stepId === 'recommend'); s.sufficient = true; s.reasons = []; s.evidenceRefs = ['ev-fabricated']; });
  throwsCode('context_verdict_mismatch', () => A.stepPlanContext(forged, 'recommend', EXP()));
});

test('R1-D4-STALE-CITE a step may not cite a source the snapshot itself records as not fresh', async () => {
  const stale = await assemble(contract(), { evidence: [evItem('ev-old', 10 * HOUR)] });
  assert.equal(stale.status, 'insufficient');
  const lie = forgeSnapshot(stale, (f) => { f.status = 'sufficient'; f.admissible = true; f.snapshot.steps.forEach(s => { s.sufficient = true; s.reasons = []; s.evidenceRefs = ['ev-old']; }); });
  assert.equal(lie.snapshot.sources.find(s => s.ref === 'ev-old').fresh, false);
  throwsCode('context_verdict_mismatch', () => A.assertAdmissible(lie, EXP()));
  throwsCode('context_verdict_mismatch', () => A.stepPlanContext(lie, 'observe', EXP()));
});
