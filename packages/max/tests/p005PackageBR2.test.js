'use strict';

/**
 * MAX-P0-005 PR-B1-R2 -- evidence consistency and structured boundary errors (D2, D3, D7, D8).
 * Reviewer reproductions P5 (malformed contradictions), X-dup (cross-domain duplicate), reserved-namespace
 * impersonation and the raw-TypeError cases. All FAIL at 872c6b9 (R1) / b262c1c.
 */

const test = require('node:test');
const assert = require('node:assert/strict');

const C = require('../objectiveOrchestration/ObjectiveContract');
const P = require('../objectiveOrchestration/ObjectivePlan');
const A = require('../objectiveOrchestration/ObjectiveContextAssembler');

const HOUR = 3600 * 1000;
const NOW = Date.now();
const iso = (ms) => new Date(ms).toISOString();
const clone = (v) => JSON.parse(JSON.stringify(v));
const contract = (over = {}) => C.validateObjectiveContract({
  successPredicates: ['lead_list_ready', 'evidence_verified'],
  allowedSpecialists: ['scout'], allowedProviders: ['deterministic_fixture'],
  evidenceFreshnessMs: 60_000, deadlineAt: iso(NOW + HOUR),
  plan: { maxSteps: 5, maxChildren: 5, maxReplans: 2, maxRetries: 4 },
  budget: { caps: { usd: 1, calls: 10 } }, wakeConditions: ['objective_accepted'],
  verification: { initialPollMs: 5000, maxPollMs: 60_000, maxAttempts: 3, backoffMultiplier: 2, deadlineAt: iso(NOW + HOUR / 2) },
  escalationPolicy: 'operator', ...over,
});
const CODE = (code, fn) => assert.throws(fn, (e) => { assert.equal(e.code, code, `${e.name}: ${e.code}: ${e.message}`); return true; });
const rejects = async (code, p) => { try { await p; } catch (e) { assert.equal(e.code, code, `${e.name}: ${e.code}: ${e.message}`); return; } assert.fail('expected rejection'); };
const BIND = { tenantId: 'tA', objectiveId: 'o1', rootTaskId: 'r1' };
const ev = (ref, ageMs, over = {}) => ({ ref, kind: 'observed', source: 'scout_runs.run_1', observedAt: iso(NOW - ageMs), retrievedAt: iso(NOW), tenantId: 'tA', ...over });
const page = (items, extra = {}) => ({ status: 'ok', items, contradictions: [], unknowns: [], ...extra });
const STEP = (domains = ['scout_execution']) => ({ stepId: 'observe', capabilityNeed: 'acquisition_intelligence', evidenceNeeds: { domains, minItems: 1 } });
function readers({ pages = {}, context = { geography: ['Manchester NH'], segments: ['law_firm'] }, root = {}, byRef = null } = {}) {
  return {
    root: async (b) => ({ tenantId: b.tenantId, objectiveId: b.objectiveId, rootTaskId: b.rootTaskId, role: 'root', contract: contract(), retrievedAt: iso(NOW), ...root }),
    objective: async (b) => ({ id: b.objectiveId, tenantId: b.tenantId, status: 'active', updatedAt: iso(NOW - 5000), retrievedAt: iso(NOW), text: 't', context }),
    evidence: async (b) => pages[b.domain] || page([]),
    evidenceByRef: async (b) => (byRef ? byRef(b) : null),
  };
}
const assemble = (rd, req = {}) => A.assembleObjectiveContext({ ...BIND, now: NOW, steps: [STEP()], ...req }, rd);
const CV = 'context_reader_contract_violation';

/* ------------------------------------------------------------------ D2 */

test('R2-D2-VALID a well-formed contradiction still yields insufficient/contradicted', async () => {
  const r = await assemble(readers({ pages: { scout_execution: page([ev('ev-a', 10)], { contradictions: [{ code: 'conflict', refs: ['ev-a'] }] }) } }));
  assert.equal(r.status, 'insufficient');
  assert.deepEqual(r.snapshot.steps[0].reasons, ['contradicted']);
});

test('R2-D2-P5 a malformed contradictions/unknowns/refs value is a contract violation, never an empty list', async () => {
  for (const bad of [{ code: 'conflict', refs: [] }, 'CONFLICT', null, 5, true]) {
    await rejects(CV, assemble(readers({ pages: { scout_execution: page([ev('ev-a', 10)], { contradictions: bad }) } })));
    await rejects(CV, assemble(readers({ pages: { scout_execution: page([ev('ev-a', 10)], { unknowns: bad }) } })));
  }
  for (const missing of ['contradictions', 'unknowns']) {
    const p = page([ev('ev-a', 10)]); delete p[missing];
    await rejects(CV, assemble(readers({ pages: { scout_execution: p } })));
  }
  for (const refs of ['ev-a', { 0: 'ev-a' }, null, undefined]) {
    await rejects(CV, assemble(readers({ pages: { scout_execution: page([ev('ev-a', 10)], { contradictions: [{ code: 'conflict', refs }] }) } })));
  }
});

test('R2-D2-BOUNDS contradiction lists above the bound are refused as too large, not truncated', async () => {
  const many = Array.from({ length: 9 }, (_, i) => ({ code: `c${i}`, refs: [] }));
  await rejects('context_too_large', assemble(readers({ pages: { scout_execution: page([ev('ev-a', 10)], { contradictions: many }) } })));
});

/* ------------------------------------------------------------------ D3 */

const BOTH = ['scout_execution', 'crm_pipeline'];
test('R2-D3-XDUP a ref that is fresh in one domain and stale in another is a contract violation, not "sufficient"', async () => {
  const pages = { crm_pipeline: page([ev('ev:1', 1000)]), scout_execution: page([ev('ev:1', 10 * HOUR)]) };
  await rejects(CV, assemble(readers({ pages }), { steps: [STEP(BOTH)] }));
});

test('R2-D3-SOURCE the same ref with a different source or retrievedAt across domains is refused', async () => {
  await rejects(CV, assemble(readers({ pages: { crm_pipeline: page([ev('ev:1', 1000)]), scout_execution: page([ev('ev:1', 1000, { source: 'other.source' })]) } }), { steps: [STEP(BOTH)] }));
  await rejects(CV, assemble(readers({ pages: { crm_pipeline: page([ev('ev:1', 1000)]), scout_execution: page([ev('ev:1', 1000, { retrievedAt: iso(NOW - 1) })]) } }), { steps: [STEP(BOTH)] }));
});

test('R2-D3-DEDUP an identical ref seen in two domains appears once in the snapshot and counts once', async () => {
  const r = await assemble(readers({ pages: { crm_pipeline: page([ev('ev:1', 1000)]), scout_execution: page([ev('ev:1', 1000)]) } }), { steps: [STEP(BOTH)] });
  assert.equal(r.status, 'sufficient');
  assert.equal(r.snapshot.sources.filter(s => s.ref === 'ev:1').length, 1);
  assert.deepEqual(r.snapshot.steps[0].evidenceRefs, ['ev:1']);
  assert.equal(r.snapshot.sources.find(s => s.ref === 'ev:1').domain, 'crm_pipeline', 'first domain in sorted order is kept deterministically');
  const again = await assemble(readers({ pages: { scout_execution: page([ev('ev:1', 1000)]), crm_pipeline: page([ev('ev:1', 1000)]) } }), { steps: [STEP(BOTH)] });
  assert.equal(again.snapshot.fingerprint, r.snapshot.fingerprint);
});

test('R2-D3-EXPLICIT an explicitly requested ref must agree with the domain page copy', async () => {
  const pages = { scout_execution: page([ev('ev:1', 1000)]) };
  await rejects(CV, assemble(readers({ pages, byRef: () => ev('ev:1', 10 * HOUR) }), { evidenceRefs: ['ev:1'] }));
  const ok = await assemble(readers({ pages, byRef: () => ev('ev:1', 1000) }), { evidenceRefs: ['ev:1'] });
  assert.equal(ok.snapshot.sources.filter(s => s.ref === 'ev:1').length, 1);
});

/* ------------------------------------------------------------------ D7 */

test('R2-D7-RESERVED evidence refs cannot use the root: or objective: namespaces', async () => {
  for (const ref of ['root:r1', 'objective:o1', 'objective:o1:context.geography', 'ROOT:r1', 'Objective:o1:context.segments']) {
    await rejects('context_item_invalid', assemble(readers({ pages: { scout_execution: page([ev(ref, 10)]) } })));
    await rejects('context_item_invalid', assemble(readers({ pages: { scout_execution: page([ev('ev-ok', 10)]) }, byRef: () => ev(ref, 10) }), { evidenceRefs: [ref] }));
  }
  await rejects(CV, assemble(readers({ pages: { scout_execution: page([ev('ev-ok', 10)], { contradictions: [{ code: 'conflict', refs: ['root:r1'] }] }) } })));
});

test('R2-D7-ROWS a genuine snapshot has exactly one row per authoritative ref and ordinary refs containing a colon still work', async () => {
  const r = await assemble(readers({ pages: { scout_execution: page([ev('run:1:ev', 10), ev('my-root:1', 10)]) } }));
  assert.equal(r.status, 'sufficient');
  const refs = r.snapshot.sources.map(s => s.ref);
  const near = await assemble(readers({ pages: { scout_execution: page([ev('rootcause-1', 10), ev('objectives:1', 10)]) } }));
  assert.equal(near.status, 'sufficient', 'only the exact root: / objective: prefixes are reserved');
  assert.equal(new Set(refs).size, refs.length, 'no duplicated source ref');
  assert.deepEqual(r.snapshot.sources.filter(s => s.authority).map(s => s.ref).sort(), ['objective:o1', 'root:r1']);
});

/* ------------------------------------------------------------------ D8 */

test('R2-D8-SPARSE a sparse candidate list is a structured candidate error, not a TypeError', async () => {
  // eslint-disable-next-line no-sparse-arrays
  await rejects('context_candidate_invalid', assemble(readers({ pages: { scout_execution: page([ev('ev-a', 10)]) }, context: { geography: [, 'Manchester NH'], segments: ['law_firm'] } })));
  const holes = new Array(3); holes[1] = 'a';
  await rejects('context_candidate_invalid', assemble(readers({ pages: { scout_execution: page([ev('ev-a', 10)]) }, context: { geography: holes, segments: ['law_firm'] } })));
});

test('R2-D8-PLAN circular or BigInt plan.completion is a structured ObjectivePlanError (as in a step)', () => {
  const c = contract();
  const plan = P.buildScoutPlan({ tenantId: 't1', objectiveId: 'o1', contract: c, context: {}, now: NOW });
  const opts = { now: NOW, tenantId: 't1', objectiveId: 'o1' };
  const circ = clone(plan); circ.completion.self = circ.completion;
  const big = clone(plan); big.completion.n = 1n;
  const stepBig = clone(plan); stepBig.steps[0].input.n = 1n;
  for (const bad of [circ, big, stepBig]) {
    assert.throws(() => P.validateObjectivePlan(bad, c, opts), (e) => { assert.ok(e instanceof P.ObjectivePlanError, `${e.name}: ${e.message}`); return true; });
    assert.throws(() => P.reconstructObjectivePlan(bad, c, { tenantId: 't1', objectiveId: 'o1' }), (e) => e instanceof P.ObjectivePlanError);
  }
  const wholeCirc = clone(plan); wholeCirc.template = {}; wholeCirc.template.self = wholeCirc.template; // reaches only the whole-plan clone
  assert.throws(() => P.validateObjectivePlan(wholeCirc, c, opts), (e) => e instanceof P.ObjectivePlanError);
});

test('R2-D8-COERCION reader identities never coerce into a match (arrays, toString objects), field by field', async () => {
  const wrap = (v) => [[v], { toString: () => v }, { id: v }];
  for (const [field, good] of [['tenantId', 'tA'], ['objectiveId', 'o1'], ['rootTaskId', 'r1']]) {
    for (const bad of wrap(good)) await rejects('context_source_not_found', assemble(readers({ root: { [field]: bad } })));
  }
  for (const bad of wrap('tA')) {
    await rejects('context_source_not_found', assemble(readers({ pages: { scout_execution: page([ev('ev-a', 10, { tenantId: bad })]) } })));
    const rd = readers({ pages: { scout_execution: page([ev('ev-a', 10)]) } });
    await rejects('context_source_not_found', assemble({ ...rd, objective: async (b) => ({ id: b.objectiveId, tenantId: bad, status: 'active', updatedAt: iso(NOW), retrievedAt: iso(NOW), text: 't', context: {} }) }));
  }
  for (const bad of wrap('o1')) {
    const rd = readers({ pages: { scout_execution: page([ev('ev-a', 10)]) } });
    await rejects('context_source_not_found', assemble({ ...rd, objective: async (b) => ({ id: bad, tenantId: b.tenantId, status: 'active', updatedAt: iso(NOW), retrievedAt: iso(NOW), text: 't', context: {} }) }));
  }
  // a numeric id from a reader still matches the same numeric binding (existing tolerance preserved)
  const num = await A.assembleObjectiveContext({ tenantId: 5, objectiveId: 'o1', rootTaskId: 'r1', now: NOW, steps: [STEP()] }, {
    ...readers(), root: async () => ({ tenantId: 5, objectiveId: 'o1', rootTaskId: 'r1', role: 'root', contract: contract(), retrievedAt: iso(NOW) }),
    objective: async () => ({ id: 'o1', tenantId: 5, status: 'active', updatedAt: iso(NOW - 5), retrievedAt: iso(NOW), text: 't', context: { geography: ['M'], segments: ['s'] } }),
    evidence: async () => page([ev('ev-a', 10, { tenantId: 5 })]),
  });
  assert.equal(num.status, 'sufficient');
});

/* ------------------------------------------------------------------ R1 interplay */

test('R2-R1 corrected snapshots still verify under the R1 consumer boundary', async () => {
  const c = contract();
  const r = await assemble(readers({ pages: { crm_pipeline: page([ev('ev:1', 1000)]), scout_execution: page([ev('ev:1', 1000)]) } }), { steps: [STEP(BOTH)] });
  const exp = { ...BIND, contract: c };
  assert.equal(A.assertAdmissible(r, exp), r);
  assert.deepEqual(A.stepPlanContext(r, 'observe', exp).evidenceRefs, ['ev:1']);
});
