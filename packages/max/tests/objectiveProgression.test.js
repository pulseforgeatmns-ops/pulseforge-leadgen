'use strict';
/** MAX-P0-005 Package C pure logic: verdicts, correction eligibility, supersession resolution. No I/O. */
const { test } = require('node:test');
const assert = require('node:assert/strict');
const PV = require('../objectiveOrchestration/ObjectiveVerdict');
const PC = require('../objectiveOrchestration/ObjectiveCorrection');
const PR = require('../objectiveOrchestration/ObjectiveProgression');

const BIND = { tenantId: 't', objectiveId: '1', rootTaskId: 'r', taskId: 'x', sourceId: 's', resultFingerprint: PV.resultFingerprint({ a: 1 }, ['e']) };
const verdict = (over = {}) => ({ outcome: 'verified', binding: { ...BIND }, evidenceRefs: ['e1'], observedAt: new Date().toISOString(), ...over });

test('U-1 verdict transitions: only verified completes; error changes nothing', () => {
  assert.equal(PV.transitionFor('verified').to, 'completed');
  assert.equal(PV.transitionFor('contradicted').to, 'failed');
  assert.equal(PV.transitionFor('unverifiable').to, 'escalated');
  assert.equal(PV.transitionFor('error').to, null);
  assert.throws(() => PV.transitionFor('approved'));
});

test('U-2 a verdict must match its expected binding exactly; extra keys and wrong fields are refused', () => {
  PV.assertBinding(verdict(), BIND);
  for (const k of Object.keys(BIND)) assert.throws(() => PV.assertBinding(verdict({ binding: { ...BIND, [k]: 'other' } }), BIND), undefined, k);
  assert.throws(() => PV.assertBinding(verdict({ extra: 1 }), BIND));
  assert.throws(() => PV.assertBinding(verdict({ evidenceRefs: [] }), BIND));
  assert.notEqual(PV.resultFingerprint({ a: 1 }, ['e']), PV.resultFingerprint({ a: 2 }, ['e']));
  assert.equal(PV.resultFingerprint({ a: 1, b: 2 }, []), PV.resultFingerprint({ b: 2, a: 1 }, []));
});

test('U-3 correction eligibility is default-deny and never trusts an unbound classification', () => {
  const base = { task: { state: 'failed' }, chain: { ordinal: 0 }, family: { lifetimeChildren: 3, maxChildren: 6, maxRetries: 4, maxSteps: 5, maxReplans: 2, replansUsed: 0 }, budget: { allowed: true } };
  const trusted = { trusted: true, sourceId: 'c', failureClass: 'rate_limited', correctable: true };
  assert.equal(PC.evaluateEligibility({ ...base, classification: trusted }).eligible, true);
  assert.equal(PC.evaluateEligibility({ ...base, classification: null }).decision, 'ineligible_untrusted');
  assert.equal(PC.evaluateEligibility({ ...base, classification: { ...trusted, trusted: false } }).decision, 'ineligible_untrusted');
  assert.equal(PC.evaluateEligibility({ ...base, classification: { ...trusted, extra: 1 } }).decision, 'ineligible_untrusted');
  assert.equal(PC.evaluateEligibility({ ...base, classification: { ...trusted, failureClass: 'invented' } }).reason, 'failure_class_not_correctable');
  assert.equal(PC.evaluateEligibility({ ...base, classification: trusted, budget: null }).reason, 'correction_budget_denied');
  assert.equal(PC.evaluateEligibility({ ...base, classification: trusted, budget: { allowed: 'yes' } }).eligible, false);
  assert.equal(PC.evaluateEligibility({ ...base, classification: trusted, chain: { ordinal: PC.MAX_CORRECTIONS_PER_STEP } }).reason, 'correction_limit_reached');
  assert.equal(PC.evaluateEligibility({ ...base, classification: trusted, family: { ...base.family, lifetimeChildren: 6 } }).reason, 'child_limit_reached');
  assert.equal(PC.evaluateEligibility({ ...base, classification: trusted, actions: { sent: 1 } }).reason, 'external_action_present');
  assert.equal(PC.evaluateEligibility({ ...base, task: { state: 'escalated' }, classification: trusted }).reason, 'step_not_failed');
});

test('U-4 correction identity is deterministic and contiguous', () => {
  assert.equal(PC.correctionIdentity({ originalLogicalKey: 'k', ordinal: 2 }).logicalKey, 'k#correction-2');
  assert.throws(() => PC.correctionIdentity({ originalLogicalKey: 'k', ordinal: 0 }));
});

test('U-5 effective-step resolution follows supersession chains; cycles and foreign tasks are rejected at construction', () => {
  const kids = ['a', 'b', 'c'].map((id) => ({ id, state: 'queued' }));
  const fam = (sup, children = kids) => PR.buildFamily({ root: { id: 'r', state: 'queued' }, children, supersessions: sup });
  assert.equal(PR.effectiveTaskId(fam([{ supersededTaskId: 'a', replacementTaskId: 'b' }, { supersededTaskId: 'b', replacementTaskId: 'c' }]), 'a'), 'c');
  assert.equal(PR.effectiveTaskId(fam([]), 'a'), 'a');
  assert.throws(() => fam([{ supersededTaskId: 'a', replacementTaskId: 'b' }, { supersededTaskId: 'b', replacementTaskId: 'a' }]), /superseded or a replacement more than once|cycle/i);
  assert.throws(() => fam([{ supersededTaskId: 'a', replacementTaskId: 'zzz' }]), /outside the family/);
  assert.throws(() => fam([{ supersededTaskId: 'a', replacementTaskId: 'b' }, { supersededTaskId: 'c', replacementTaskId: 'b' }]));
});

test('U-6 (R1-B) replan and lifetime task limits are exact, including maxReplans = 0', () => {
  const base = { task: { state: 'failed' }, chain: { ordinal: 0 }, budget: { allowed: true }, classification: { trusted: true, sourceId: 'c', failureClass: 'rate_limited', correctable: true } };
  const fam = (o) => ({ lifetimeChildren: 3, maxChildren: 9, maxRetries: 4, maxSteps: 5, maxReplans: 2, replansUsed: 0, ...o });
  assert.equal(PC.evaluateEligibility({ ...base, family: fam({}) }).eligible, true);
  assert.equal(PC.evaluateEligibility({ ...base, family: fam({ replansUsed: 1 }) }).eligible, true);
  assert.equal(PC.evaluateEligibility({ ...base, family: fam({ replansUsed: 2 }) }).reason, 'replan_limit_reached');
  assert.equal(PC.evaluateEligibility({ ...base, family: fam({ maxReplans: 0 }) }).reason, 'replan_limit_reached');
  assert.equal(PC.evaluateEligibility({ ...base, family: fam({ lifetimeChildren: 6 }) }).eligible, true);
  assert.equal(PC.evaluateEligibility({ ...base, family: fam({ lifetimeChildren: 7 }) }).reason, 'task_limit_reached');
  assert.equal(PC.evaluateEligibility({ ...base, family: fam({ maxReplans: undefined }) }).reason, 'replan_limit_reached');
  assert.equal(PC.evaluateEligibility({ ...base, family: fam({ maxSteps: undefined }) }).reason, 'task_limit_reached');
});

const kid = (id, state, role = 'step') => ({ id, state, execution_scope: { role, stepId: id } });
const fam = (children, edges, extra = {}) => PR.buildFamily({ root: { id: 'r', state: 'queued' }, children, edges: edges.map(([t, d]) => ({ taskId: t, dependsOnTaskId: d })), ...extra });
const kinds = (res) => res.actions.filter((a) => ['promote', 'terminalize'].includes(a.kind)).map((a) => `${a.kind}:${a.taskId}`).sort();

test('U-7 (C-5) diamond: the join is promoted only when both branches are completed; a dead required branch terminalizes it; a held branch holds it', () => {
  const edges = [['j', 'a'], ['j', 'b']];
  const run = (a, b, j = 'blocked_dependency', opts = {}) => PR.computeProgression(fam([kid('a', a), kid('b', b), kid('j', j)], edges), { mode: 'full', ...opts });
  assert.deepEqual(kinds(run('completed', 'completed')).filter((x) => x.endsWith(':j')), ['promote:j']);
  for (const [a, b] of [['completed', 'running'], ['completed', 'awaiting_verification'], ['queued', 'completed'], ['running', 'running']]) assert.deepEqual(kinds(run(a, b)).filter((x) => x.endsWith(':j')), [], `${a}/${b}`);
  assert.deepEqual(kinds(run('completed', 'failed')).filter((x) => x.endsWith(':j')), ['terminalize:j']);
  assert.deepEqual(kinds(run('cancelled', 'completed')).filter((x) => x.endsWith(':j')), ['terminalize:j']);
  assert.deepEqual(kinds(run('completed', 'failed', 'blocked_dependency', { correctable: () => true })).filter((x) => x.endsWith(':j')), [], 'an eligible correction holds the join');
});

test('U-8 (C-6) optional edges: a dead optional dependency is skipped, a live one blocks, a required one propagates', () => {
  const mk = (req, depState) => PR.computeProgression(fam([kid('a', depState), kid('j', 'blocked_dependency')], [['j', 'a']], { requirements: [{ taskId: 'j', dependsOnTaskId: 'a', requirement: req }] }), { mode: 'full' });
  const j = (res) => kinds(res).filter((x) => x.endsWith(':j'));
  assert.deepEqual(j(mk('optional', 'failed')), ['promote:j']);
  assert.deepEqual(j(mk('optional', 'cancelled')), ['promote:j']);
  assert.deepEqual(j(mk('optional', 'running')), []);
  assert.deepEqual(j(mk('optional', 'awaiting_verification')), []);
  assert.deepEqual(j(mk('required', 'failed')), ['terminalize:j']);
  assert.deepEqual(j(mk('required', 'completed')), ['promote:j']);
});

test('U-9 (C-5) chain propagation reaches every descendant to a fixpoint', () => {
  const res = PR.computeProgression(fam([kid('a', 'failed'), kid('b', 'blocked_dependency'), kid('c', 'blocked_dependency'), kid('d', 'blocked_dependency')], [['b', 'a'], ['c', 'b'], ['d', 'c']]), { mode: 'safety' });
  assert.deepEqual(kinds(res), ['terminalize:b', 'terminalize:c', 'terminalize:d']);
});

