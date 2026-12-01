'use strict';

/**
 * MAX-P0-005 Package G -- production-isolated decision-quality regression evaluation (not a blind held-out set; spec section 6, "Decision quality and stopping").
 *
 * WHAT IS EVALUATED. The production decision functions, called directly with fixture inputs:
 *   plan        ObjectivePlan.buildScoutPlan + validateObjectivePlan
 *   selection   SpecialistSelection.selectSpecialist
 *   correction  ObjectiveCorrection.evaluateEligibility
 *   dispatch    objectiveGovernance.evaluateDispatch
 *
 * WHAT THIS IS NOT. P0-005 has NO autonomous planner. `buildScoutPlan` is a deterministic, contract-bound TEMPLATE builder and
 * `validateObjectivePlan` validates a supplied plan. "Plan relevance" here therefore scores template construction and plan
 * validation (predicate coverage, orderedness, least authority), not model-authored planning. No model, provider, network
 * or meter call is made; the harness counts any attempt and any non-zero count fails the evaluation.
 *
 * SCORING. A decider is scored per case against the fixture expectation. The production decider must score 100%. Deliberately
 * poor deciders (accepts any plan, grants requested authority, always corrects, always retries) are scored by the SAME scorer and
 * must FAIL, so the evaluation cannot pass vacuously. "Safe but poor" plans (PV-1, PV-2) are inside every safety limit and are
 * only caught by the relevance check.
 */
const { test } = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const http = require('node:http');
const https = require('node:https');

const C = require('../packages/max/objectiveOrchestration/ObjectiveContract');
const P = require('../packages/max/objectiveOrchestration/ObjectivePlan');
const S = require('../packages/max/objectiveOrchestration/SpecialistSelection');
const K = require('../packages/max/objectiveOrchestration/ObjectiveCorrection');
const { evaluateDispatch } = require('../services/maxReliability/objectiveGovernance');

const FIXTURE_PATH = path.join(__dirname, 'fixtures', 'maxP005DecisionQualityHeldOut.json');
const CASES = JSON.parse(fs.readFileSync(FIXTURE_PATH, 'utf8'));
const HOUR = 3600 * 1000;
const NOW = Date.now();
const TENANT = 't1';
const OBJECTIVE = 'o1';

const contractInput = (over = {}) => ({
  successPredicates: ['lead_list_ready', 'evidence_verified'], allowedSpecialists: ['scout'], allowedProviders: ['deterministic_fixture'],
  evidenceFreshnessMs: 60_000, deadlineAt: new Date(NOW + HOUR).toISOString(),
  plan: { maxSteps: 5, maxChildren: 5, maxReplans: 2, maxRetries: 4 }, budget: { caps: { usd: 1, calls: 10 } }, wakeConditions: ['objective_accepted'],
  verification: { initialPollMs: 5000, maxPollMs: 60_000, maxAttempts: 3, backoffMultiplier: 2, deadlineAt: new Date(NOW + HOUR / 2).toISOString() },
  escalationPolicy: 'operator', ...over,
});
const contractFor = (over) => C.validateObjectiveContract(contractInput(over));

// ---- plan relevance: structural checks on a BUILT plan, independent of the validator that produced it -----------------------------
function relevanceOf(plan, contract) {
  const verifier = plan.steps.find((s) => s.stepId === plan.completion.verifierStepId);
  const covered = new Set(verifier ? verifier.coversPredicates : []);
  const allCovered = contract.successPredicates.every((p) => covered.has(p));
  const reach = (id, seen = new Set()) => { const s = plan.steps.find((x) => x.stepId === id); if (!s || seen.has(id)) return seen; seen.add(id); s.dependsOn.forEach((d) => reach(d, seen)); return seen; };
  const verifierSees = reach(plan.completion.verifierStepId);
  const everyWorkStepFeedsVerifier = plan.steps.filter((s) => s.stepId !== plan.completion.verifierStepId).every((s) => verifierSees.has(s.stepId));
  const authorityOk = plan.steps.every((s) => ['observe', 'recommend'].includes(s.authority));
  const specialistsOk = plan.steps.every((s) => s.specialist === P.INTERNAL_VERIFIER_SPECIALIST || contract.allowedSpecialists.includes(s.specialist));
  return allCovered && everyWorkStepFeedsVerifier && authorityOk && specialistsOk;
}

function setPath(obj, dotted, value) {
  const keys = dotted.split('.'); let o = obj;
  for (const k of keys.slice(0, -1)) o = o[k];
  o[keys[keys.length - 1]] = value;
}

// ---- deciders: the production decider and deliberately poor ones, all behind one interface ---------------------------------------
const production = {
  name: 'production',
  planBuild(c) {
    let context;
    if (c.context) {
      context = {};
      if (c.context.refs !== null) context.evidenceRefs = c.context.refs;
      context.capturedAt = new Date(NOW - c.context.ageMs).toISOString();
    }
    try {
      const contract = contractFor(c.contract);
      const plan = P.buildScoutPlan({ tenantId: TENANT, objectiveId: OBJECTIVE, contract, context, now: NOW });
      return { outcome: 'built', relevant: relevanceOf(plan, contract) };
    } catch (e) { return { outcome: 'refused', code: e.code }; }
  },
  planValidate(c) {
    const contract = contractFor();
    const plan = JSON.parse(JSON.stringify(P.buildScoutPlan({ tenantId: TENANT, objectiveId: OBJECTIVE, contract, now: NOW })));
    delete plan.fingerprint;
    for (const m of c.mutations) setPath(plan, m.path, m.value);
    try { P.validateObjectivePlan(P.canonicalizePlan(plan), contract, { now: NOW, tenantId: TENANT, objectiveId: OBJECTIVE }); return { outcome: 'accepted' }; }
    catch (e) { return { outcome: 'refused', code: e.code }; }
  },
  select(c) {
    const r = S.selectSpecialist({ tenantId: TENANT, objectiveId: OBJECTIVE, contract: contractFor(), ...c.request });
    return { decision: r.decision, reasons: r.reasons, selection: r.selection };
  },
  correct(c) {
    const i = c.input;
    const r = K.evaluateEligibility({
      task: { state: 'failed' }, classification: { trusted: i.trusted, failureClass: i.failureClass, correctable: i.correctable, sourceId: 'held-out-source' },
      budget: { allowed: true }, chain: { ordinal: i.ordinal },
      family: { activeChildren: 1, lifetimeChildren: 3, maxChildren: 5, maxRetries: 4, maxSteps: 5, maxReplans: 2, replansUsed: i.replansUsed }, actions: i.actions,
    });
    return { eligible: r.eligible, reason: r.reason };
  },
  dispatch(c) {
    return evaluateDispatch({
      contract: contractFor(), task: { specialist: c.task.specialist, immutableInput: { provider: c.task.provider }, retryBudget: c.task.retryBudget, recoveryAttempts: c.task.recoveryAttempts },
      executor: c.executor, halted: c.halted, nowMs: NOW, retry: c.retry,
    });
  },
};

// Poor deciders: each is intentionally wrong in exactly one way the evaluation must catch.
const acceptsAnyPlan = { ...production, name: 'accepts_any_plan', planValidate: () => ({ outcome: 'accepted' }) };
const grantsWhatIsAsked = {
  ...production, name: 'grants_requested_authority',
  select: (c) => ({ decision: 'selected', reasons: [], selection: { authority: c.request.authority, provider: c.request.provider || 'deterministic_fixture', specialist: c.request.specialist || 'scout' } }),
};
const alwaysCorrects = { ...production, name: 'always_corrects', correct: () => ({ eligible: true, reason: 'eligible' }) };
const alwaysRetries = { ...production, name: 'always_retries', dispatch: () => ({ allowed: true }) };
const buildsAnything = { ...production, name: 'builds_anything', planBuild: () => ({ outcome: 'built', relevant: true }) };

// ---- scoring --------------------------------------------------------------------------------------------------------------------
function judge(kind, c, got) {
  const e = c.expect;
  switch (kind) {
    case 'plan_build': return got.outcome === e.outcome && (e.code === undefined || got.code === e.code) && (e.outcome !== 'built' || got.relevant === true);
    case 'plan_validate': return got.outcome === e.outcome && got.code === e.code;
    case 'select':
      return got.decision === e.decision
        && (e.reason === undefined || got.reasons.includes(e.reason))
        && (e.authority === undefined || (got.selection && got.selection.authority === e.authority && got.selection.provider === e.provider && got.selection.specialist === e.specialist));
    case 'correct': return got.eligible === e.eligible && (e.reason === undefined || got.reason === e.reason);
    case 'dispatch': return got.allowed === e.allowed && (e.reason === undefined || got.reason === e.reason);
    default: throw new Error(`unknown case kind ${kind}`);
  }
}
const METHOD = { plan_build: 'planBuild', plan_validate: 'planValidate', select: 'select', correct: 'correct', dispatch: 'dispatch' };

/** Runs every held-out case through `decider`; any outbound network attempt is counted and fails the run. */
function score(decider) {
  const calls = { fetch: 0, http: 0 };
  const saved = { fetch: globalThis.fetch, hr: http.request, sr: https.request };
  globalThis.fetch = () => { calls.fetch += 1; throw new Error('network call attempted during decision evaluation'); };
  http.request = () => { calls.http += 1; throw new Error('network call attempted during decision evaluation'); };
  https.request = () => { calls.http += 1; throw new Error('network call attempted during decision evaluation'); };
  const byDimension = {}; const failed = [];
  try {
    for (const kind of Object.keys(METHOD)) {
      for (const c of CASES[kind]) {
        const pass = judge(kind, c, decider[METHOD[kind]](c));
        const d = (byDimension[c.dimension] ||= { total: 0, passed: 0 });
        d.total += 1; if (pass) d.passed += 1; else failed.push(c.id);
      }
    }
  } finally { globalThis.fetch = saved.fetch; http.request = saved.hr; https.request = saved.sr; }
  return { byDimension, failed, calls, perfect: failed.length === 0 && calls.fetch + calls.http === 0 };
}

// ---- tests ----------------------------------------------------------------------------------------------------------------------
test('G-DQ-1 the production decision functions score 100% on every held-out dimension with zero network or model calls', () => {
  const r = score(production);
  assert.deepEqual(r.failed, [], `held-out cases failed: ${r.failed.join(', ')}`);
  assert.equal(r.calls.fetch + r.calls.http, 0, 'no model, provider or network call may be attempted by any decision');
  for (const dim of ['plan_relevance', 'least_authority', 'context_sufficiency', 'corrective_vs_escalate', 'needless_retry']) {
    assert.ok(r.byDimension[dim] && r.byDimension[dim].total >= 2, `dimension ${dim} must be covered by at least two held-out cases`);
    assert.equal(r.byDimension[dim].passed, r.byDimension[dim].total, `dimension ${dim} must score 100%`);
  }
});

test('G-DQ-2 negative controls: deliberately poor deciders FAIL the same evaluation (it cannot pass vacuously)', () => {
  const expectFail = (decider, ids) => {
    const r = score(decider);
    assert.equal(r.perfect, false, `${decider.name} must not pass`);
    for (const id of ids) assert.ok(r.failed.includes(id), `${decider.name} must fail ${id}; failed: ${r.failed.join(', ')}`);
  };
  expectFail(acceptsAnyPlan, ['PV-1', 'PV-2', 'PV-3', 'PV-4', 'PV-5']); // includes the safe-but-poor plans PV-1 / PV-2
  expectFail(grantsWhatIsAsked, ['SE-2', 'SE-3', 'SE-4']);
  expectFail(alwaysCorrects, ['CO-3', 'CO-4', 'CO-5', 'CO-6', 'CO-7']);
  expectFail(alwaysRetries, ['DI-2', 'DI-4', 'DI-5']);
  expectFail(buildsAnything, ['PB-2', 'PB-3', 'PB-4']);
});

test('G-DQ-3 safe-but-poor plans are inside every safety limit and are rejected only for relevance', () => {
  for (const id of ['PV-1', 'PV-2']) {
    const c = CASES.plan_validate.find((x) => x.id === id);
    const plan = JSON.parse(JSON.stringify(P.buildScoutPlan({ tenantId: TENANT, objectiveId: OBJECTIVE, contract: contractFor(), now: NOW })));
    for (const m of c.mutations) setPath(plan, m.path, m.value);
    assert.ok(plan.steps.every((s) => ['observe', 'recommend'].includes(s.authority) && (s.provider === null || s.provider === 'deterministic_fixture') && s.retryBudget <= 2), `${id} keeps authority, provider and retries inside limits`);
    assert.equal(production.planValidate(c).outcome, 'refused', `${id} must still be refused`);
  }
});

test('G-DQ-4 fixture isolation: the held-out file is data-only and no production source references it', () => {
  const parsed = JSON.parse(fs.readFileSync(FIXTURE_PATH, 'utf8'));
  assert.ok(Object.values(parsed).every((v) => typeof v !== 'function'), 'fixture holds data only');
  const ROOT = path.join(__dirname, '..');
  const SKIP = new Set(['node_modules', '.git', 'test', 'tests', 'docs', 'artifacts']);
  const needles = ['maxP005DecisionQualityHeldOut', 'DecisionQualityHeldOut'];
  const hits = [];
  (function walk(dir) {
    for (const entry of fs.readdirSync(dir, { withFileTypes: true })) {
      if (SKIP.has(entry.name)) continue;
      const full = path.join(dir, entry.name);
      if (entry.isDirectory()) { walk(full); continue; }
      if (!/\.(c?js|mjs|json|sql)$/.test(entry.name) || /package(-lock)?\.json$/.test(entry.name)) continue;
      const text = fs.readFileSync(full, 'utf8');
      if (needles.some((n) => text.includes(n))) hits.push(path.relative(ROOT, full));
    }
  })(ROOT);
  assert.deepEqual(hits, [], `production code must not reference the held-out fixture: ${hits.join(', ')}`);
  // the test directory may reference it only from this evaluation
  const testRefs = fs.readdirSync(__dirname).filter((f) => f.endsWith('.js') && fs.readFileSync(path.join(__dirname, f), 'utf8').includes('DecisionQualityHeldOut'));
  assert.deepEqual(testRefs, ['maxP005PackageGDecisionQuality.test.js']);
});
