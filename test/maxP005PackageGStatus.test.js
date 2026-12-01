'use strict';
/**
 * MAX-P0-005 Package G -- objective status projection, operator-operation guards and read-only structure. No database: the projection is pure
 * and the mutation guards run before any database access (a null pool proves it).
 */
const { test } = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const { projectObjectiveStatus, fmtMicro } = require('../packages/max/workspace/ObjectiveStatus');
const { runObjectiveRecovery } = require('../services/maxReliability/objectiveRecovery');

const NOW = Date.parse('2026-12-01T12:00:00Z');
const step = (stepId, role, state, extra = {}) => ({ taskId: `t-${stepId}`, stepId, role, canonical: role === 'verifier', state, dependencies: 'eligible', ...extra });
const base = (over = {}) => ({
  root: { id: 'root-1', state: 'running' },
  steps: [step('observe', 'step', 'queued'), step('recommend', 'step', 'queued', { dependencies: 'pending' }), step('verify', 'verifier', 'queued', { dependencies: 'pending' })],
  budget: { calls: { capMicro: '10000000', settledMicro: '2000000', reservedMicro: '1000000' } },
  control: { halted: false, reason: null }, verdict: null, successPredicates: ['lead_list_ready', 'evidence_verified'], corrections: 0, nowMs: NOW, deadlineAt: '2026-12-01T13:00:00Z', ...over,
});
const done = () => [step('observe', 'step', 'completed'), step('recommend', 'step', 'completed'), step('verify', 'verifier', 'completed')];
const verdict = (outcomes) => ({ outcome: 'verified', predicates: outcomes.map(([predicateId, outcome]) => ({ predicateId, kind: 'k', outcome })) });

test('G-1 a running objective is never achieved; counts, plan revision, budget and deadline are reported from persisted rows', () => {
  const s = projectObjectiveStatus(base({ corrections: 2 }));
  assert.equal(s.achieved, false); assert.equal(s.state, 'running'); assert.equal(s.planRevision, 3);
  assert.deepEqual({ ready: s.steps.ready, waiting: s.steps.waiting, verified: s.steps.verified, total: s.steps.total }, { ready: 1, waiting: 2, verified: 0, total: 3 });
  assert.deepEqual(s.budget.calls, { cap: '10', settled: '2', reserved: '1', remaining: '7', overrun: false });
  assert.deepEqual(s.deadline, { at: '2026-12-01T13:00:00.000Z', remainingMs: 3600000, passed: false });
  assert.deepEqual(s.predicates, { verified: [], unverified: ['lead_list_ready', 'evidence_verified'], unknown: [], evidence: 'pending' });
  assert.equal(s.intervention.required, false);
});

test('G-2 only an independently verified completed objective over fully verified steps is achieved; anything else says so', () => {
  const ok = projectObjectiveStatus(base({ root: { id: 'r', state: 'completed' }, steps: done(), verdict: verdict([['lead_list_ready', 'verified'], ['evidence_verified', 'verified']]) }));
  assert.equal(ok.achieved, true); assert.deepEqual(ok.predicates, { verified: ['lead_list_ready', 'evidence_verified'], unverified: [], unknown: [], evidence: 'verdict' });
  const reported = projectObjectiveStatus(base({ steps: [step('observe', 'step', 'awaiting_verification'), step('recommend', 'step', 'queued'), step('verify', 'verifier', 'queued')] }));
  assert.equal(reported.achieved, false); assert.equal(reported.steps.reportedUnverified, 1);
  const lie = projectObjectiveStatus(base({ root: { id: 'r', state: 'completed' }, steps: [step('observe', 'step', 'completed'), step('recommend', 'step', 'awaiting_verification'), step('verify', 'verifier', 'queued')] }));
  assert.equal(lie.achieved, false); assert.match(lie.sentence, /NOT confirmed/); assert.ok(lie.intervention.reasons.some((r) => r.reasonCode === 'root_completed_over_unverified_steps'));
  assert.equal(projectObjectiveStatus(base({ root: { id: 'r', state: 'completed' }, steps: [] })).achieved, false, 'no steps is never success');
});

test('G-1b a step waiting on its dependencies (blocked_dependency) is waiting, not an operator need; a recovery_required step is', () => {
  const waiting = projectObjectiveStatus(base({ steps: [step('observe', 'step', 'completed'), step('recommend', 'step', 'blocked_dependency', { dependencies: 'eligible' }), step('verify', 'verifier', 'blocked_dependency', { dependencies: 'pending' })] }));
  assert.equal(waiting.intervention.required, false); assert.equal(waiting.steps.needsOperator, 0); assert.equal(waiting.steps.waiting, 2); assert.equal(waiting.steps.ready, 0);
  assert.equal(projectObjectiveStatus(base({ steps: [step('observe', 'step', 'recovery_required', { recoveryReason: 'lease_expired' })] })).steps.needsOperator, 1);
});

test('G-3 a predicate is verified only from the verifier step\'s own verdict and only while that step is completed', () => {
  const v = verdict([['lead_list_ready', 'verified'], ['evidence_verified', 'contradicted']]);
  const partial = projectObjectiveStatus(base({ steps: done(), verdict: v }));
  assert.deepEqual(partial.predicates, { verified: ['lead_list_ready'], unverified: ['evidence_verified'], unknown: [], evidence: 'verdict' });
  const notDone = projectObjectiveStatus(base({ steps: [step('observe', 'step', 'completed'), step('recommend', 'step', 'completed'), step('verify', 'verifier', 'awaiting_verification')], verdict: v }));
  assert.deepEqual(notDone.predicates.verified, [], 'a stale or foreign verdict is not shown while the verifier step is not completed');
});

test('G-3b achieved requires a COMPLETED CANONICAL verifier; compacted or absent verdict detail yields UNKNOWN predicates, never inferred verified', () => {
  // every step completed and the root completed, but the "verifier" is not the canonical one (e.g. wrong specialist / plan binding)
  const imposter = projectObjectiveStatus(base({ root: { id: 'r', state: 'completed' }, steps: [step('observe', 'step', 'completed'), step('recommend', 'step', 'completed'), step('verify', 'verifier', 'completed', { canonical: false })], verdict: verdict([['lead_list_ready', 'verified'], ['evidence_verified', 'verified']]) }));
  assert.equal(imposter.achieved, false, 'a non-canonical verifier can never make an objective achieved');
  assert.deepEqual(imposter.predicates.verified, [], 'nor can its verdict mark predicates verified');
  assert.ok(imposter.intervention.reasons.some((r) => r.reasonCode === 'root_completed_without_canonical_verifier'));
  // oversize verdict events keep only counts (boundDetail): the per-predicate outcomes are gone, so nothing may be inferred
  const compacted = projectObjectiveStatus(base({ root: { id: 'r', state: 'completed' }, steps: done(), verdict: { outcome: 'verified', predicates: { count: 2, outcomes: ['verified'], truncated: true } } }));
  assert.equal(compacted.achieved, true, 'task states still decide achievement');
  assert.deepEqual({ v: compacted.predicates.verified, u: compacted.predicates.unverified, e: compacted.predicates.evidence }, { v: [], u: [], e: 'compacted' });
  assert.equal(compacted.predicates.unknown.length, 2, 'both predicates are reported unknown, not verified and not unverified');
  const absent = projectObjectiveStatus(base({ root: { id: 'r', state: 'completed' }, steps: done(), verdict: null }));
  assert.deepEqual({ v: absent.predicates.verified, u: absent.predicates.unknown.length, e: absent.predicates.evidence }, { v: [], u: 2, e: 'absent' });
  // before the verifier completes, predicates are genuinely unverified (not unknown)
  const pending = projectObjectiveStatus(base());
  assert.deepEqual({ u: pending.predicates.unverified.length, k: pending.predicates.unknown.length, e: pending.predicates.evidence }, { u: 2, k: 0, e: 'pending' });
});

test('G-4 interventions carry the exact reason; halt, deadline and escalation each require an operator', () => {
  const esc = projectObjectiveStatus(base({ steps: [step('observe', 'step', 'escalated', { escalationReason: 'budget_exhausted' }), step('recommend', 'step', 'queued', { dependencies: 'dead' }), step('verify', 'verifier', 'queued', { dependencies: 'dead' })] }));
  assert.equal(esc.intervention.required, true); assert.equal(esc.intervention.reasons[0].reasonCode, 'budget_exhausted'); assert.equal(esc.steps.needsOperator, 1);
  const rec = projectObjectiveStatus(base({ steps: [step('observe', 'step', 'recovery_required', { recoveryReason: 'lease_expired' }), step('recommend', 'step', 'queued'), step('verify', 'verifier', 'queued')] }));
  assert.match(rec.intervention.reasons[0].text, /stopped renewing its lease/);
  const halted = projectObjectiveStatus(base({ control: { halted: true, reason: 'operator review' } }));
  assert.equal(halted.halted, true); assert.ok(halted.intervention.reasons.some((r) => r.reasonCode === 'objective_halted' && r.text === 'operator review'));
  const late = projectObjectiveStatus(base({ deadlineAt: '2026-12-01T11:00:00Z' }));
  assert.equal(late.deadline.passed, true); assert.equal(late.deadline.remainingMs, 0); assert.ok(late.intervention.reasons.some((r) => r.reasonCode === 'objective_deadline_passed'));
  const rootEsc = projectObjectiveStatus(base({ root: { id: 'r', state: 'escalated', escalationReason: 'operator_escalated' } }));
  assert.equal(rootEsc.intervention.reasons[0].reasonCode, 'operator_escalated');
});

test('G-5 budget arithmetic is exact: remaining never goes negative, an overrun is flagged, decimals round-trip', () => {
  const s = projectObjectiveStatus(base({ budget: { usd: { capMicro: '1000000', settledMicro: '1200000', reservedMicro: '0' }, calls: { capMicro: '1500000', settledMicro: '1', reservedMicro: '0' } } }));
  assert.deepEqual(s.budget.usd, { cap: '1', settled: '1.2', reserved: '0', remaining: '0', overrun: true });
  assert.equal(s.budget.calls.remaining, '1.499999');
  assert.equal(fmtMicro(0n), '0'); assert.equal(fmtMicro(10_000_000n), '10'); assert.equal(fmtMicro(1n), '0.000001');
});

test('G-6 every mutating operation is refused before any database access unless the tenant is confirmed twice and an operator is named', async () => {
  const code = (c) => (e) => { assert.equal(e.code, c, `${c} vs ${e.code}: ${e.message}`); return true; };
  const o = { tenantId: '10', rootTaskId: 'r1' };
  await assert.rejects(runObjectiveRecovery(null, { ...o, mode: 'apply' }), code('recovery_tenant_unconfirmed'));
  await assert.rejects(runObjectiveRecovery(null, { ...o, mode: 'apply', confirmTenant: '11', operator: 'jacob' }), code('recovery_tenant_unconfirmed'));
  await assert.rejects(runObjectiveRecovery(null, { ...o, mode: 'apply', confirmTenant: '10' }), code('recovery_actor_required'));
  await assert.rejects(runObjectiveRecovery(null, { ...o, mode: 'apply', confirmTenant: '10', operator: 'x y' }), code('recovery_actor_required'));
  const ok = { ...o, confirmTenant: '10', operator: 'jacob' };
  await assert.rejects(runObjectiveRecovery(null, { ...ok, mode: 'reverify' }), code('recovery_task_required'));
  await assert.rejects(runObjectiveRecovery(null, { ...ok, mode: 'resolve', action: 'delete', controlKey: 'k' }), code('objective_control_invalid'));
  await assert.rejects(runObjectiveRecovery(null, { ...ok, mode: 'resolve', action: 'halt' }), code('recovery_control_key_required'));
  await assert.rejects(runObjectiveRecovery(null, { ...ok, mode: 'cancel' }), code('recovery_mode_invalid'));
  await assert.rejects(runObjectiveRecovery(null, { tenantId: '10', mode: 'plan' }), code('recovery_objective_required'));
});

test('G-7 structure: the status path is read-only, and the CLI only calls existing fenced store operations', () => {
  const read = (p) => fs.readFileSync(path.join(__dirname, '..', p), 'utf8');
  const strip = (s) => s.replace(/\/\*[\s\S]*?\*\//g, '').replace(/^\s*\/\/.*$/gm, '');
  for (const f of ['services/maxReliability/objectiveStatusReader.js', 'packages/max/workspace/ObjectiveStatus.js']) {
    const src = strip(read(f));
    assert.ok(!/\b(INSERT|UPDATE|DELETE|TRUNCATE|ALTER|DROP|CREATE)\b/.test(src.replace(/clock_timestamp/g, '')), `${f} contains no write statement`);
    assert.ok(!/\b(claimTask|start|heartbeat|reportCompletion|applyVerdict|progressObjective|controlObjective|recordDriverEvent)\s*\(/.test(src), `${f} calls no mutating store operation`);
  }
  assert.ok(!/require\(['"][^'"]*(anthropic|gemini|meteredGemini|providers)[^'"]*['"]\)|ANTHROPIC_API_KEY/i.test(strip(read('services/maxReliability/objectiveRecovery.js'))), 'no provider or Anthropic path');
  const rec = strip(read('services/maxReliability/objectiveRecovery.js'));
  const calls = [...rec.matchAll(/store\.(\w+)\(/g)].map((m) => m[1]).sort();
  assert.deepEqual(calls, ['controlObjective', 'progressObjective', 'refreshVerifierReport'], 'exactly the three existing fenced operations');
  assert.ok(!/\bpool\.query\(/.test(rec), 'the recovery module issues no SQL of its own');
});

test('G-S1 spec criterion 11: no P0-005 production source reaches an Anthropic credential, client, provider or fallback (the only mentions are refusals)', () => {
  const ROOT = path.join(__dirname, '..');
  const files = [];
  const add = (rel) => { const full = path.join(ROOT, rel); if (fs.statSync(full).isDirectory()) fs.readdirSync(full).forEach((f) => add(path.join(rel, f))); else if (/\.(c?js)$/.test(rel)) files.push(rel); };
  ['packages/max/objectiveOrchestration', 'services/maxReliability/outcomeVerifiers', 'services/maxReliability/maxObjectiveDriver.js', 'services/maxReliability/scoutObjectiveExecutors.js',
    'services/maxReliability/objectiveGovernance.js', 'services/maxReliability/objectiveRecovery.js', 'services/maxReliability/objectiveStatusReader.js', 'services/maxReliability/objectiveProgressionAuthority.js',
    'services/maxReliability/objectiveAdmissionAuthorization.js', 'services/maxReliability/objectiveAdmissionContext.js', 'services/maxReliability/objectiveEvidenceReader.js',
    'services/maxReliability/objectiveVerificationReader.js', 'services/maxReliability/objectiveReadOnly.js', 'packages/max/workspace/ObjectiveStatus.js', 'scripts/max-reliability/recover.cjs'].forEach(add);
  assert.ok(files.length >= 20, `expected the whole P0-005 surface, saw ${files.length} files`);
  const offenders = [];
  for (const rel of files) {
    const lines = fs.readFileSync(path.join(ROOT, rel), 'utf8').split('\n');
    lines.forEach((line, i) => {
      if (/ANTHROPIC_API_KEY|api\.anthropic|@anthropic-ai|require\([^)]*anthropic/i.test(line)) offenders.push(`${rel}:${i + 1} credential/client`);
      else if (/anthropic|claude/i.test(line) && !/\.test\(|RETIRED|retired|hasAnthropic|Anthropic is/i.test(line) && !/^\s*(\/\/|\*|\/\*)/.test(line)) offenders.push(`${rel}:${i + 1} ${line.trim().slice(0, 80)}`);
    });
  }
  assert.deepEqual(offenders, []);
});
