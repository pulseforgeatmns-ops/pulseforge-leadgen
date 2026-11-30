'use strict';
/** MAX-P0-005 Package D: pure verification semantics (no database). */
const { test } = require('node:test');
const assert = require('node:assert/strict');
const V = require('../objectiveOrchestration/ObjectiveVerification');

const policy = { initialPollMs: 5000, maxPollMs: 60000, backoffMultiplier: 2, jitterRatio: 0.1, maxAttempts: 5 };
const obs = (over = {}) => ({ binding: {}, observedAt: '2026-01-01T00:00:00Z', predicateResults: [{ predicateId: 'p1', kind: 'discovery_evidence', outcome: 'verified', level: 'observed', evidenceRefs: ['e1'], ...over }] });

test('PU-1 a source may supply observations only: decisions and unknown fields are refused', () => {
  assert.doesNotThrow(() => V.validateSourceOutput(obs()));
  assert.throws(() => V.validateSourceOutput({ ...obs(), outcome: 'verified' }), /may not supply/);
  assert.throws(() => V.validateSourceOutput({ ...obs(), evidenceRefs: ['x'] }), /may not supply/);
  assert.throws(() => V.validateSourceOutput(obs({ outcome: 'verified', evidenceRefs: [] })), /evidence reference/);
  assert.throws(() => V.validateSourceOutput(obs({ extra: 1 })), /Unknown predicate result field/);
  assert.throws(() => V.validateSourceOutput(obs({ outcome: 'error', nextCheckAt: '2026-01-01T00:00:00Z' })), /Only a pending/);
  assert.throws(() => V.validateSourceOutput(obs({ kind: 'telepathy' })), /kind/);
  assert.throws(() => V.validateSourceOutput(obs({ level: 'vibes' })), /level/);
});

test('PU-2 authority needs the catalog entry AND the source grant for kind and predicate', () => {
  const req = (p) => ({ p1: { kind: 'discovery_evidence', requiredLevel: 'observed' } })[p] || null;
  const src = (kinds, predicates) => ({ authority: { kinds, predicates } });
  assert.deepEqual(V.checkAuthority(src(['discovery_evidence'], ['p1']), ['p1'], req), { ok: true });
  assert.equal(V.checkAuthority(src(['discovery_evidence'], []), ['p1'], req).code, 'source_not_authorized');
  assert.equal(V.checkAuthority(src(['internal_mutation'], ['p1']), ['p1'], req).code, 'source_not_authorized');
  assert.equal(V.checkAuthority(src(['discovery_evidence'], ['p1', 'p2']), ['p1', 'p2'], req).code, 'predicate_not_in_catalog');
  assert.equal(V.checkAuthority({}, ['p1'], req).code, 'source_not_authorized');
  assert.equal(V.checkAuthority(null, ['p1'], req).code, 'source_not_authorized');
});

test('PU-3 aggregation requires exact coverage and demotes kind/level shortfalls', () => {
  const req = () => ({ kind: 'discovery_evidence', requiredLevel: 'delivered' });
  assert.throws(() => V.aggregate(['p1', 'p2'], obs().predicateResults, req), /exactly the required/);
  assert.throws(() => V.aggregate(['p1'], [...obs().predicateResults, { ...obs().predicateResults[0], predicateId: 'zz' }], req), /exactly the required/);
  assert.equal(V.aggregate(['p1'], obs().predicateResults, req).outcome, 'unverifiable');
  assert.equal(V.aggregate(['p1'], obs({ level: 'delivered' }).predicateResults, req).outcome, 'verified');
  assert.equal(V.aggregate(['p1'], obs({ level: 'business_outcome' }).predicateResults, req).outcome, 'verified');
});

test('PU-4 scheduleNext is bounded by the polling policy and the deadline, deterministic, and never an immediate retry', () => {
  const now = 1_000_000;
  for (let attempt = 1; attempt <= 8; attempt += 1) {
    const r = V.scheduleNext({ nowMs: now, attempt, policy, key: 'k' });
    assert.equal(r.window, true); assert.ok(r.intervalMs >= policy.initialPollMs && r.intervalMs <= policy.maxPollMs, `attempt ${attempt}: ${r.intervalMs}`);
    assert.deepEqual(r, V.scheduleNext({ nowMs: now, attempt, policy, key: 'k' }));
  }
  assert.equal(V.scheduleNext({ nowMs: now, attempt: 1, policy, deadlineMs: now + 3000, key: 'k' }).window, false);
  assert.equal(V.scheduleNext({ nowMs: now, attempt: 1, policy, deadlineMs: now - 1, key: 'k' }).window, false);
  const hinted = V.scheduleNext({ nowMs: now, attempt: 1, policy, hintMs: now + 30000, key: 'k' });
  assert.ok(hinted.nextCheckMs >= now + 30000 && hinted.nextCheckMs <= now + policy.maxPollMs, 'a hint can only delay, within policy');
  assert.ok(V.scheduleNext({ nowMs: now, attempt: 1, policy, hintMs: now + 9e9, key: 'k' }).nextCheckMs <= now + policy.maxPollMs, 'a hint can never exceed maxPollMs');
  assert.ok(V.scheduleNext({ nowMs: now, attempt: 1, policy, hintMs: 1, key: 'k' }).nextCheckMs >= now + policy.initialPollMs, 'a hint can never schedule earlier than policy');
});

test('PU-5 fingerprints are order-independent for sets and sensitive to every bound input', () => {
  const c = { successPredicates: ['b', 'a'], evidenceFreshnessMs: 1, verification: { x: 1 }, version: 1 };
  assert.equal(V.contractFingerprint(c), V.contractFingerprint({ ...c, successPredicates: ['a', 'b'] }));
  assert.notEqual(V.contractFingerprint(c), V.contractFingerprint({ ...c, evidenceFreshnessMs: 2 }));
  const a = [{ stepId: 's1', taskId: '1', resultFingerprint: 'x' }, { stepId: 's2', taskId: '2', resultFingerprint: 'y' }];
  assert.equal(V.effectiveFingerprint(a), V.effectiveFingerprint([...a].reverse()));
  assert.notEqual(V.effectiveFingerprint(a), V.effectiveFingerprint([{ ...a[0], resultFingerprint: 'z' }, a[1]]));
  assert.notEqual(V.effectiveFingerprint(a), V.effectiveFingerprint([{ ...a[0], taskId: '9' }, a[1]]));
});

test('PU-6 event payloads are bounded: oversize predicate/predecessor/evidence lists are compacted deterministically, never stored unbounded', () => {
  const big = { sourceId: 's', predicates: Array.from({ length: 64 }, (_, i) => ({ predicateId: `p${i}`, outcome: i % 2 ? 'error' : 'pending', reasonCode: 'x'.repeat(60), kind: 'discovery_evidence', level: 'observed', requiredLevel: 'observed' })) };
  const small = V.boundDetail({ a: 1 }); assert.deepEqual(small, { a: 1 });
  const compact = V.boundDetail(big, 2000);
  assert.deepEqual(compact.predicates, { count: 64, outcomes: ['error', 'pending'], truncated: true });
  assert.ok(JSON.stringify(compact).length <= 2000);
  assert.throws(() => V.boundDetail({ other: 'z'.repeat(5000) }, 2000), /exceeds its bound/);
  assert.equal(V.boundDetail({ predecessors: Array.from({ length: 50 }, (_, i) => ({ i })), x: 'y'.repeat(100) }, 400).predecessors.length, 16);
});
