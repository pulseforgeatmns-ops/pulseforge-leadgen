'use strict';

/**
 * MAX-P0-005 Package G -- operator-facing objective status, derived ONLY from persisted rows handed in by the reader
 * (services/maxReliability/objectiveStatusReader). Pure: no I/O, no clock (the caller passes the database clock), no mutation.
 *
 * Honesty rules (spec 3.8): only a `completed` objective whose every effective step is `completed` AND whose CANONICAL verifier
 * step (`canonical === true`, decided by the reader from the same predicate the store uses) is `completed` is reported as
 * achieved. A predicate is reported verified only from the verifier step's own applied verdict and only while that step is
 * `completed`. When the verdict's per-predicate detail was compacted (oversize events keep only counts) or is absent, predicates
 * are reported UNKNOWN: they are neither inferred verified from missing evidence nor claimed unverified.
 */
const { presentDurableTaskStatus } = require('./DurableTaskStatus');

const IN_FLIGHT = new Set(['claimed', 'running']);
// A step waiting on its dependencies sits in `blocked_dependency` until a progression pass queues it: that is normal waiting, not an operator need
// (a dead dependency ends the objective through the dependency's own escalated/failed state, which is reported).
const NEEDS_OPERATOR = new Set(['escalated', 'recovery_required']);
const WAITING = new Set(['queued', 'requested', 'blocked_dependency']);
const MICRO = 1_000_000n;
const fmt = (micro) => { const n = micro < 0n ? -micro : micro; const s = `${n / MICRO}.${String(n % MICRO).padStart(6, '0')}`.replace(/\.?0+$/, ''); return (micro < 0n ? '-' : '') + (s || '0'); };

function reasonOf(row) {
  return row.escalationReason || row.recoveryReason || row.cancellationReason || null;
}

/**
 * @param {object} i
 * @param {{ id:string, state:string, escalationReason?:string, recoveryReason?:string, deadlineAt?:string|null }} i.root
 * @param {{ taskId:string, stepId:string, role:string, state:string, dependencies:string, escalationReason?:string, recoveryReason?:string, cancellationReason?:string }[]} i.steps effective steps only
 * @param {Record<string,{capMicro:string|null, settledMicro?:string, reservedMicro?:string, debitedMicro?:string, unavailableReason?:string}>} i.budget
 * @param {{ halted:boolean, reason:string|null }} i.control
 * @param {{ outcome?:string, predicates?:object[] }|null} i.verdict the verifier step's latest applied verdict detail
 * @param {string[]} i.successPredicates the contract's predicates
 * @param {number} i.corrections applied supersessions (plan revision = 1 + corrections)
 * @param {number} i.nowMs database clock
 * @param {string|null} i.deadlineAt objective deadline (ISO)
 */
function projectObjectiveStatus(i) {
  const root = i.root;
  const steps = Array.isArray(i.steps) ? i.steps : [];
  const by = (pred) => steps.filter(pred).length;
  const counts = {
    total: steps.length,
    ready: by((s) => s.state === 'queued' && s.dependencies === 'eligible'),
    waiting: by((s) => WAITING.has(s.state) && !(s.state === 'queued' && s.dependencies === 'eligible')),
    inFlight: by((s) => IN_FLIGHT.has(s.state)),
    reportedUnverified: by((s) => s.state === 'awaiting_verification'),
    verified: by((s) => s.state === 'completed'),
    needsOperator: by((s) => NEEDS_OPERATOR.has(s.state)),
    failed: by((s) => s.state === 'failed'),
    cancelled: by((s) => s.state === 'cancelled'),
  };

  const rootView = presentDurableTaskStatus({ id: root.id, state: root.state, escalationReason: root.escalationReason, recoveryReason: root.recoveryReason });
  const allStepsVerified = steps.length > 0 && counts.verified === steps.length;
  const verifier = steps.find((s) => s.role === 'verifier' && s.canonical === true);
  const verifierDone = !!verifier && verifier.state === 'completed';
  const achieved = root.state === 'completed' && allStepsVerified && verifierDone;
  const inconsistent = root.state === 'completed' && !achieved; // a completed root without verified steps and a completed canonical verifier is never presented as success

  const wanted = Array.isArray(i.successPredicates) ? i.successPredicates.map(String) : [];
  const detailPredicates = i.verdict && Array.isArray(i.verdict.predicates) ? i.verdict.predicates : null;
  let predicateEvidence = 'pending'; // the verifier has not completed: nothing is verified yet
  if (verifierDone) predicateEvidence = detailPredicates ? 'verdict' : (i.verdict && i.verdict.predicates ? 'compacted' : 'absent');
  const verifiedSet = new Set(predicateEvidence === 'verdict' ? detailPredicates.filter((p) => p && p.outcome === 'verified').map((p) => String(p.predicateId)) : []);
  const verifiedPredicates = wanted.filter((p) => verifiedSet.has(p)); // contract order, so the view never depends on the verifier's evaluation order
  const unknownPredicates = predicateEvidence === 'compacted' || predicateEvidence === 'absent' ? wanted.filter((p) => !verifiedPredicates.includes(p)) : [];
  const unverifiedPredicates = wanted.filter((p) => !verifiedPredicates.includes(p) && !unknownPredicates.includes(p));

  const budget = {};
  for (const [dimension, b] of Object.entries(i.budget || {})) {
    const cap = b.capMicro == null ? null : BigInt(b.capMicro);
    if (b.unavailableReason) {
      budget[dimension] = { available: false, reason: b.unavailableReason, cap: cap === null ? null : fmt(cap),
        used: null, remaining: null, overrun: null };
      continue;
    }
    // Research debits consume the cap even when the provider outcome is uncertain.
    const research = b.debitedMicro != null;
    const used = research ? BigInt(b.debitedMicro) : BigInt(b.settledMicro) + BigInt(b.reservedMicro);
    const usage = research
      ? { available: true, source: 'scout_research_google_spend', used: fmt(used) }
      : { settled: fmt(BigInt(b.settledMicro)), reserved: fmt(BigInt(b.reservedMicro)) };
    const remaining = cap - used;
    budget[dimension] = { cap: fmt(cap), ...usage, remaining: fmt(remaining < 0n ? 0n : remaining), overrun: remaining < 0n };
  }

  const deadlineMs = i.deadlineAt ? Date.parse(i.deadlineAt) : NaN;
  const deadline = Number.isFinite(deadlineMs)
    ? { at: new Date(deadlineMs).toISOString(), remainingMs: Math.max(0, deadlineMs - i.nowMs), passed: deadlineMs <= i.nowMs }
    : { at: null, remainingMs: null, passed: false };

  const reasons = [];
  if (root.state === 'escalated' || root.state === 'recovery_required' || root.state === 'failed') {
    const code = reasonOf(root); reasons.push({ taskId: String(root.id), stepId: null, state: root.state, reasonCode: code, text: presentDurableTaskStatus({ id: root.id, state: root.state, escalationReason: root.escalationReason, recoveryReason: root.recoveryReason }).reason });
  }
  for (const s of steps) {
    if (!NEEDS_OPERATOR.has(s.state)) continue;
    const code = reasonOf(s);
    reasons.push({ taskId: String(s.taskId), stepId: s.stepId, state: s.state, reasonCode: code, text: presentDurableTaskStatus({ id: s.taskId, state: s.state, escalationReason: s.escalationReason, recoveryReason: s.recoveryReason }).reason });
  }
  if (i.control && i.control.halted) reasons.push({ taskId: String(root.id), stepId: null, state: 'halted', reasonCode: 'objective_halted', text: i.control.reason || 'an operator halted this objective' });
  if (deadline.passed && root.state !== 'completed') reasons.push({ taskId: String(root.id), stepId: null, state: root.state, reasonCode: 'objective_deadline_passed', text: 'the objective passed its deadline' });
  if (inconsistent) reasons.push({ taskId: String(root.id), stepId: null, state: root.state, reasonCode: allStepsVerified ? 'root_completed_without_canonical_verifier' : 'root_completed_over_unverified_steps', text: 'the root is marked completed but not every step is verified; it is not reported as achieved' });

  let sentence;
  if (achieved) sentence = 'Objective achieved: every step is independently verified by recorded evidence.';
  else if (inconsistent) sentence = 'Objective is NOT confirmed: the root reads completed but its steps are not all verified.';
  else if (['failed', 'cancelled'].includes(root.state)) sentence = `Objective ${root.state}. Nothing is in doubt.`;
  else if (reasons.length) sentence = `Objective needs an operator: ${reasons[0].text || reasons[0].reasonCode}.`;
  else sentence = 'Objective in progress. Not achieved yet.';

  return {
    kind: 'max_objective_status',
    rootTaskId: String(root.id),
    state: root.state,
    achieved,
    sentence,
    rootView: rootView ? { label: rootView.label, needsOperator: rootView.needsOperator } : null,
    planRevision: 1 + Math.max(0, Number(i.corrections) || 0),
    steps: counts,
    stepStates: steps.map((s) => ({ taskId: String(s.taskId), stepId: s.stepId, role: s.role, state: s.state })),
    predicates: { verified: verifiedPredicates, unverified: unverifiedPredicates, unknown: unknownPredicates, evidence: predicateEvidence },
    budget,
    deadline,
    halted: !!(i.control && i.control.halted),
    intervention: reasons.length ? { required: true, reasons } : { required: false, reasons: [] },
  };
}

module.exports = { projectObjectiveStatus, fmtMicro: fmt };
