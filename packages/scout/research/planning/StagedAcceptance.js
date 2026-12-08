'use strict';

/**
 * Staged acceptance for the intelligence-driven research loop (executive decision).
 *
 *   offline_evaluation -> held_out_evaluation -> bounded_production_pilot
 *     -> sustained_performance -> broader_authority
 *
 * Each stage needs its own evidence and the one before it. Statistical confidence is
 * required for `broader_authority` only; a bounded pilot is judged on integrity, bounds
 * and diagnosis. Underperformance is DIAGNOSED (which dimension, which likely cause);
 * it does not by itself retire intelligence-driven research. The evaluator advises; it
 * grants no authority and enables nothing.
 */

const STAGES = Object.freeze(['offline_evaluation', 'held_out_evaluation', 'bounded_production_pilot', 'sustained_performance', 'broader_authority']);

// Measured side by side; qualified candidates per dollar is one of five, not the only one.
const DIMENSIONS = Object.freeze({
  qualified_candidates_per_dollar: { floor: null },
  commercial_relevance: { floor: null },
  evidence_integrity: { floor: 1 },       // no unverified admission, no governance violation: absolute
  adaptability: { floor: null },
  objective_fulfillment: { floor: null },
});

const REQUIRES = Object.freeze({
  offline_evaluation: { evidence: ['acceptance_gates_passed'], confidence: false },
  held_out_evaluation: { evidence: ['held_out_corpus_passed'], confidence: false },
  bounded_production_pilot: { evidence: ['pilot_scope_and_ceiling_recorded', 'governance_violations_zero'], confidence: false },
  sustained_performance: { evidence: ['sustained_window_recorded', 'governance_violations_zero'], confidence: false },
  broader_authority: { evidence: ['sustained_window_recorded', 'governance_violations_zero', 'lift_confidence_interval_excludes_zero'], confidence: true },
});

function canAdvance(current, evidence = {}, completed = []) {
  const idx = STAGES.indexOf(current);
  if (idx < 0) return { ok: false, missing: ['unknown_stage'] };
  const prior = STAGES.slice(0, idx);
  const missing = [
    ...prior.filter((s) => !completed.includes(s)).map((s) => `stage:${s}`),
    ...REQUIRES[current].evidence.filter((e) => evidence[e] !== true),
  ];
  return { ok: missing.length === 0, missing, confidenceRequired: REQUIRES[current].confidence };
}

const CAUSES = Object.freeze({
  qualified_candidates_per_dollar: 'search yield or query wording; inspect funnel dispositions and plan intents',
  commercial_relevance: 'targeting or buyer-model mismatch; review qualified candidates with the operator',
  evidence_integrity: 'verifier or confirmation gap; stop and review before anything else',
  adaptability: 'reflection not changing strategy, or memory not reaching the planner',
  objective_fulfillment: 'plan coverage against the mission objective; inspect abstentions and deficits',
});

/** metrics: { [dimension]: number | null } on a 0..1-or-ratio scale agreed per pilot; baseline: same keys. */
function diagnoseUnderperformance(metrics, baseline) {
  const findings = [];
  for (const dim of Object.keys(DIMENSIONS)) {
    const m = metrics[dim]; const b = baseline ? baseline[dim] : null;
    if (m == null) { findings.push({ dimension: dim, status: 'not_measured', likelyCause: 'instrument this dimension before judging' }); continue; }
    if (DIMENSIONS[dim].floor != null && m < DIMENSIONS[dim].floor) findings.push({ dimension: dim, status: 'below_floor', likelyCause: CAUSES[dim] });
    else if (b != null && m < b) findings.push({ dimension: dim, status: 'below_baseline', likelyCause: CAUSES[dim] });
  }
  // The recommendation is never "abandon": it is to diagnose, bound or hold the stage.
  return {
    findings,
    integrityBreach: findings.some((f) => f.dimension === 'evidence_integrity' && f.status === 'below_floor'),
    recommendation: findings.some((f) => f.dimension === 'evidence_integrity' && f.status === 'below_floor') ? 'hold_stage_and_review_integrity' : findings.length ? 'diagnose_before_advancing' : 'eligible_to_continue',
  };
}

module.exports = { STAGES, DIMENSIONS, REQUIRES, canAdvance, diagnoseUnderperformance };
