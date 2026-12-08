'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const P = require('..');

test('every operation contract is bounded, names its output contract, and authorizes no production spend', () => {
  assert.deepEqual(Object.keys(P.OPERATIONS).sort(), ['scout_evidence_reader', 'scout_research_investigator', 'scout_research_planner', 'scout_research_reflector']);
  for (const [name, o] of Object.entries(P.OPERATIONS)) {
    assert.equal(o.productionAuthorized, false, name);
    assert.ok(o.maxCallsPerCycle >= 1 && o.maxOutputTokens > 0 && o.maxInputChars > 0 && o.outputContract, name);
    assert.ok(Object.isFrozen(o));
  }
});

test('budget: nothing is authorized by default, so every operation is refused', async () => {
  const b = P.createMissionResearchBudget({ missionId: 'm1', ceilingUsd: 5 });
  for (const operation of Object.keys(P.OPERATIONS)) {
    await assert.rejects(b.reserve({ operation, estimatedUsd: 0.01 }), { code: 'operation_not_authorized' });
  }
  assert.equal(b.snapshot().committedUsd, 0);
});

test('budget: one mission-bound aggregate ceiling across all operations, per-cycle call caps, unknown and foreign requests refused', async () => {
  const all = new Set(Object.keys(P.OPERATIONS));
  const b = P.createMissionResearchBudget({ missionId: 'm1', ceilingUsd: 0.5, authorizedOperations: all });
  await assert.rejects(b.reserve({ operation: 'scout_anything_else', estimatedUsd: 0.01 }), { code: 'operation_unknown' });
  await assert.rejects(b.reserve({ operation: 'scout_research_planner', estimatedUsd: 0.01, missionId: 'm2' }), { code: 'mission_mismatch' });
  await assert.rejects(b.reserve({ operation: 'scout_research_planner', estimatedUsd: NaN }), { code: 'unpriced_request' });
  const r1 = await b.reserve({ operation: 'scout_research_planner', estimatedUsd: 0.3 });
  await assert.rejects(b.reserve({ operation: 'scout_evidence_reader', estimatedUsd: 0.3 }), { code: 'mission_aggregate_ceiling' }, 'shared across operations, not per-operation allowances');
  await b.settle(r1, { status: 'ok', estimatedUsd: 0.1 });
  const r2 = await b.reserve({ operation: 'scout_evidence_reader', estimatedUsd: 0.3 });
  await b.settle(r2, { status: 'uncertain' });
  assert.equal(b.snapshot().committedUsd, 0.4, 'a failed call keeps its full reservation');
  b.startCycle();
  for (let i = 0; i < P.OPERATIONS.scout_research_reflector.maxCallsPerCycle; i += 1) await b.settle(await b.reserve({ operation: 'scout_research_reflector', estimatedUsd: 0 }), { status: 'ok', estimatedUsd: 0 });
  await assert.rejects(b.reserve({ operation: 'scout_research_reflector', estimatedUsd: 0 }), { code: 'per_cycle_call_cap' });
});

test('the planning loop draws from the shared budget and blocks, with no spend, when the operation is not authorized', async () => {
  const b = P.createMissionResearchBudget({ missionId: 'm1', ceilingUsd: 5 });
  let proposed = 0;
  const r = await P.runPlanningCycle({
    reserve: (meta) => b.reserve({ ...meta, estimatedUsd: 0.05, missionId: 'm1' }),
    propose: async () => { proposed += 1; return {}; },
    mission: { missionId: 'm1', targetingHash: 'h', categories: new Set(), cities: new Set(), serpQueries: 1, excludedPatterns: [], observationIds: new Set() },
  });
  assert.deepEqual([r.state, r.blocked.reasonCode, proposed, b.snapshot().committedUsd], ['blocked', 'planner_budget_refused', 0, 0]);
});

// ── confirmation policy ──
const ev = (name, role, extra = {}) => ({ name, role, ...extra });
const mk = (e, { uncertainties = [], contradictions = [], city = 'Bedford', date = '2026-11-18' } = {}) => ({
  reading: { events: [{ uncertainties: uncertainties.map((kind) => ({ kind })), contradictions }] },
  verification: { events: [{ status: 'verified', claim: { organizationName: e.name, city, eventDate: date, role: e.role } }] },
});
const PAGE = 'Harbor Pediatrics opened its new practice in Bedford on November 18, 2026 in a building the landlord leases to the practice.';
const harbor = ev('Harbor Pediatrics', 'tenant_or_occupant');

test('confirmation: agreeing independent readings that pass verification and show no material ambiguity are confirmed, never admission-eligible', () => {
  const v = P.decideConfirmation({ primary: mk(harbor), secondary: mk(harbor), pageText: PAGE });
  assert.deepEqual([v.verdict, v.admissionEligible], ['confirmed', false]);
});

test('confirmation: disagreement is investigated; a missing event in one reading is investigated', () => {
  assert.equal(P.decideConfirmation({ primary: mk(harbor), secondary: mk(harbor, { date: '2026-11-19' }), pageText: PAGE }).verdict, 'investigate');
  const none = { reading: { events: [] }, verification: { events: [] } };
  assert.equal(P.decideConfirmation({ primary: mk(harbor), secondary: none, pageText: PAGE }).verdict, 'investigate');
});

test('confirmation: model agreement alone is insufficient under ownership ambiguity, contradiction or purchasing uncertainty', () => {
  const own = P.decideConfirmation({ primary: mk(harbor, { uncertainties: ['actor_role'] }), secondary: mk(harbor), pageText: PAGE });
  assert.deepEqual([own.verdict, own.requires, own.unresolved], ['escalate', 'stronger_independent_verification', ['ownership_ambiguity']]);
  const swap = P.decideConfirmation({ primary: mk(harbor), secondary: mk(ev('Granite Ridge Realty', 'facility_owner_or_operator')), pageText: PAGE });
  assert.equal(swap.verdict, 'escalate');
  const contra = P.decideConfirmation({ primary: mk(harbor, { contradictions: ['two dates'] }), secondary: mk(harbor), pageText: PAGE });
  assert.deepEqual(contra.unresolved, ['contradictory_evidence']);
  const cleaning = 'Cedar Hill Dental opened in Bedford on November 18, 2026. The landlord provides janitorial and common-area services to every tenant.';
  const pr = P.decideConfirmation({ primary: mk(harbor), secondary: mk(harbor), pageText: cleaning });
  assert.deepEqual([pr.verdict, pr.unresolved], ['escalate', ['purchasing_responsibility']]);
});

test('confirmation: stronger verification can settle ownership only; contradiction and purchasing facts need evidence, else investigate or hold', () => {
  const ambiguous = { primary: mk(harbor, { uncertainties: ['actor_role'] }), secondary: mk(harbor), pageText: PAGE };
  assert.equal(P.decideConfirmation({ ...ambiguous, stronger: { available: true, ...mk(harbor) } }).verdict, 'confirmed');
  assert.equal(P.decideConfirmation({ ...ambiguous, stronger: { available: true, ...mk(ev('Granite Ridge Realty', 'facility_owner_or_operator')) } }).verdict, 'hold');
  assert.equal(P.decideConfirmation({ ...ambiguous, stronger: { available: false } }).verdict, 'hold');
  const cleaning = 'Cedar Hill Dental opened in Bedford on November 18, 2026. The landlord provides janitorial and common-area services to every tenant.';
  const both = { primary: mk(harbor), secondary: mk(harbor), pageText: cleaning, stronger: { available: true, ...mk(harbor) } };
  assert.equal(P.decideConfirmation(both).verdict, 'investigate', 'a stronger model cannot invent purchasing responsibility');
  assert.equal(P.decideConfirmation({ ...both, resolutions: { purchasing_responsibility: { quote: 'a quote not on the page' } } }).verdict, 'investigate');
  const resolved = P.decideConfirmation({ ...both, resolutions: { purchasing_responsibility: { quote: 'The landlord provides janitorial and common-area services to every tenant.' } } });
  assert.equal(resolved.verdict, 'confirmed');
  assert.equal(resolved.admissionEligible, false);
});

// ── staged acceptance ──
test('staged acceptance: stages are ordered, evidence-gated, and confidence is required only for broader authority', () => {
  assert.deepEqual(P.STAGES, ['offline_evaluation', 'held_out_evaluation', 'bounded_production_pilot', 'sustained_performance', 'broader_authority']);
  assert.equal(P.canAdvance('held_out_evaluation', { held_out_corpus_passed: true }, ['offline_evaluation']).ok, true);
  assert.deepEqual(P.canAdvance('held_out_evaluation', { held_out_corpus_passed: true }, []).missing, ['stage:offline_evaluation']);
  const pilot = P.canAdvance('bounded_production_pilot', { pilot_scope_and_ceiling_recorded: true, governance_violations_zero: true }, P.STAGES.slice(0, 2));
  assert.deepEqual([pilot.ok, pilot.confidenceRequired], [true, false], 'no statistical confidence is demanded of a bounded pilot');
  const broad = P.canAdvance('broader_authority', { sustained_window_recorded: true, governance_violations_zero: true }, P.STAGES.slice(0, 4));
  assert.deepEqual([broad.ok, broad.missing, broad.confidenceRequired], [false, ['lift_confidence_interval_excludes_zero'], true]);
});

test('staged acceptance: underperformance is diagnosed by dimension, an integrity breach holds the stage, nothing recommends abandonment', () => {
  const base = { qualified_candidates_per_dollar: 1, commercial_relevance: 0.5, evidence_integrity: 1, adaptability: 0.4, objective_fulfillment: 0.5 };
  const weak = P.diagnoseUnderperformance({ ...base, qualified_candidates_per_dollar: 0.8, adaptability: null }, base);
  assert.deepEqual(weak.findings.map((f) => `${f.dimension}:${f.status}`), ['qualified_candidates_per_dollar:below_baseline', 'adaptability:not_measured']);
  assert.equal(weak.recommendation, 'diagnose_before_advancing');
  assert.equal(P.diagnoseUnderperformance({ ...base, evidence_integrity: 0.98 }, base).recommendation, 'hold_stage_and_review_integrity');
  assert.equal(P.diagnoseUnderperformance(base, base).recommendation, 'eligible_to_continue');
  for (const r of ['abandon', 'retire']) assert.ok(!JSON.stringify(P.diagnoseUnderperformance({ ...base, qualified_candidates_per_dollar: 0 }, base)).includes(r));
});
