import test from 'node:test';
import assert from 'node:assert/strict';
import { fixtures } from './fixtures.mjs';
import { calculateScorecard, scoreExplanation } from './scoring.mjs';
import { createWorkspace } from './store.mjs';
import { planMaxTurn } from './max-sim.mjs';

const northgate = fixtures.harbor.records.find(record => record.id === 'harbor-acquisition-1');
const verifiedWorkflow = { proposal: { execution: { result: { summary: 'Mara Venn is identified as the fictional co-owner responsible for local marketing decisions.', evidence: [
  { id: 'result-1', text: 'Mara Venn named co-owner and marketing lead.', source: 'Community awards page (fixture)', observed: '2026-12-01', confidence: 'high', verification: 'verified' },
  { id: 'result-2', text: 'Mara Venn listed as promotions owner.', source: 'Local registry profile (fixture)', observed: '2026-12-01', confidence: 'medium', verification: 'verified' },
] } }, verification: { qualificationRequirementSatisfied: true, evidenceVerified: true } } };

test('scorecard is reproducible from explicit criteria and configurable weights', () => {
  const score = calculateScorecard(northgate);
  assert.equal(Object.values(score.weights).reduce((sum, value) => sum + value, 0), 1);
  assert.equal(score.overall, 83.1); assert.equal(score.attractiveness, 92.4); assert.equal(score.contactReadiness, 15);
  assert.deepEqual(score.factors.map(factor => [factor.id, factor.score, factor.contribution]), [
    ['businessFit', 100, 28], ['buyingUrgency', 100, 22], ['outsourcingLikelihood', 85, 15.3], ['contactReadiness', 15, 1.8], ['evidenceStrength', 80, 16],
  ]);
  assert.match(scoreExplanation(score)[0], /Business fit: 100\/100.*28 weighted points.*28% weight/);
  const invalid = structuredClone(northgate); invalid.businessProfile.scorecard.weights.businessFit = .5;
  assert.throws(() => calculateScorecard(invalid), /weights must sum to 1/);
});

test('verified objective evidence changes only evidence-backed score criteria', () => {
  const score = calculateScorecard(northgate, verifiedWorkflow);
  assert.equal(score.overall, 95.5); assert.equal(score.delta, 12.4); assert.equal(score.contactReadiness, 85);
  assert.deepEqual(score.changes.map(change => change.criterion), ['Decision owner identified', 'Decision role supported by evidence', 'Decision-maker evidence verified']);
  const readiness = score.factors.find(factor => factor.id === 'contactReadiness');
  assert.equal(readiness.criteria.find(item => item.id === 'direct-channel').met, false);
  assert.equal(readiness.criteria.find(item => item.id === 'named-owner').evidence.length, 2);
});

test('profile preserves missing contacts, evidence provenance and attractiveness/readiness distinction', () => {
  const profile = northgate.businessProfile, contact = profile.contacts[0], score = calculateScorecard(northgate);
  assert.equal(contact.name, null); assert.equal(contact.email, null); assert.equal(contact.phone, null); assert.equal(contact.status, 'missing');
  assert.ok(profile.scoreEvidence.every(item => item.source && item.observed && item.confidence));
  assert.ok(score.attractiveness > score.contactReadiness + 70);
  const friction = score.factors.find(factor => factor.id === 'buyingUrgency').criteria.find(item => item.id === 'ordering-friction');
  assert.equal(friction.evidence[0].verification, 'assumption');
});

test('Max answers business questions from fixture context and admits unavailable information', () => {
  const store = createWorkspace(fixtures); store.dispatch({ ...store.scope(), source: 'human', type: 'select_entity', recordId: northgate.id });
  let state = store.getState();
  assert.match(planMaxTurn('Why is this prospect promising?', state, fixtures.harbor).report(state, true).text, /92.4\/100 opportunity potential.*Contact intelligence is 15\/100.*not ready for outreach.*No outreach is authorized/i);
  assert.match(planMaxTurn('What do we know about the decision-maker?', state, fixtures.harbor).report(state, true).text, /Mara Venn.*no direct email or phone is verified/i);
  state.objectiveWorkflows['harbor-objective-1'] = verifiedWorkflow;
  assert.match(planMaxTurn('What do we know about the decision-maker?', state, fixtures.harbor).report(state, true).text, /Mara Venn.*no direct email or phone/i);
  assert.match(planMaxTurn('Why did this score change?', state, fixtures.harbor).report(state, true).text, /increased 12.4 points.*83.1 to 95.5/i);
});
