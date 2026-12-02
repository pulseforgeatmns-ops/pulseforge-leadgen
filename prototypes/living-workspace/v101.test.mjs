import test from 'node:test';
import assert from 'node:assert/strict';
import { fixtures } from './fixtures.mjs';
import { businessAssessment, calculateScorecard } from './scoring.mjs';

const northgate = fixtures.harbor.records.find(record => record.id === 'harbor-acquisition-1');

test('operator assessment is evidence-grounded and keeps potential separate from contact readiness', () => {
  const assessment = businessAssessment(northgate);
  const score = calculateScorecard(northgate);
  assert.match(assessment.interesting, new RegExp(`${score.attractiveness}/100 opportunity potential`));
  assert.match(assessment.interesting, /not a qualification or conversion prediction/i);
  assert.ok(assessment.confirmed.includes('No outreach has been recorded or authorized.'));
  assert.ok(assessment.uncertain.includes('The marketing decision-maker is not established.'));
  assert.match(assessment.next, /bounded research proposal.*does not contact/i);
  assert.equal(score.contactReadiness, 15);
});

test('verified evidence updates the summary without inventing missing contact details', () => {
  const workflow = { proposal: { verification: { qualificationRequirementSatisfied: true }, execution: { result: { evidence: [] } } } };
  const assessment = businessAssessment(northgate, workflow);
  assert.ok(assessment.confirmed.includes('The fixture evidence supports a named marketing decision owner.'));
  assert.ok(assessment.uncertain.includes('Direct email and phone are still missing.'));
  assert.match(assessment.next, /not ready for outreach/i);
});
