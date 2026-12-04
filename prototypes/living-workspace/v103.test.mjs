import test from 'node:test';
import assert from 'node:assert/strict';
import { fixtures } from './fixtures.mjs';
import { deriveBusinessDecision } from './decision-model.mjs';
import { createWorkspace } from './store.mjs';

const business = fixtures.harbor.records.find(record => record.id === 'harbor-acquisition-1');
const objective = fixtures.harbor.records.find(record => record.id === 'harbor-objective-1');
const send = (store, type, fields = {}) => store.dispatch({ ...store.scope(), source: 'human', type, ...fields });

const proposal = ({ status = 'approved', execution = 'completed', verification = 'verified', satisfied = true, authorization = 'approved' } = {}) => ({
  status, authorizationStatus: authorization, execution: { status: execution, result: { summary: 'Mara Venn is the likely marketing decision owner.', evidence: [], gaps: satisfied ? ['Direct confirmation remains unavailable.'] : ['Named decision-maker remains unknown.'] } },
  verification: { status: verification, qualificationRequirementSatisfied: satisfied, evidenceVerified: satisfied },
});

test('decision semantics keep assessment, evidence, readiness, and authorization independent', () => {
  const decision = deriveBusinessDecision(business, { proposal: proposal() });
  assert.equal(decision.potential.score, 96.9);
  assert.equal(decision.evidenceConfidence.score, 100);
  assert.equal(decision.contactIntelligence.score, 85);
  assert.equal(decision.operationalReadiness.ready, false);
  assert.equal(decision.operationalReadiness.label, 'Not ready for outreach');
  assert.equal(decision.authorization.label, 'Approved for this research only');
  assert.match(decision.authorization.detail, /No outreach is authorized/);
  assert.equal(decision.gates.find(gate => gate.id === 'decision-owner').satisfied, true);
  assert.equal(decision.gates.find(gate => gate.id === 'direct-contact').satisfied, false);
  assert.equal(decision.gates.find(gate => gate.id === 'qualification').satisfied, false);
});

test('recommendation follows unresearched, pending, verified, insufficient, rejected, failed, and interrupted states', () => {
  const cases = [
    [null, 'Research needed', /investigate the missing decision path/i],
    [{ proposal: proposal({ status: 'proposed', execution: 'not_started', verification: 'unverified', satisfied: false, authorization: 'pending' }) }, 'Waiting for your approval', /review the exact research scope/i],
    [{ proposal: proposal() }, 'Ready for your review', /decide whether to qualify/i],
    [{ proposal: proposal({ verification: 'verification_failed', satisfied: false }) }, 'More information needed', /evidence gaps/i],
    [{ proposal: proposal({ status: 'rejected', execution: 'not_started', verification: 'unverified', satisfied: false, authorization: 'rejected' }) }, 'Research not approved', /rejected scope/i],
    [{ proposal: proposal({ execution: 'failed', verification: 'unverified', satisfied: false }) }, 'More information needed', /what happened/i],
    [{ proposal: proposal({ execution: 'interrupted', verification: 'unverified', satisfied: false }) }, 'More information needed', /what happened/i],
  ];
  for (const [workflow, stage, recommendation] of cases) { const value = deriveBusinessDecision(business, workflow); assert.equal(value.stage, stage); assert.match(value.recommendation, recommendation); }
});

test('stale approval rejection leaves the current proposal awaiting exact authorization', () => {
  const store = createWorkspace(fixtures); send(store, 'select_entity', { recordId: objective.id }); send(store, 'prepare_objective_action', { recordId: objective.id, objectiveId: objective.id });
  const old = structuredClone(store.getState().objectiveWorkflows[objective.id].proposal);
  send(store, 'configure_objective_diagnostic', { recordId: objective.id, objectiveId: objective.id, proposalId: old.id, proposalRevision: old.revision, scenario: 'insufficient', pauseAt: null });
  assert.equal(send(store, 'decide_objective_proposal', { recordId: objective.id, objectiveId: objective.id, proposalId: old.id, proposalRevision: old.revision, decision: 'approved' }), false);
  const current = store.getState().objectiveWorkflows[objective.id];
  assert.equal(current.proposal.status, 'proposed'); assert.equal(current.proposal.execution.attempts.length, 0);
  assert.equal(deriveBusinessDecision(business, current).authorization.label, 'Awaiting your approval');
});
