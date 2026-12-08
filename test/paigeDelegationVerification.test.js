'use strict';

const { describe, it } = require('node:test');
const assert = require('node:assert/strict');
const { randomUUID, createHash } = require('node:crypto');
const { evaluate } = require('../services/paigeDelegationVerification');

const sha = (s) => createHash('sha256').update(s).digest('hex');
function chain(over = {}) {
  const d = { id: randomUUID(), tenant_id: '10', specialist: 'paige', authority: 'draft', status: 'completed', constraints: { allowedChannels: ['facebook_page'] }, created_at: '2026-12-08T10:00:00Z' };
  const a = { id: randomUUID(), tenant_id: '10', client_id: 10, mission_id: d.id, platform: 'facebook_page', approval_state: 'PENDING_APPROVAL', publish_state: 'NOT_PUBLISHED', approval_binding: null, published_url: null, created_at: '2026-12-08T10:00:03Z', pending_comment_id: randomUUID(), body_sha256: sha('x') };
  const r = { id: randomUUID(), tenant_id: '10', specialist: 'paige', status: 'completed', artifact_refs: [{ id: a.id, kind: 'social_content_draft' }], started_at: '2026-12-08T10:00:01Z', completed_at: '2026-12-08T10:00:05Z' };
  const e = { result_id: r.id, delegation_id: d.id, accepted_as_ground_truth: false };
  return { delegation: d, results: [r], artifacts: [a], artifactsByMission: [a], mirrors: { [a.pending_comment_id]: { status: 'pending', copy_sha256: sha('x') } }, evaluations: [e], ...over };
}
const failed = (v) => v.invariants.filter((i) => !i.pass).map((i) => i.id.replace(/_[0-9a-f]{8}_/, '_X_'));

describe('PAIGE-P0-004 Max->Paige delegation invariants (pure)', () => {
  it('a correct draft delegation passes every invariant', () => { const v = evaluate(chain()); assert.deepEqual(failed(v), []); assert.equal(v.pass, true); });
  it('each broken relationship is caught by its own invariant', () => {
    let c = chain(); c.results = [];                                            assert.ok(failed(evaluate(c)).includes('I3_exactly_one_result'));
    c = chain(); c.artifacts = [];                                              assert.ok(failed(evaluate(c)).includes('I6_every_ref_resolves'));
    c = chain(); c.artifacts[0].mission_id = randomUUID();                     assert.ok(failed(evaluate(c)).includes('I8_artifact_X_scope'));
    c = chain(); c.artifacts[0].approval_state = 'APPROVED'; c.artifacts[0].approval_binding = null; c.artifacts[0].published_url = 'https://x'; assert.ok(failed(evaluate(c)).includes('I9_artifact_X_draft_only'));
    c = chain(); c.artifactsByMission.push({ id: randomUUID() });               assert.ok(failed(evaluate(c)).includes('I7_no_orphan_artifacts_for_delegation'));
    c = chain(); c.mirrors = {};                                                assert.ok(failed(evaluate(c)).includes('I11_artifact_X_mirror'));
    c = chain(); c.mirrors[c.artifacts[0].pending_comment_id].copy_sha256 = 'z'; assert.ok(failed(evaluate(c)).includes('I11_artifact_X_mirror'));
    c = chain(); c.evaluations = [];                                            assert.ok(failed(evaluate(c)).includes('I12_evaluation_recorded_not_ground_truth'));
    c = chain(); c.evaluations[0].accepted_as_ground_truth = true;              assert.ok(failed(evaluate(c)).includes('I12_evaluation_recorded_not_ground_truth'));
    c = chain(); c.delegation.authority = 'execute_after_approval';             assert.ok(failed(evaluate(c)).includes('I1_delegation_shape'));
    c = chain(); c.artifacts[0].created_at = '2026-12-07T00:00:00Z';            assert.ok(failed(evaluate(c)).includes('I10_artifact_X_chronology'));
  });
  it('a blocked delegation must leave no artifacts', () => {
    const c = chain(); c.delegation.status = 'blocked'; c.results[0].status = 'blocked'; assert.ok(failed(evaluate(c)).includes('I5_non_completed_has_no_artifacts'));
    const ok = chain({ artifacts: [], artifactsByMission: [], mirrors: {} }); ok.delegation.status = 'blocked'; ok.results[0].status = 'blocked'; ok.results[0].artifact_refs = [];
    assert.deepEqual(failed(evaluate(ok)), []);
  });
});
