'use strict';

const { describe, it, before, after } = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const { execFileSync, spawnSync } = require('node:child_process');
const { Pool } = require('pg');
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

const url = process.env.PAIGE_PROVENANCE_TEST_DATABASE_URL;
(url ? describe : describe.skip)('PAIGE-P0-004 delegation script on disposable PostgreSQL', () => {
  let pool; let d;
  before(async () => {
    pool = new Pool({ connectionString: url });
    await pool.query('DROP TABLE IF EXISTS specialist_evaluations, specialist_results, specialist_delegations, paige_social_content_artifacts, pending_comments CASCADE');
    await pool.query(fs.readFileSync(path.join(__dirname, '..', 'migrations/2026-08-16-specialist-delegation.sql'), 'utf8'));
    await pool.query(fs.readFileSync(path.join(__dirname, '..', 'migrations/2026-12-09-paige-social-artifacts-canonical-schema.sql'), 'utf8'));
    await pool.query(`CREATE TABLE pending_comments (id UUID PRIMARY KEY DEFAULT gen_random_uuid(), comment TEXT, post_content TEXT, channel TEXT, status TEXT DEFAULT 'pending', client_id INT)`);
    d = randomUUID(); const a = randomUUID(); const m = randomUUID(); const r = randomUUID();
    await pool.query(`INSERT INTO specialist_delegations (id, tenant_id, specialist, capability, objective, reason, authority, status, constraints, created_at) VALUES ($1,'10','paige','social_content','o','r','draft','completed','{"allowedChannels":["facebook_page"]}', NOW() - interval '10 seconds')`, [d]);
    await pool.query(`INSERT INTO pending_comments (id, comment, channel, client_id) VALUES ($1,'SECRET-COPY-BODY-NEVER-PRINTED-123','facebook_page',10)`, [m]);
    await pool.query(`INSERT INTO paige_social_content_artifacts (id, tenant_id, client_id, platform, label, body, mission_id, pending_comment_id) VALUES ($1,'10',10,'facebook_page','l','SECRET-COPY-BODY-NEVER-PRINTED-123',$2,$3)`, [a, d, m]);
    await pool.query(`INSERT INTO specialist_results (id, delegation_id, tenant_id, specialist, capability, status, artifact_refs, started_at, completed_at) VALUES ($1,$2,'10','paige','social_content','completed',$3, NOW() - interval '8 seconds', NOW())`, [r, d, JSON.stringify([{ id: a, kind: 'social_content_draft' }])]);
    await pool.query(`INSERT INTO specialist_evaluations (tenant_id, delegation_id, result_id, objective_satisfied, explanation) VALUES ('10',$1,$2,true,'ok')`, [d, r]);
  });
  after(async () => { await pool.end(); });
  const run = (args) => spawnSync('node', [path.join(__dirname, '..', 'scripts/paige-p0-004/delegationVerification.cjs'), ...args], { env: { ...process.env, DATABASE_URL: url, DATABASE_SSL: 'false' }, encoding: 'utf8' });
  it('passes on a correct persisted chain without printing copy', () => {
    const r = run(['--delegation', d]); assert.equal(r.status, 0, r.stderr + r.stdout); assert.ok(!r.stdout.includes('SECRET-COPY')); assert.equal(JSON.parse(r.stdout).allPass, true);
  });
  it('fails (exit 1) once a relationship is broken', async () => {
    await pool.query(`UPDATE pending_comments SET comment = 'changed after the fact'`);
    const r = run(['--delegation', d]); assert.equal(r.status, 1); assert.ok(JSON.parse(r.stdout).reports[0].invariants.some((i) => /I11/.test(i.id) && !i.pass));
  });
});
