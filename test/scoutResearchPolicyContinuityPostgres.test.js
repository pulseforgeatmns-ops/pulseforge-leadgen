'use strict';
const test = require('node:test'), assert = require('node:assert/strict');
const { startResearchOnlyHarness, ENV } = require('./helpers/scoutResearchOnlyFixture');
const { releaseNextResearchCycle } = require('./helpers/releaseResearchCycle');

test('approved research policy survives deployment changes; claims and releases keep their guards', { timeout: 120000 }, async t => {
  const h = await startResearchOnlyHarness(); t.after(() => h.close());
  const grants = require('../services/scoutResearchOnlyGrant');
  const missions = require('../services/scoutResearchMission');
  const missionPreview = await missions.previewResearchMission(h.pool, { approvalRef: 'synthetic-policy-mission' }, h.actor);
  const mission = await missions.installResearchMission(h.pool, { approvalRef: 'synthetic-policy-mission',
    mission: missionPreview.mission, missionHash: missionPreview.missionHash }, h.actor);
  const preview = await grants.previewResearchOnlyGrant(h.pool, { approvalRef: 'synthetic-policy-grant',
    researchMissionId: mission.missionId, expiresAt: new Date(Date.now() + 86400000).toISOString(),
    statement: 'Synthetic approval of the current research authorization policy.' }, h.actor);
  assert.deepEqual(preview.blockers, []);
  assert.equal(preview.manifest.authorizationPolicyVersion, grants.RESEARCH_AUTHORIZATION_POLICY_VERSION);
  assert.equal(preview.manifest.expectedRevision, undefined);
  const installed = await grants.installResearchOnlyGrant(h.pool, { manifest: preview.manifest, manifestHash: preview.manifestHash }, h.actor);
  const changedEnv = { ...ENV, RAILWAY_GIT_COMMIT_SHA: 'c'.repeat(40) };
  assert.deepEqual(await grants.validateOpenGrantBindings(h.pool, { env: changedEnv }), {
    ok: true, grantId: installed.grantId, researchMissionId: mission.missionId, programId: preview.manifest.programId });
  const source = (await h.pool.query("SELECT id,objective,target_segment,payload FROM acquisition_missions WHERE tenant_id='10' AND id=$1", [preview.manifest.missionId])).rows[0];
  const program = (await h.pool.query('SELECT * FROM acquisition_outbound_programs WHERE id=$1', [preview.manifest.programId])).rows[0];
  const first = await grants.claimResearchCycle(h.pool, { program, source, cycleId: 'synthetic-policy-first', env: changedEnv });
  assert.equal(first.cycleNumber, 1);
  await grants.finishResearchCycle(h.pool, first, { completed: true, result: { status: 'completed' } });
  await assert.rejects(grants.claimResearchCycle(h.pool, { program, source, cycleId: 'synthetic-policy-unreleased', env: changedEnv }),
    { code: 'research_only_awaiting_cycle_release' });
  const release = await releaseNextResearchCycle(h.pool, h.actor, installed.grantId, 'synthetic-policy-release-two');
  assert.equal(release.releasedCycles, 2);
  const second = await grants.claimResearchCycle(h.pool, { program, source, cycleId: 'synthetic-policy-second', env: changedEnv });
  assert.equal(second.cycleNumber, 2);
  await grants.finishResearchCycle(h.pool, second, { completed: true, result: { status: 'completed' } });
  const receipt = await grants.inspectResearchOnlyGrant(h.pool, installed.grantId, { env: changedEnv });
  assert.equal(receipt.cyclesConsumed, 2);
  assert.equal(receipt.releasedCycles, 2);
  assert.equal(receipt.authorizationPolicyVersion, grants.RESEARCH_AUTHORIZATION_POLICY_VERSION);
  assert.equal(receipt.hold, null);
  assert.equal((await h.pool.query('SELECT count(*)::int AS n FROM scout_research_google_spend WHERE grant_id=$1', [installed.grantId])).rows[0].n, 0);
});
