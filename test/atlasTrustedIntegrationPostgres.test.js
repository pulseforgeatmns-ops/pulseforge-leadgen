'use strict';

const { test, before, after } = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const { randomUUID } = require('node:crypto');
const { execFileSync } = require('node:child_process');
const { Pool } = require('pg');
const { startDisposablePostgres } = require('./helpers/disposablePostgres');
const { createAtlasTrustedIntegration } = require('../services/atlasTrustedIntegration');

const root = path.join(__dirname, '..');
let server, admin, ordinary, decision, integration;
let sequence = 0;
const grant = new Set(['artifact.read', 'audit.read', 'approval.decide']);
const fixtureActor = { id: 42, role: 'client', client_id: 10 };
const actorRequest = { user: fixtureActor, session: { user: fixtureActor, active_client_id: 11 },
  tenantId: '10', missionId: 'mission_stage_b' };
function input(overrides = {}) {
  const id = `stage_b_${++sequence}`;
  return { physicalId: id, logicalId: id, artifactType: 'atlas.evidence', version: 1,
    createdAt: '2026-12-15T00:00:00.000Z', responsibleActor: 'atlas',
    payload: { claim: 'offline fixture' }, ...overrides };
}
async function start() {
  try { return await startDisposablePostgres('atlas-stage-b-'); }
  catch (error) {
    if (!/initdb and pg_ctl are required/.test(error.message)) throw error;
    const name = `atlas-stage-b-${randomUUID()}`;
    execFileSync('docker', ['run', '-d', '--rm', '--name', name,
      '-e', 'POSTGRES_HOST_AUTH_METHOD=trust', '-p', '127.0.0.1::5432', 'postgres:16'], { stdio: 'ignore' });
    const port = Number(execFileSync('docker', ['port', name, '5432'], { encoding: 'utf8' }).trim().split(':').at(-1));
    const connectionString = `postgresql://postgres@127.0.0.1:${port}/postgres`;
    for (let attempt = 0; attempt < 50; attempt++) {
      const pool = new Pool({ connectionString });
      try { await pool.query('SELECT 1'); await pool.end();
        return { connectionString, async stop() { execFileSync('docker', ['rm', '-f', name], { stdio: 'ignore' }); } };
      } catch { await pool.end(); await new Promise((resolve) => setTimeout(resolve, 100)); }
    }
    execFileSync('docker', ['rm', '-f', name], { stdio: 'ignore' });
    throw new Error('Disposable PostgreSQL did not start');
  }
}

before(async () => {
  server = await start();
  admin = new Pool({ connectionString: server.connectionString });
  for (const name of ['2026-08-19-acquisition-mission-orchestration.sql',
    '2026-12-11-atlas-artifact-versions.sql', '2026-12-12-atlas-review-applicability-upgrade.sql']) {
    if (name === '2026-12-11-atlas-artifact-versions.sql')
      await require('../services/acquisitionMissionPersistence').ensureAcquisitionMissionSchema(admin);
    await admin.query(fs.readFileSync(path.join(root, 'migrations', name), 'utf8'));
  }
  await admin.query(`INSERT INTO acquisition_missions
    (id,tenant_id,stage,status,objective,priority,payload)
    VALUES ('mission_stage_b','10','plan','active','Grow','normal','{"runtimeOwner":"amo"}'),
           ('mission_sibling','10','plan','active','Other','normal','{"runtimeOwner":"amo"}'),
           ('mission_other','11','plan','active','Other','normal','{"runtimeOwner":"amo"}'),
           ('mission_wrong_owner','10','plan','active','Other','normal','{"runtimeOwner":"mission_engine"}')`);
  await admin.query('CREATE ROLE atlas_stage_b_ordinary LOGIN');
  await admin.query('CREATE ROLE atlas_stage_b_decision LOGIN');
  await admin.query('GRANT atlas_review_decision_writer TO atlas_stage_b_decision');
  await admin.query('GRANT SELECT ON acquisition_missions TO atlas_stage_b_ordinary,atlas_stage_b_decision');
  await admin.query('GRANT SELECT, INSERT ON atlas_artifact_versions TO atlas_stage_b_ordinary,atlas_stage_b_decision');
  ordinary = new Pool({ connectionString: server.connectionString.replace('postgres@', 'atlas_stage_b_ordinary@') });
  decision = new Pool({ connectionString: server.connectionString.replace('postgres@', 'atlas_stage_b_decision@') });
  integration = createAtlasTrustedIntegration({ pool: ordinary, decisionPool: decision,
    authorizeActor: async ({ actor, tenantId, operation }) => actor.id === '42'
      && actor.role === 'client' && tenantId === '10' && grant.has(operation),
    authorizeMaxInvocation: async ({ invocation, tenantId, missionId }) =>
      invocation === 'server-issued-max-fence' && tenantId === '10' && missionId === 'mission_stage_b'
        ? { authorized: true, authorizationRef: 'max-fixture-authorization',
          objectiveRef: { tenantId, missionId, logicalId: 'objective-fixture',
            physicalId: 'objective-fixture-v1', artifactType: 'max.objective', version: 1,
            digest: `sha256:${'1'.repeat(64)}`, inputRefs: [] } } : null });
});
after(async () => { await ordinary?.end(); await decision?.end(); await admin?.end(); await server?.stop(); });

test('current AMO schema accepts dormant Atlas migrations and preserves append-only guards', async () => {
  const triggers = await admin.query(`SELECT tgname FROM pg_trigger
    WHERE tgrelid='atlas_artifact_versions'::regclass AND NOT tgisinternal`);
  assert.ok(triggers.rows.some((row) => row.tgname.includes('insert')));
  for (const action of ['update', 'delete', 'truncate'])
    assert.ok(triggers.rows.some((row) => row.tgname === `atlas_artifact_${action}_guard`));
  const roles = await ordinary.query(`SELECT pg_has_role(session_user,'atlas_review_decision_writer','MEMBER') AS allowed`);
  assert.equal(roles.rows[0].allowed, false);
  const trusted = await decision.query(`SELECT pg_has_role(session_user,'atlas_review_decision_writer','MEMBER') AS allowed`);
  assert.equal(trusted.rows[0].allowed, true);
});

test('only a verified Max invocation issues a nonforgeable ticket', async () => {
  await assert.rejects(integration.issueMaxTicket('client-claim', {
    tenantId: '10', missionId: 'mission_stage_b', operation: 'artifact.write' }), /atlas_authorization_required/);
  await assert.rejects(integration.store.write({ ...actorRequest, principalId: 'max',
    permissions: ['artifact.write'], authorized: true }, input()), /atlas_authorization_required/);
  await assert.rejects(integration.store.write(actorRequest, input()), /atlas_authorization_required/);
  const ticket = await integration.issueMaxTicket('server-issued-max-fence', {
    tenantId: '10', missionId: 'mission_stage_b', operation: 'artifact.write' });
  assert.equal(integration.resolveMaxContext(ticket, 'artifact.write').principalId, 'max');
  assert.throws(() => integration.resolveMaxContext({}, 'artifact.write'), /atlas_authorization_required/);
  const result = await integration.store.write(ticket, input());
  assert.equal(result.replay, false);
  assert.equal((await integration.store.read(actorRequest, result.ref.physicalId)).ref.digest, result.ref.digest);
});

test('review decisions require the trusted Max ticket and decision-writer role', async () => {
  const ticket = await integration.issueMaxTicket('server-issued-max-fence', {
    tenantId: '10', missionId: 'mission_stage_b', operation: 'review.applicability.decide' });
  assert.equal(integration.resolveMaxContext(ticket, 'review.applicability.decide').authorizationRef,
    'max-fixture-authorization');
  assert.throws(() => integration.resolveMaxContext(ticket, 'artifact.write'), /atlas_authorization_required/);
  await assert.rejects(integration.store.write({ ...actorRequest, principalId: 'max' },
    { artifactType: 'max.seo_review_applicability_decision' }), /atlas_authorization_required/);
});

test('server tenant resolver and mission owner reject foreign and client-authored scope', async () => {
  const ticket = await integration.issueMaxTicket('server-issued-max-fence', {
    tenantId: '10', missionId: 'mission_stage_b', operation: 'artifact.write' });
  const saved = await integration.store.write(ticket, input());
  await assert.rejects(integration.store.read({ ...actorRequest, tenantId: '11' }, saved.ref.physicalId), /atlas_authorization_required/);
  await assert.rejects(integration.store.read({ ...actorRequest, missionId: 'mission_other' }, saved.ref.physicalId), /atlas_authorization_required/);
  await assert.rejects(integration.store.read({ ...actorRequest, missionId: 'mission_sibling' }, saved.ref.physicalId), /atlas_artifact_missing/);
  await assert.rejects(integration.store.read({ ...actorRequest, user: { ...fixtureActor, role: 'admin' } }, saved.ref.physicalId), /atlas_authorization_required/);
  const malformed = { ...fixtureActor, client_id: '10foreign' };
  await assert.rejects(integration.store.read({ ...actorRequest, user: malformed,
    session: { user: malformed } }, saved.ref.physicalId), /atlas_authorization_required/);
  await assert.rejects(integration.issueMaxTicket('server-issued-max-fence', {
    tenantId: '10', missionId: 'mission_other', operation: 'artifact.write' }), /atlas_authorization_required/);
  await assert.rejects(integration.store.read({ ...actorRequest, missionId: 'mission_wrong_owner' }, saved.ref.physicalId), /atlas_authorization_required/);
});

test('exact replay and retained read-back survive interruption; changed input conflicts', async () => {
  const ticket = await integration.issueMaxTicket('server-issued-max-fence', {
    tenantId: '10', missionId: 'mission_stage_b', operation: 'artifact.write' });
  const original = input();
  const first = await integration.store.write(ticket, original);
  const replay = await integration.store.write(ticket, original);
  assert.equal(replay.replay, true);
  await assert.rejects(integration.store.write(ticket, { ...original, payload: { claim: 'changed' } }), /atlas_replay_conflict/);
  const recovered = await integration.store.readRetained(actorRequest, first.ref.physicalId);
  assert.equal(recovered.ref.digest, first.ref.digest);
  grant.delete('audit.read');
  await assert.rejects(integration.store.readRetained(actorRequest, first.ref.physicalId), /atlas_authorization_required/);
  grant.add('audit.read');
});

test('restart reissues authority and stale objective ticket fails closed', async () => {
  const ticket = await integration.issueMaxTicket('server-issued-max-fence', {
    tenantId: '10', missionId: 'mission_stage_b', operation: 'artifact.write' });
  const saved = await integration.store.write(ticket, input());
  const restarted = createAtlasTrustedIntegration({ pool: ordinary, decisionPool: decision,
    authorizeActor: async ({ actor, tenantId, operation }) => actor.id === '42'
      && tenantId === '10' && grant.has(operation),
    authorizeMaxInvocation: async ({ invocation, tenantId, missionId }) =>
      invocation === 'server-issued-max-fence'
        ? { authorized: true, authorizationRef: 'max-fixture-authorization',
          objectiveRef: { tenantId, missionId } } : null });
  assert.equal((await restarted.store.read(actorRequest, saved.ref.physicalId)).ref.digest, saved.ref.digest);
  await assert.rejects(restarted.store.write(ticket, input()), /atlas_authorization_required/);
  await admin.query("UPDATE acquisition_missions SET objective='Changed' WHERE id='mission_stage_b'");
  await assert.rejects(integration.store.write(ticket, input()), /atlas_objective_invalid/);
  await admin.query("UPDATE acquisition_missions SET objective='Grow' WHERE id='mission_stage_b'");
});

test('retained history requires explicit audit permission after mission deletion', async () => {
  const ticket = await integration.issueMaxTicket('server-issued-max-fence', {
    tenantId: '10', missionId: 'mission_stage_b', operation: 'artifact.write' });
  const saved = await integration.store.write(ticket, input());
  await admin.query("DELETE FROM acquisition_missions WHERE id='mission_stage_b'");
  await assert.rejects(integration.store.read(actorRequest, saved.ref.physicalId), /atlas_authorization_required/);
  assert.equal((await integration.store.readRetained(actorRequest, saved.ref.physicalId)).ref.digest, saved.ref.digest);
  grant.delete('audit.read');
  await assert.rejects(integration.store.readRetained(actorRequest, saved.ref.physicalId), /atlas_authorization_required/);
});
