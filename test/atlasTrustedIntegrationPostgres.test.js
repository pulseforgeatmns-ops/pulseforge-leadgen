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

test('dormant server binding enforces account, purpose and live task ownership', async t => {
  const { createAtlasServerBinding } = require('../services/atlasServerBinding');
  const { credentialTag } = require('../utils/sessionLifecycle');
  const { runWithTaskFence } = require('../services/maxReliability/taskExecutionContext');
  for (const name of ['003-reliability-core', '004-durable-execution-ownership'])
    await admin.query(fs.readFileSync(path.join(root, 'migrations', `2026-11-25-max-p0-${name}.sql`), 'utf8'));
  await admin.query(`CREATE TABLE users(id int PRIMARY KEY, role text, client_id int, password_hash text,
      active boolean, email_verified boolean, password_change_required boolean);
    CREATE TABLE "session"(sid text PRIMARY KEY, sess json, expire timestamptz);
    INSERT INTO users VALUES (42,'manager',NULL,'hash',true,true,false),(43,'client',10,'hash',true,true,false);
    GRANT SELECT ON users,"session" TO atlas_stage_b_ordinary;
    GRANT SELECT, UPDATE (heartbeat_at) ON max_durable_execution_tasks TO atlas_stage_b_ordinary,atlas_stage_b_decision`);
  for (const user of [{ id: 42, role: 'manager', client_id: null }, { id: 43, role: 'client', client_id: 10 }])
    await admin.query(`INSERT INTO "session" VALUES ($1,$2,now()+interval '1 hour')`,
      [user.role, { authenticated: true, user, credentialTag: credentialTag(user.id, 'hash'), active_client_id: 10 }]);

  const missionId = 'mission_stage_b';
  const ticket = await integration.issueMaxTicket('server-issued-max-fence',
    { tenantId: '10', missionId, operation: 'artifact.write' });
  const objective = await integration.store.write(ticket, input({ artifactType: 'max.objective',
    responsibleActor: 'max', payload: { objective: 'Grow' } }));
  const fence = { taskId: randomUUID(), tenantId: '10', missionId, ownershipToken: randomUUID(), fenceEpoch: 1 };
  await admin.query(`INSERT INTO max_durable_execution_tasks
    (id,tenant_id,mission_id,logical_key,input_fingerprint,specialist,execution_scope,state,
      ownership_token,fence_epoch,lease_expires_at)
    VALUES ($1,'10',$2,'offline',repeat('a',64),'max',$3,'running',$4,1,now()+interval '1 hour')`,
  [fence.taskId, missionId, { kind: 'atlas', operation: 'artifact.write', objective: 'Grow',
    objectivePhysicalId: objective.ref.physicalId }, fence.ownershipToken]);
  const server = createAtlasServerBinding({ pool: ordinary, decisionPool: decision });
  const evidence = input();
  const command = { action: 'artifact.read', missionId, physicalId: evidence.physicalId };
  await t.test('live fence writes and replays identical canonical bytes', async () => {
    const saved = await runWithTaskFence(fence, () => server.writeMax(evidence));
    assert.equal(saved.replay, false);
    assert.equal((await runWithTaskFence(fence, () => server.writeMax(evidence))).replay, true);
    assert.equal((await server.actor('manager', command)).ref.digest, saved.ref.digest);
  });
  await t.test('rejects forged claims, protected reads, foreign scope and revoked sessions', async () => {
    for (const field of ['session','user','tenantId','permissions','approvedBy','principalId','asMax','authorizationRef'])
      await assert.rejects(server.actor('manager', { ...command, [field]: true }), /atlas_authorization_required/);
    await assert.rejects(server.actor('client', command), /atlas_authorization_required/);
    await assert.rejects(server.actor('manager', { ...command, action: 'audit.read' }), /atlas_authorization_required/);
    await assert.rejects(server.actor('manager', { ...command, missionId: 'mission_sibling' }), /atlas_artifact_missing/);
    await assert.rejects(server.actor('manager', { ...command, missionId: 'mission_other' }), /atlas_authorization_required/);
    await admin.query("UPDATE users SET password_hash='rotated' WHERE id=42");
    await assert.rejects(server.actor('manager', command), /atlas_authorization_required/);
    await admin.query("UPDATE users SET password_hash='hash', active=false WHERE id=42");
    await assert.rejects(server.actor('manager', command), /atlas_authorization_required/);
  });
  await t.test('missing, stale, wrong mission, tenant and operation fences fail closed', async () => {
    for (const change of [{ tenantId: '11' }, { missionId: 'mission_sibling' }, { permissions: ['artifact.write'] },
      { payload: { objectiveRef: { ...objective.ref, physicalId: 'other' } } }])
      await assert.rejects(runWithTaskFence(fence, () => server.writeMax({ ...evidence, ...change })),
        /atlas_authorization_required/);
    await assert.rejects(server.writeMax(evidence), /atlas_authorization_required/);
    for (const change of [{ missionId: 'mission_sibling' }, { tenantId: '11' }, { fenceEpoch: 2 },
      { ownershipToken: 'wrong' }])
      await assert.rejects(runWithTaskFence({ ...fence, ...change }, () => server.writeMax(evidence)),
        e => ['atlas_authorization_required','durable_task_fenced'].includes(e.code));
    await assert.rejects(runWithTaskFence(fence, () => server.writeMax(input({
      artifactType: 'max.seo_review_applicability_decision' }))), /atlas_authorization_required/);
  });
  await t.test('lease expiry after ticket issuance prevents insertion', async () => {
    const expired = input();
    const pool = { query: ordinary.query.bind(ordinary), async connect() {
      await admin.query('UPDATE max_durable_execution_tasks SET lease_expires_at=now() WHERE id=$1', [fence.taskId]);
      return ordinary.connect();
    } };
    const interrupted = createAtlasServerBinding({ pool, decisionPool: decision });
    await assert.rejects(runWithTaskFence(fence, () => interrupted.writeMax(expired)), { code: 'durable_task_fenced' });
    assert.equal((await admin.query('SELECT 1 FROM atlas_artifact_versions WHERE physical_id=$1',
      [expired.physicalId])).rowCount, 0);
  });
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
