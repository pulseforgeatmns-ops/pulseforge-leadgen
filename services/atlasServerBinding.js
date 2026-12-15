'use strict';

// Offline composition only. No default database, Express registration or dispatch.
const { randomUUID } = require('node:crypto');
const { credentialTag } = require('../utils/sessionLifecycle');
const { createAtlasTrustedIntegration, isDecision } = require('./atlasTrustedIntegration');
const { verifyRow } = require('./atlasArtifactStore');
const { currentTaskFence, assertTaskFenceOnClient } = require('./maxReliability/taskExecutionContext');

function deny() {
  throw Object.assign(new Error('atlas_authorization_required'), { code: 'atlas_authorization_required' });
}

function authorizeActor({ actor, operation }) {
  if (operation === 'audit.read') return actor.role === 'admin';
  if (operation === 'package.inspect' && actor.role === 'client') return true;
  return ['admin', 'manager'].includes(actor.role)
    && ['artifact.read', 'package.inspect', 'approval.decide'].includes(operation);
}

// A valid lease for a different specialist, purpose or AMO mission conveys no authority.
async function verifyTask(client, fence, scope) {
  if (!fence || currentTaskFence() !== fence || fence.tenantId !== scope.tenantId
      || fence.missionId !== scope.missionId) deny();
  await assertTaskFenceOnClient(client, fence);
  const { rows } = await client.query(`SELECT execution_scope FROM max_durable_execution_tasks
    WHERE id=$1 AND tenant_id=$2 AND mission_id=$3 AND specialist='max'`,
  [fence.taskId, scope.tenantId, scope.missionId]);
  const task = rows[0]?.execution_scope;
  if (task?.kind !== 'atlas' || task.operation !== scope.operation || task.objective !== scope.objective
      || !task.objectivePhysicalId) deny();
  const result = await client.query(`SELECT * FROM atlas_artifact_versions
    WHERE tenant_id=$1 AND mission_id=$2 AND physical_id=$3 AND artifact_type='max.objective'`,
  [scope.tenantId, scope.missionId, task.objectivePhysicalId]);
  const objective = verifyRow(result.rows[0]);
  if (objective.content.payload.objective !== scope.objective) deny();
  return objective.ref;
}

async function loadSession(pool, sessionId) {
  const { rows } = await pool.query(`SELECT s.sess, u.id, u.role, u.client_id, u.password_hash
    FROM "session" s JOIN users u ON u.id::text = s.sess->'user'->>'id'
    WHERE s.sid=$1 AND s.expire > clock_timestamp() AND u.active AND u.email_verified
      AND NOT u.password_change_required`, [sessionId]);
  const account = rows[0];
  const session = account?.sess;
  if (session?.authenticated !== true || !session.user || session.user.role !== account.role
      || session.user.client_id !== account.client_id
      || session.credentialTag !== credentialTag(account.id, account.password_hash)) deny();
  return session;
}

function createAtlasServerBinding({ pool, decisionPool }) {
  const { store, issueMaxTicket, resolveMaxContext } = createAtlasTrustedIntegration({
    pool, decisionPool, authorizeActor,
    async authorizeMaxInvocation(scope) {
      const fence = currentTaskFence();
      const objectiveRef = await verifyTask(pool, fence, scope);
      return { authorized: true, objectiveRef, authorizationRef: `max:${fence.taskId}:${fence.fenceEpoch}`,
        // Lock the current ownership row in the artifact transaction through commit.
        assertWrite: (client) => verifyTask(client, fence, scope) };
    },
  });

  // sessionId comes from the signed server session middleware. Only the command
  // is client data. Reload account and tenant selection for each operation.
  async function actor(sessionId, command) {
    if (!command || Object.getPrototypeOf(command) !== Object.prototype) deny();
    const { action, missionId, physicalId, expectedDigest, decision } = command;
    const keys = ['action', 'missionId', 'physicalId'];
    if (action === 'approval.decide') keys.push('expectedDigest', 'decision');
    if (typeof sessionId !== 'string' || !sessionId || typeof missionId !== 'string' || !missionId
        || typeof physicalId !== 'string' || !physicalId
        || Object.keys(command).some(key => !keys.includes(key))) deny();
    if (action === 'approval.decide' && (!['declined', 'approved_for_internal_handoff'].includes(decision)
        || typeof expectedDigest !== 'string')) deny();
    const session = await loadSession(pool, sessionId);
    const request = { session, missionId };
    switch (action) {
      case 'artifact.read': return store.read(request, physicalId);
      case 'audit.read': return store.readRetained(request, physicalId);
      case 'package.inspect': return store.packageApplicability(request, physicalId);
      case 'approval.decide': {
        const { ref } = await store.read(request, physicalId);
        if (ref.digest !== expectedDigest || !['atlas.publication_package', 'atlas.outreach_package']
          .includes(ref.artifactType)) deny();
        const id = randomUUID();
        const now = new Date().toISOString();
        return store.write(request, { physicalId: id, logicalId: id, version: 1, createdAt: now,
          artifactType: 'max.approval_decision', responsibleActor: 'max',
          dependencies: [{ ...ref, role: 'package' }],
          payload: { kind: ref.artifactType === 'atlas.publication_package' ? 'publication' : 'outreach',
            packageRef: ref, expectedPackageDigest: expectedDigest, decision,
            approverId: String(session.user.id), decidedAt: now } });
      }
      default: deny();
    }
  }

  async function writeMax(input) {
    const fence = currentTaskFence();
    if (!fence?.missionId) deny();
    const artifact = structuredClone(input);
    if (['tenantId', 'missionId', 'permissions', 'authorized', 'principalId', 'authorizationRef',
      'runtimeOwner', 'approvedBy'].some(key => Object.hasOwn(artifact, key))) deny();
    const review = isDecision(artifact);
    const operation = review ? 'review.applicability.decide' : 'artifact.write';
    const ticket = await issueMaxTicket(fence, { tenantId: fence.tenantId, missionId: fence.missionId, operation });
    const context = resolveMaxContext(ticket, operation);
    // The task names an existing immutable AMO objective. It cannot replace it.
    if (artifact.artifactType === 'max.objective') deny();
    const refs = [artifact.payload?.objectiveRef, ...(artifact.dependencies || [])
      .filter(ref => ref.artifactType === 'max.objective')];
    for (const ref of refs) {
      if (ref && (ref.physicalId !== context.objectiveRef.physicalId
          || ref.digest !== context.objectiveRef.digest)) deny();
    }
    if (review) artifact.payload.authorizationRef = context.authorizationRef;
    return store.write(ticket, artifact);
  }
  return Object.freeze({ actor, writeMax });
}

module.exports = { createAtlasServerBinding, authorizeActor, verifyTask, loadSession };
