'use strict';

// Dormant Stage B boundary. Importing this module does not register Atlas or
// grant any role permission. Production policy and Max invocation verification
// must be supplied by a separately authorized server integration.
const { createStore } = require('./atlasArtifactStore');
const { resolveActiveTenantId } = require('../packages/max/workspace/TenantContextResolver');
const { resolveMissionRuntimeOwner } = require('../packages/acquisition-mission/MissionRuntimeOwnership');

function denied() {
  const error = new Error('atlas_authorization_required');
  error.code = 'atlas_authorization_required';
  throw error;
}

function scalar(value) { return value == null ? '' : String(value); }

function isDecision(input) {
  return input?.artifactType === 'max.seo_review_applicability_decision'
    || (input?.artifactType === 'max.mission_audit_event'
      && ['seo_review_applicability_authorized', 'seo_review_applicability_invalidated']
        .includes(input.payload?.kind));
}

function createAtlasTrustedIntegration({ pool, decisionPool, authorizeActor, authorizeMaxInvocation }) {
  if (!pool || !decisionPool || pool === decisionPool
      || typeof authorizeActor !== 'function' || typeof authorizeMaxInvocation !== 'function') denied();

  // A Max ticket is issued only after the injected server authority has
  // authenticated the invocation. Caller-authored fields cannot mint one.
  const maxTickets = new WeakMap();

  async function mission(poolToUse, tenantId, missionId) {
    const result = await poolToUse.query(`SELECT id, tenant_id, objective, stage, payload
      FROM acquisition_missions WHERE id=$1 AND tenant_id=$2`, [missionId, tenantId]);
    const row = result.rows[0];
    if (!row || row.payload?.runtimeOwner !== 'amo'
        || resolveMissionRuntimeOwner({ ...row.payload, id: row.id, stage: row.stage }) !== 'amo') denied();
    return row;
  }

  async function issueMaxTicket(invocation, { tenantId, missionId, operation }) {
    if (!tenantId || !missionId
        || !['artifact.write', 'review.applicability.decide'].includes(operation)) denied();
    const row = await mission(decisionPool, scalar(tenantId), scalar(missionId));
    const grant = await authorizeMaxInvocation({ invocation, tenantId: row.tenant_id,
      missionId: row.id, objective: row.objective, operation });
    if (!grant || grant.authorized !== true || !grant.authorizationRef || !grant.objectiveRef
        || grant.objectiveRef.tenantId !== row.tenant_id || grant.objectiveRef.missionId !== row.id) denied();
    const ticket = Object.freeze(Object.create(null));
    maxTickets.set(ticket, Object.freeze({ tenantId: row.tenant_id, missionId: row.id,
      runtimeOwner: 'amo', objective: row.objective, objectiveRef: grant.objectiveRef,
      assertWrite: grant.assertWrite,
      authorizationRef: grant.authorizationRef, authorized: true, principalId: 'max',
      permissions: Object.freeze([operation, 'artifact.read', 'package.inspect']) }));
    return ticket;
  }

  function resolveMaxContext(ticket, operation) {
    const context = ticket && maxTickets.get(ticket);
    if (!context || !context.permissions.includes(operation)) denied();
    return context;
  }

  async function resolveContext(request, operation) {
    if (request && maxTickets.has(request)) return resolveMaxContext(request, operation);
    if (!request || typeof request !== 'object') denied();
    // A request can name a mission, but cannot supply its own authority.
    if (['authorized', 'permissions', 'principalId', 'runtimeOwner', 'objective',
      'approvedBy', 'authorizationRef'].some((field) => Object.hasOwn(request, field))) denied();
    const actor = request.user || request.session?.user;
    if (!actor || !actor.id || !actor.role || !request.session) denied();
    if (request.user && request.session.user
        && (scalar(request.user.id) !== scalar(request.session.user.id)
          || request.user.role !== request.session.user.role)) denied();
    const resolvedTenant = resolveActiveTenantId(request);
    const tenantId = scalar(resolvedTenant);
    const missionId = scalar(request.missionId);
    const rawTenant = actor.role === 'client' ? actor.client_id
      : (request.session.active_client_id ?? actor.client_id);
    if (!/^[1-9][0-9]*$/.test(scalar(rawTenant))
        || scalar(Number(rawTenant)) !== tenantId) denied();
    if (!tenantId || !missionId || (request.tenantId != null && scalar(request.tenantId) !== tenantId)) denied();
    // Retained audit reads deliberately survive deletion of an AMO mission.
    // They still require server-derived tenant scope and an explicit audit grant.
    const row = operation === 'audit.read' ? null : await mission(pool, tenantId, missionId);
    // No default role grant: the server policy must approve each operation.
    const approved = await authorizeActor({ actor: Object.freeze({ id: scalar(actor.id),
      role: actor.role, clientId: actor.client_id == null ? null : scalar(actor.client_id) }),
    tenantId, missionId, operation });
    if (approved !== true || ['review.applicability.decide', 'artifact.write'].includes(operation)) denied();
    return { tenantId, missionId, runtimeOwner: 'amo', objective: row?.objective,
      authorized: true, principalId: scalar(actor.id), approvedBy: scalar(actor.id),
      permissions: [operation] };
  }

  const ordinary = createStore(pool, resolveContext, async (request) => {
    const context = await resolveContext(request, 'audit.read');
    return { ...context, auditAuthorized: true };
  });
  const decisions = createStore(decisionPool, resolveContext);
  const store = Object.freeze({
    write: (request, input) => (isDecision(input) ? decisions : ordinary).write(request, input),
    read: ordinary.read,
    readRetained: ordinary.readRetained,
    packageApplicability: ordinary.packageApplicability,
  });
  return Object.freeze({ store, issueMaxTicket, resolveMaxContext });
}

module.exports = { createAtlasTrustedIntegration, isDecision };
