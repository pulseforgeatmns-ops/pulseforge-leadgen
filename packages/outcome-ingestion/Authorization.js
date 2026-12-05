'use strict';

/**
 * Tenant-scoped operator authority for outcome ingestion.
 * No cross-tenant mutation. Max cannot confirm. Global admin impersonation
 * is not ordinary execution authority.
 */

const { ERROR } = require('./types');

function authError(code, message, status = 403) {
  const err = new Error(message);
  err.code = code;
  err.status = status;
  return err;
}

/**
 * @param {object} input
 * @param {number} input.tenantId
 * @param {object} input.actor
 *   {
 *     userId, role, clientId?, activeClientId?,
 *     actorType?: 'user'|'operator'|'max'|'admin_impersonation',
 *     impersonating?: boolean
 *   }
 */
function assertOutcomeAuthority({ tenantId, actor = {} }) {
  const tid = Number(tenantId);
  if (!Number.isInteger(tid) || tid <= 0) {
    throw authError(ERROR.INVALID_INTENT, 'tenantId is required', 400);
  }

  if (!actor || (!actor.userId && !actor.actorId)) {
    throw authError(ERROR.UNAUTHORIZED, 'Authenticated operator actorUserId is required');
  }

  const actorType = String(actor.actorType || 'user').toLowerCase();
  if (actorType === 'max') {
    throw authError(ERROR.MAX_MUTATION_FORBIDDEN, 'Max cannot confirm outcome mutations', 403);
  }
  if (actor.impersonating === true || actorType === 'admin_impersonation') {
    throw authError(
      ERROR.UNAUTHORIZED,
      'Global admin impersonation is not ordinary outcome execution authority',
      403
    );
  }

  const role = String(actor.role || '').toLowerCase();
  const actorClientId = actor.clientId != null ? Number(actor.clientId) : null;
  const activeClientId = actor.activeClientId != null ? Number(actor.activeClientId) : null;

  // Privileged operators may act only when the active tenant matches.
  if (['admin', 'manager'].includes(role)) {
    if (activeClientId != null && activeClientId !== tid) {
      throw authError(ERROR.TENANT_MISMATCH, 'Active tenant does not match outcome tenantId', 403);
    }
    if (activeClientId == null && actorClientId != null && actorClientId !== tid) {
      throw authError(ERROR.TENANT_MISMATCH, 'Operator client_id does not match outcome tenantId', 403);
    }
    // Admin/manager with no client binding may operate when activeClientId is set to tenant,
    // or when explicitly bound via activeClientId === tenantId. If both are null, require
    // an explicit active tenant — fail closed.
    if (activeClientId == null && actorClientId == null) {
      throw authError(
        ERROR.UNAUTHORIZED,
        'Admin/manager must select an active tenant before confirming outcomes',
        403
      );
    }
    return {
      authorized: true,
      tenantId: tid,
      actorUserId: String(actor.userId || actor.actorId),
      role,
      mode: 'privileged_tenant_scoped',
    };
  }

  // Tenant-scoped operators / client users.
  if (actorClientId != null && actorClientId === tid) {
    return {
      authorized: true,
      tenantId: tid,
      actorUserId: String(actor.userId || actor.actorId),
      role: role || 'operator',
      mode: 'tenant_scoped',
    };
  }

  throw authError(ERROR.UNAUTHORIZED, 'Tenant-scoped operator authority required', 403);
}

function assertConfirmationAuthority(input) {
  return assertOutcomeAuthority(input);
}

module.exports = {
  assertOutcomeAuthority,
  assertConfirmationAuthority,
};
