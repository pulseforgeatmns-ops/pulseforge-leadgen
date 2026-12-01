'use strict';

// Package A's narrow admission boundary.  This is deliberately an admission
// decision only: it grants no specialist, provider, action, or execution right.
//
// MAX-P0-006: the same decision gates halt / resume / escalate (trustedAuthorization), so it is the production control authority too.
// DEFAULT-DENY: authorization needs ALL of
//   1. Tenant 10 (the only tenant this authority serves),
//   2. an ACTIVE `users` row, role admin or manager, whose own client_id is 10 (read from the database, never from the caller),
//   3. that user's id on the operator allowlist MAX_OBJECTIVE_AUTHORITY_USER_IDS (read at call time).
// An unset, empty or malformed allowlist denies everyone: a single bad token invalidates the whole list rather than being skipped.
const TENANT = '10';
const ALLOWLIST_ENV = 'MAX_OBJECTIVE_AUTHORITY_USER_IDS';
const MAX_ALLOWED = 10;
const POLICY = 'objective_admission_v1';

/** Set of allowed user ids, or null when the list is unset/empty/malformed/too long (all fail closed). */
function operatorAllowlist(env = process.env) {
  const raw = env[ALLOWLIST_ENV];
  if (typeof raw !== 'string' || !raw.trim()) return null;
  const parts = raw.split(',').map((p) => p.trim());
  if (parts.length > MAX_ALLOWED || parts.some((p) => !/^[1-9][0-9]{0,18}$/.test(p))) return null;
  return new Set(parts);
}

async function authorizeObjectiveAdmission(pool, actor, tenantId) {
  if (!pool || typeof pool.query !== 'function' || !actor || !/^[1-9][0-9]*$/.test(String(actor.id || ''))) return { authorized: false };
  let r;
  try { r = await pool.query('SELECT id, client_id, role, active FROM users WHERE id=$1', [Number(actor.id)]); } catch (_) { return { authorized: false }; }
  const row = r.rows[0];
  if (!row || row.active !== true || !['admin', 'manager'].includes(row.role)) return { authorized: false };
  // Operator admins are tenant-scoped by their trusted client membership.
  if (String(row.client_id) !== String(tenantId)) return { authorized: false };
  const base = { actorId: String(row.id), tenantId: String(tenantId), policy: POLICY };
  // Identity and tenant membership are authentication facts, not an admission grant: the operator must also be explicitly allowlisted,
  // and only for Tenant 10.
  const allowed = operatorAllowlist();
  if (String(tenantId) !== TENANT || !allowed || !allowed.has(String(row.id))) return { authorized: false, ...base, reason: 'objective_admission_permission_absent' };
  return { authorized: true, ...base };
}
module.exports = { authorizeObjectiveAdmission, operatorAllowlist, ALLOWLIST_ENV };
