'use strict';

const { fail } = require('../packages/acquisition-mission/DailyOutboundPolicy');

async function assertGovernedEnvelopeOperator(db, store, actor = {}) {
  const tenantId = String(store.tenantId);
  if (!actor.id || String(actor.authorizedTenantId || '') !== tenantId) {
    fail('envelope_operator_unauthorized');
  }
  const role = String(actor.role || '').toLowerCase();
  if (!['admin', 'manager'].includes(role)) fail('envelope_operator_unauthorized');
  const user = (await db.query(
    `SELECT id, role, active, client_id FROM users WHERE id = $1 FOR SHARE`,
    [actor.id],
  )).rows[0];
  if (!user || !user.active || !['admin', 'manager'].includes(String(user.role || '').toLowerCase())) {
    fail('envelope_operator_unauthorized');
  }
  if (Number(user.client_id) !== Number(store.clientId)) fail('envelope_operator_unauthorized');
}

module.exports = {
  assertGovernedEnvelopeOperator,
};