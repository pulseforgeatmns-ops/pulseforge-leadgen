'use strict';

// Read-only pre-admission check inside the canonical allocation transaction.
// A name collision is deliberately held: source evidence does not prove that
// two parties with the same name are different legal buyers. No row here grants
// purchasing responsibility or delivery authority.
const { canonicalBuyerKey } = require('./anchorTriggerEventObservation');
const MAX_CHANNEL_ROWS = 5000;

async function inspectCrossChannelIdentity(db, { tenantId, missionId, organizationName }) {
  const key = canonicalBuyerKey(organizationName);
  if (!key) return { state: 'unresolved', reason: 'missing_organization_identity', matches: [] };
  const clientId = Number(tenantId);
  if (!Number.isSafeInteger(clientId)) throw new Error('cross_channel_tenant_invalid');
  const sources = [
    ['crm', `SELECT id::text AS id,name FROM companies WHERE client_id=$1 LIMIT 5001` , [clientId]],
    ['crm_prospect', `SELECT id::text AS id,
      COALESCE(to_jsonb(p)->>'company',to_jsonb(p)->'acquisition_metadata'->>'organizationName') AS name
      FROM prospects p WHERE client_id=$1 LIMIT 5001`, [clientId]],
    ['enrichment_queue', `SELECT id::text AS id,company AS name FROM scout_unenriched WHERE client_id=$1 LIMIT 5001`, [clientId]],
    ['research_candidates', `SELECT id::text AS id,company AS name FROM scout_research_candidates WHERE tenant_id=$1 LIMIT 5001`, [String(tenantId)]],
    ['allocation', `SELECT id::text AS id,evidence->>'organizationName' AS name
      FROM anchor_trigger_event_records WHERE tenant_id=$1 AND invalidated_at IS NULL
      AND record_kind IN ('delivered','inventory_pending')
      AND NOT (mission_id=$2 AND provenance->>'researchOnly'='true') LIMIT 5001`, [String(tenantId), missionId]],
  ];
  const matches = [];
  // The channel schemas are required. Missing or unreadable memory fails
  // closed rather than silently treating a company as new.
  for (const [channel, sql, args] of sources) {
    const rows = (await db.query(sql, args)).rows;
    if (rows.length > MAX_CHANNEL_ROWS) throw new Error('cross_channel_identity_scan_limit');
    for (const row of rows) if (canonicalBuyerKey(row.name) === key) matches.push({ channel, id: row.id });
  }
  return matches.length ? { state: 'known', reason: 'existing_cross_channel_identity', matches }
    : { state: 'unseen', reason: null, matches: [] };
}

module.exports = { inspectCrossChannelIdentity };
