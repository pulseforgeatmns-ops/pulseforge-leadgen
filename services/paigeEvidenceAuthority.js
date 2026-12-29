'use strict';

// Tenant-scoped adapter over the existing knowledge graph evidence table.
// Only explicitly verified source records can authorize Paige personalization.
const { evidenceRows, statementHash } = require('./paigeGovernancePolicy');

function asText(value) { return typeof value === 'string' ? value.trim() : ''; }
function object(value) {
  if (value && typeof value === 'object' && !Array.isArray(value)) return value;
  if (typeof value === 'string') { try { return JSON.parse(value); } catch { return {}; } }
  return {};
}
function verifiedRecord(row, tenantId, candidateId) {
  const body = object(row.body);
  const meta = object(row.metadata);
  if (String(row.tenant_id) !== tenantId || asText(body.candidateId) !== candidateId
    || (asText(body.tenantId) && asText(body.tenantId) !== tenantId)
    || (asText(meta.tenantId) && asText(meta.tenantId) !== tenantId)) return null;
  if (meta.paigeEvidenceStatus !== 'verified' || !asText(meta.verifiedBy)
    || !asText(meta.sourceSystem) || !asText(meta.sourceRecordId)) return null;
  const verifiedAt = asText(meta.verifiedAt);
  if (!Number.isFinite(Date.parse(verifiedAt))) return null;
  return { id: String(row.id), tenantId, candidateId, body, verifiedAt };
}

async function loadPaigeEvidenceAuthority(pool, { tenantId, candidateId, row } = {}) {
  const tenant = String(tenantId || '');
  const candidate = String(candidateId || '');
  if (!pool?.query || !tenant || !candidate) throw Error('paige_evidence_scope_required');
  const evidence = evidenceRows(row);
  const ids = [...new Set(evidence.map(item => asText(item.id)).filter(Boolean))];
  const eventIds = [...new Set(evidence.map(item => asText(item.eventId || item.event_id)).filter(Boolean))];
  const direct = ids.length ? (await pool.query(
    `SELECT id, tenant_id, body, metadata FROM knowledge_evidence
      WHERE tenant_id=$1 AND id=ANY($2::text[])`, [tenant, ids])).rows : [];
  const events = eventIds.length ? (await pool.query(
    `SELECT id, tenant_id, body, metadata FROM knowledge_evidence
      WHERE tenant_id=$1 AND body->>'candidateId'=$2 AND body->>'eventId'=ANY($3::text[])`,
    [tenant, candidate, eventIds])).rows : [];
  const verified = direct.map(r => verifiedRecord(r, tenant, candidate)).filter(Boolean);
  const evidenceAuthority = verified.map(r => ({ id:r.id, tenantId:tenant,
    candidateId:candidate, statementHash:statementHash(r.body.statement), verified:true,
    verifiedAt:r.verifiedAt }));
  const authoritativeEvents = events.map(r => verifiedRecord(r, tenant, candidate)).filter(Boolean)
    .filter(r => eventIds.includes(asText(r.body.eventId)))
    .map(r => ({ eventId:r.body.eventId, tenantId:tenant, candidateId:candidate,
      status:asText(r.body.eventStatus), verified:true, verifiedAt:r.verifiedAt }));
  return { evidenceAuthority, authoritativeEvents };
}

module.exports = { loadPaigeEvidenceAuthority, verifiedRecord };
