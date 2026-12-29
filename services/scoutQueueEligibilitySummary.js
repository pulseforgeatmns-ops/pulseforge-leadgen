'use strict';

// Read-only Scout queue aggregates for control-cycle diagnostics only.
const { buildEnrichmentEligibilitySql } = require('../utils/scoutEnrichmentEligibility');
const { BUCKETS } = require('./scoutQueueAccounting');

async function loadScoutQueueEligibilitySummary(pool, clientId, verticals = []) {
  if (!pool || clientId == null) return { available: false, reason: 'pool_or_client_missing' };
  const verticalList = Array.isArray(verticals) ? verticals.map(v => String(v).toLowerCase()).filter(Boolean) : [];
  const eligSql = buildEnrichmentEligibilitySql({ alias: 'u.', verticals: '$2::text[]' });
  const { rows } = await pool.query(
    `SELECT ${eligSql} AS bucket, count(*)::int AS n
       FROM scout_unenriched u
      WHERE u.client_id = $1
      GROUP BY 1`,
    [Number(clientId), verticalList],
  );
  const byBucket = Object.fromEntries(BUCKETS.map(key => [key, 0]));
  let total = 0;
  for (const row of rows) {
    const bucket = BUCKETS.includes(row.bucket) ? row.bucket : 'unknown';
    byBucket[bucket] += Number(row.n || 0);
    total += Number(row.n || 0);
  }
  return { available: true, clientId: Number(clientId), total, byBucket, verticalScope: verticalList.length ? 'mission_verticals' : 'all_verticals' };
}

async function loadScoutCandidateWorkSummary(pool, tenantId) {
  if (!pool || tenantId == null) return { available: false, reason: 'pool_or_tenant_missing' };
  try {
    const protection = require('./scoutDiscoveryProtection');
    const tenant = String(tenantId);
    const exclusions = await protection.ticketExclusions(pool,tenant);
    const { rows } = await pool.query(
      `SELECT count(*)::int AS total,
              count(*) FILTER (WHERE claim_token IS NOT NULL AND lease_until > clock_timestamp())::int AS claimed,
              count(${tenant==='10'?'DISTINCT w.candidate_key':'*'}) FILTER (WHERE ${protection.dueSql(tenant,'NULL','$2')})::int AS due
         FROM scout_candidate_work w
        WHERE tenant_id = $1`,
      [tenant,exclusions],
    );
    const row = rows[0] || {};
    return {
      available: true,
      total: Number(row.total || 0),
      due: Number(row.due || 0),
      claimed: Number(row.claimed || 0),
    };
  } catch (error) {
    if (error.code === '42P01') return { available: false, reason: 'schema_absent' };
    return { available: false, reason: 'read_failed' };
  }
}

module.exports = { loadScoutQueueEligibilitySummary, loadScoutCandidateWorkSummary, BUCKETS };
