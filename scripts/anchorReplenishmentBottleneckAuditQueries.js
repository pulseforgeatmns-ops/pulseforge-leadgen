'use strict';

/**
 * Read-only SQL sections for anchorReplenishmentBottleneckAudit.js.
 * Each export carries a stable section label for operator-facing errors.
 */

const CLIENT_ID = 10;
const TENANT_ID = '10';

/** @param {{ days: number }} opts */
async function auditControls(db, { days }) {
  const rows = (await db.query(`
      SELECT id, created_at,
        payload->'replenishment'->>'status' AS replenishment_status,
        payload->'replenishment'->>'reason' AS replenishment_reason,
        COALESCE((payload->'replenishment'->>'newQualifiedInventory')::int, 0) AS new_qualified,
        COALESCE((payload->'replenishment'->>'newPromotions')::int, 0) AS new_promotions,
        COALESCE((payload->>'scoutInvoked')::text, payload->'scout'->>'invoked') AS scout_invoked,
        COALESCE((payload->>'discoveryBlockedReason')::text, payload->'discovery'->>'reason') AS discovery_blocked,
        payload->'scout'->'enrichment' AS enrichment,
        payload->'scout'->'admission' AS admission,
        payload->'scout'->'queryProgression' AS query_progression,
        payload->'operating'->>'planningDailyCapacity' AS planning_daily_capacity,
        payload->'operating'->>'cleanInventory' AS clean_inventory,
        payload->'operating'->>'deficit' AS deficit
      FROM acquisition_outbound_events
      WHERE tenant_id = $1 AND event_type = 'max_outbound_control'
        AND created_at > NOW() - ($2::int * INTERVAL '1 day')
      ORDER BY created_at DESC
      LIMIT 40
    `, [TENANT_ID, days])).rows;
  return { controls: rows, latestControl: rows[0] || null };
}

/** @param {{ days: number }} opts */
async function auditEnrichmentRuns(db, { days }) {
  return (await db.query(`
      SELECT ran_at, status, payload
      FROM agent_log
      WHERE client_id = $1 AND agent_name = 'scout_unenriched_enrichment'
        AND ran_at > NOW() - ($2::int * INTERVAL '1 day')
      ORDER BY ran_at DESC
      LIMIT 30
    `, [CLIENT_ID, days])).rows.map(row => ({
    ran_at: row.ran_at,
    status: row.status,
    considered: row.payload?.considered,
    promoted: row.payload?.promoted,
    recovered: row.payload?.recovered,
    failed: row.payload?.failed,
    outcomes: (row.payload?.outcomes || []).map(o => ({
      company: o.company,
      domain: o.domain,
      reason: o.reason,
      promoted: o.promoted,
      emailResolved: o.emailResolved,
      emailVerified: o.emailVerified,
    })),
  }));
}

/** @param {{ days: number }} opts */
async function auditQueueComposition(db, { days }) {
  return (await db.query(`
      SELECT COALESCE(vertical, 'unknown') AS vertical,
        COALESCE(source, 'unknown') AS source,
        count(*)::int AS rows,
        count(*) FILTER (WHERE COALESCE(enrichment_attempts, 0) = 0)::int AS never_attempted,
        count(*) FILTER (WHERE last_attempt_at > NOW() - ($2::int * INTERVAL '1 day'))::int AS touched_in_window,
        max(last_attempt_at) AS newest_attempt
      FROM scout_unenriched
      WHERE client_id = $1
      GROUP BY 1, 2
      ORDER BY rows DESC
    `, [CLIENT_ID, days])).rows;
}

async function auditQueueByLocationSignal(db) {
  return (await db.query(`
      SELECT CASE
        WHEN location IS NULL OR trim(location) = '' THEN 'missing_location'
        WHEN location ~* ',\\s*(MA|ME|VT|CT|RI)\\b' THEN 'non_nh_state'
        WHEN location ~* '\\b(Boston|Concord MA|Nashua MA)\\b' THEN 'likely_out_of_mission'
        WHEN location ~* '(Manchester|Bedford|Goffstown|Hooksett|Londonderry|Auburn|Nashua|Merrimack|Derry|Hudson).*NH' THEN 'nh_mission_hint'
        ELSE 'other_location'
      END AS bucket,
        count(*)::int AS rows
      FROM scout_unenriched
      WHERE client_id = $1
      GROUP BY 1 ORDER BY rows DESC
    `, [CLIENT_ID])).rows;
}

async function auditSourceMission(db, { resolveMissionAllowedCities }) {
  const program = (await db.query(`
      SELECT p.source_mission_id, p.authorized_at, m.payload
      FROM acquisition_outbound_programs p
      JOIN acquisition_missions m ON m.id = p.source_mission_id AND m.tenant_id = p.tenant_id
      WHERE p.tenant_id = $1 AND p.mode <> 'revoked'
      ORDER BY p.authorized_at DESC NULLS LAST
      LIMIT 1
    `, [TENANT_ID])).rows[0];

  const mission = program?.payload?.structuredMission || program?.payload || {};
  const cities = resolveMissionAllowedCities({
    missionCities: mission?.geography?.cities,
    geography: mission?.geography,
  });
  return {
    source_mission_id: program?.source_mission_id || null,
    authorized_at: program?.authorized_at || null,
    eligibleSubsegments: mission?.market?.eligibleSubsegments || [],
    cities,
    geographyLabel: mission?.geography?.label || null,
  };
}

/** @param {{ days: number }} opts */
async function auditDiscoveryProgression(db, { days }) {
  return (await db.query(`
      SELECT created_at, payload
      FROM acquisition_outbound_events
      WHERE tenant_id = $1 AND event_type IN ('scout_query_progression', 'scout_candidate_work_progression', 'scout_tenant_search_yield')
        AND created_at > NOW() - ($2::int * INTERVAL '1 day')
      ORDER BY created_at DESC
      LIMIT 15
    `, [TENANT_ID, days])).rows;
}

/** @param {{ days: number }} opts */
async function auditBouncerUsage(db, { days }) {
  return (await db.query(`
      SELECT date_trunc('day', created_at)::date AS day,
        count(*)::int AS calls,
        count(DISTINCT lower(trim(coalesce(usage->>'email', '')))) AS distinct_emails
      FROM api_usage_events
      WHERE provider = 'bouncer' AND tenant_id = $2::int
        AND created_at > NOW() - ($1::int * INTERVAL '1 day')
      GROUP BY 1 ORDER BY 1 DESC
    `, [days, CLIENT_ID])).rows;
}

/** @param {{ days: number }} opts */
async function auditVerifierUnknownHistory(db, { days }) {
  return (await db.query(`
        SELECT lower(email) AS email, status, count(*)::int AS observations, max(called_at) AS last_at
        FROM verifier_call_log
        WHERE called_at > NOW() - ($1::int * INTERVAL '1 day')
        GROUP BY 1, 2
        ORDER BY observations DESC, last_at DESC
        LIMIT 40
      `, [days])).rows;
}

/** @param {{ days: number }} opts */
async function auditNewVsLegacyQueue(db, { days }) {
  return (await db.query(`
      SELECT
        count(*) FILTER (WHERE last_attempt_at > NOW() - ($2::int * INTERVAL '1 day') AND notes LIKE '%max_buffer_replenishment%')::int AS legacy_touched,
        count(*) FILTER (WHERE last_attempt_at > NOW() - ($2::int * INTERVAL '1 day') AND notes LIKE '%max_buffer_replenishment%' = false)::int AS non_legacy_touched,
        count(*) FILTER (WHERE notes LIKE '%discovery:%' AND last_attempt_at > NOW() - ($2::int * INTERVAL '1 day'))::int AS with_discovery_provenance
      FROM scout_unenriched WHERE client_id = $1
    `, [CLIENT_ID, days])).rows[0];
}

async function auditNetNewDiscovery(db) {
  return (await db.query(`
      SELECT date_trunc('day', COALESCE(last_attempt_at, NOW()))::date AS day,
        count(*)::int AS queue_rows_first_seen_note
      FROM scout_unenriched
      WHERE client_id = $1 AND source = 'max_buffer_replenishment'
        AND COALESCE(enrichment_attempts, 0) = 0
        AND (notes LIKE '%Discovered by Max-directed Scout%' OR notes LIKE '%discovery:%')
      GROUP BY 1 ORDER BY 1 DESC
      LIMIT 14
    `, [CLIENT_ID])).rows;
}

/** @param {{ days: number }} opts */
async function auditCleanInventoryExclusions(db, { days }) {
  return (await db.query(`
      SELECT payload->'inventoryExclusions' AS exclusions,
             payload->'exclusionCounts' AS exclusion_counts
      FROM acquisition_outbound_events
      WHERE tenant_id = $1 AND event_type = 'max_outbound_control'
        AND created_at > NOW() - ($2::int * INTERVAL '1 day')
      ORDER BY created_at DESC LIMIT 5
    `, [TENANT_ID, days])).rows;
}

const AUDIT_SECTION_RUNNERS = [
  { label: 'controls', keys: ['controls', 'latestControl'], run: auditControls },
  { label: 'enrichmentRuns', keys: ['enrichmentRuns'], run: async (db, opts) => ({ enrichmentRuns: await auditEnrichmentRuns(db, opts) }) },
  { label: 'queueComposition', keys: ['queueComposition'], run: async (db, opts) => ({ queueComposition: await auditQueueComposition(db, opts) }) },
  { label: 'queueByLocationSignal', keys: ['queueByLocationSignal'], run: async (db) => ({ queueByLocationSignal: await auditQueueByLocationSignal(db) }) },
  { label: 'sourceMission', keys: ['sourceMission'], run: async (db, opts) => ({ sourceMission: await auditSourceMission(db, opts) }) },
  { label: 'discoveryProgression', keys: ['discoveryProgression'], run: async (db, opts) => ({ discoveryProgression: await auditDiscoveryProgression(db, opts) }) },
  { label: 'bouncerUsage', keys: ['bouncerUsage'], run: async (db, opts) => ({ bouncerUsage: await auditBouncerUsage(db, opts) }) },
  {
    label: 'verifierUnknownHistory',
    keys: ['verifierUnknownHistory'],
    optional: true,
    run: async (db, opts) => {
      try {
        return { verifierUnknownHistory: await auditVerifierUnknownHistory(db, opts) };
      } catch (err) {
        return { verifierUnknownHistory: { unavailable: err.code || err.message } };
      }
    },
  },
  { label: 'newVsLegacyQueue', keys: ['newVsLegacyQueue'], run: async (db, opts) => ({ newVsLegacyQueue: await auditNewVsLegacyQueue(db, opts) }) },
  { label: 'netNewDiscovery', keys: ['netNewDiscovery'], run: async (db) => ({ netNewDiscovery: await auditNetNewDiscovery(db) }) },
  { label: 'cleanInventoryExclusions', keys: ['cleanInventoryExclusions'], run: async (db, opts) => ({ cleanInventoryExclusions: await auditCleanInventoryExclusions(db, opts) }) },
];

/**
 * @param {import('pg').PoolClient} db
 * @param {{ days: number, resolveMissionAllowedCities: Function }} opts
 */
async function collectAnchorReplenishmentBottleneckAudit(db, opts) {
  const sections = {};
  for (const { label, run } of AUDIT_SECTION_RUNNERS) {
    try {
      const patch = await run(db, opts);
      Object.assign(sections, patch);
    } catch (err) {
      err.auditSection = label;
      throw err;
    }
  }
  return sections;
}

function formatAuditFatalError(err) {
  const lines = [
    '[anchor-replenishment-bottleneck-audit]',
    `section: ${err.auditSection || 'unknown'}`,
    `code: ${err.code || 'unknown'}`,
    `message: ${err.message || String(err)}`,
  ];
  return lines.join('\n');
}

module.exports = {
  AUDIT_SECTION_RUNNERS,
  collectAnchorReplenishmentBottleneckAudit,
  formatAuditFatalError,
  CLIENT_ID,
  TENANT_ID,
};