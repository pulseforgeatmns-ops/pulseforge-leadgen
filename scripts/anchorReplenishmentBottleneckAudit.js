#!/usr/bin/env node
'use strict';

/**
 * Read-only Anchor (tenant 10) replenishment bottleneck audit.
 * Answers post-#1195 yield questions with production evidence — no provider calls.
 *
 *   node scripts/anchorReplenishmentBottleneckAudit.js [--days 7]
 */

require('dotenv').config();
const pool = require('../db');
const { resolveMissionAllowedCities } = require('../utils/missionGeography');

const CLIENT_ID = 10;
const TENANT_ID = '10';

function parseArgs(argv = process.argv.slice(2)) {
  const days = Number((argv.find(a => a.startsWith('--days=')) || '--days=7').split('=')[1]);
  return { days: Number.isFinite(days) && days > 0 ? days : 7 };
}

async function readOnly(fn) {
  const client = await pool.connect();
  try {
    await client.query('BEGIN TRANSACTION READ ONLY');
    await client.query("SET LOCAL statement_timeout = '60s'");
    return await fn(client);
  } finally {
    try { await client.query('ROLLBACK'); } catch (_) {}
    client.release();
  }
}

async function main() {
  const { days } = parseArgs();
  const report = {
    generatedAt: new Date().toISOString(),
    tenantId: TENANT_ID,
    windowDays: days,
    readOnly: true,
    sections: {},
  };

  await readOnly(async db => {
    report.sections.controls = (await db.query(`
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

    report.sections.latestControl = report.sections.controls[0] || null;

    report.sections.enrichmentRuns = (await db.query(`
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

    report.sections.queueComposition = (await db.query(`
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

    report.sections.queueByLocationSignal = (await db.query(`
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
    report.sections.sourceMission = {
      source_mission_id: program?.source_mission_id || null,
      authorized_at: program?.authorized_at || null,
      eligibleSubsegments: mission?.market?.eligibleSubsegments || [],
      cities,
      geographyLabel: mission?.geography?.label || null,
    };

    report.sections.discoveryProgression = (await db.query(`
      SELECT created_at, payload
      FROM acquisition_outbound_events
      WHERE tenant_id = $1 AND event_type IN ('scout_query_progression', 'scout_candidate_work_progression', 'scout_tenant_search_yield')
        AND created_at > NOW() - ($2::int * INTERVAL '1 day')
      ORDER BY created_at DESC
      LIMIT 15
    `, [TENANT_ID, days])).rows;

    report.sections.bouncerUsage = (await db.query(`
      SELECT date_trunc('day', created_at)::date AS day,
        count(*)::int AS calls,
        count(DISTINCT lower(trim(coalesce(metadata->>'email', '')))) AS distinct_emails
      FROM api_usage_events
      WHERE provider = 'bouncer' AND tenant_id = $1
        AND created_at > NOW() - ($2::int * INTERVAL '1 day')
      GROUP BY 1 ORDER BY 1 DESC
    `, [TENANT_ID, days])).rows;

    try {
      report.sections.verifierUnknownHistory = (await db.query(`
        SELECT lower(email) AS email, status, count(*)::int AS observations, max(created_at) AS last_at
        FROM verifier_call_log
        WHERE created_at > NOW() - ($2::int * INTERVAL '1 day')
        GROUP BY 1, 2
        ORDER BY observations DESC, last_at DESC
        LIMIT 40
      `, [days])).rows;
    } catch (err) {
      report.sections.verifierUnknownHistory = { unavailable: err.code || err.message };
    }

    report.sections.newVsLegacyQueue = (await db.query(`
      SELECT
        count(*) FILTER (WHERE last_attempt_at > NOW() - ($2::int * INTERVAL '1 day') AND notes LIKE '%max_buffer_replenishment%')::int AS legacy_touched,
        count(*) FILTER (WHERE last_attempt_at > NOW() - ($2::int * INTERVAL '1 day') AND notes LIKE '%max_buffer_replenishment%' = false)::int AS non_legacy_touched,
        count(*) FILTER (WHERE notes LIKE '%discovery:%' AND last_attempt_at > NOW() - ($2::int * INTERVAL '1 day'))::int AS with_discovery_provenance
      FROM scout_unenriched WHERE client_id = $1
    `, [CLIENT_ID, days])).rows[0];

    report.sections.netNewDiscovery = (await db.query(`
      SELECT date_trunc('day', COALESCE(last_attempt_at, NOW()))::date AS day,
        count(*)::int AS queue_rows_first_seen_note
      FROM scout_unenriched
      WHERE client_id = $1 AND source = 'max_buffer_replenishment'
        AND COALESCE(enrichment_attempts, 0) = 0
        AND (notes LIKE '%Discovered by Max-directed Scout%' OR notes LIKE '%discovery:%')
      GROUP BY 1 ORDER BY 1 DESC
      LIMIT 14
    `, [CLIENT_ID])).rows;

    report.sections.cleanInventoryExclusions = (await db.query(`
      SELECT payload->'inventoryExclusions' AS exclusions,
             payload->'exclusionCounts' AS exclusion_counts
      FROM acquisition_outbound_events
      WHERE tenant_id = $1 AND event_type = 'max_outbound_control'
        AND created_at > NOW() - ($2::int * INTERVAL '1 day')
      ORDER BY created_at DESC LIMIT 5
    `, [TENANT_ID, days])).rows;
  });

  console.log(JSON.stringify(report, null, 2));
}

main().catch(err => {
  console.error('[anchor-replenishment-bottleneck-audit]', err.code || err.message);
  process.exit(1);
});