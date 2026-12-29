#!/usr/bin/env node
'use strict';

// SPEC-SCOUT-P0-001 read-only Anchor (tenant 10) Scout scorecard and Phase A
// evidence. Runs every query inside one READ ONLY transaction; no provider,
// email, schema or control-row effects. Missing tables are reported, not created.
//
//   node scripts/anchorScoutScorecard.js [--days 7]
//
// Environment flags are reported by name and value only for the reviewed
// non-secret controls below.

const CLIENT_ID = 10;
const CONTROL_FLAGS = [
  'SCOUT_P0_QUEUE_ENABLED',
  'ANCHOR_RESEARCH_PROVIDERS_PAUSED',
  'ANCHOR_EMAIL_RECOVERY_MAINTENANCE',
  'ANCHOR_GOVERNED_OUTBOUND_ENABLED',
  'ANCHOR_GOVERNED_PREPARATION_ENABLED',
  'GOVERNED_OUTBOUND_DURABLE_SCHEDULING_ENABLED',
  'GOVERNED_OUTBOUND_DURABLE_CONTROL_TENANT_IDS',
  'SCOUT_ANCHOR_DISCOVERY_MEMORY_ENABLED',
  'SCOUT_DURABLE_CANDIDATES_ENABLED',
  'ANCHOR_MAX_OUTBOUND_CONTROL_ENABLED',
  'SCOUT_P0_AUTONOMOUS_ENABLED',
  'ANCHOR_GOVERNED_OUTBOUND_SCHEDULER_ENABLED',
];

const QUERIES = {
  // 1, 10: did Scout / enrichment run, and was it blocked, failed or empty?
  agentRuns: `
    SELECT agent_name, action, status, COALESCE(payload->>'reason', error_msg) AS reason,
           count(*)::int AS runs, max(ran_at) AS last_ran_at
      FROM agent_log
     WHERE client_id = $1 AND ran_at > NOW() - ($2::int * INTERVAL '1 day')
       AND agent_name IN ('scout', 'scout_unenriched_enrichment', 'setter_handoff', 'handoff_utility', 'max_outbound_control')
     GROUP BY 1, 2, 3, 4 ORDER BY last_ran_at DESC`,
  // 2, 5, 10: per-day discovery output (empty runs report found=0)
  scoutDaily: `
    SELECT date_trunc('day', ran_at AT TIME ZONE 'America/New_York')::date AS day,
           count(*)::int AS runs,
           count(*) FILTER (WHERE status = 'skipped')::int AS skipped,
           count(*) FILTER (WHERE status = 'failed')::int AS failed
      FROM agent_log
     WHERE client_id = $1 AND agent_name = 'scout' AND ran_at > NOW() - ($2::int * INTERVAL '1 day')
     GROUP BY 1 ORDER BY 1 DESC`,
  // 4: enrichment queue depth and retry state
  enrichmentQueue: `
    SELECT COALESCE(source, 'unknown') AS source,
           count(*)::int AS total,
           count(*) FILTER (WHERE COALESCE(enrichment_attempts, 0) = 0)::int AS never_attempted,
           count(*) FILTER (WHERE COALESCE(enrichment_attempts, 0) BETWEEN 1 AND 2)::int AS retrying,
           count(*) FILTER (WHERE COALESCE(enrichment_attempts, 0) >= 3)::int AS exhausted,
           max(last_attempt_at) AS last_attempt_at
      FROM scout_unenriched WHERE client_id = $1 GROUP BY 1 ORDER BY total DESC`,
  // 3, 9: query coverage, backoff and control-cycle outcomes
  controlEvents: `
    SELECT event_type, COALESCE(payload->>'discoveryBlockedReason', payload->>'reason') AS reason,
           count(*)::int AS events, max(created_at) AS last_at,
           sum(COALESCE((payload->>'netCleanInventoryDelta')::int, 0))::int AS net_clean_delta,
           sum(COALESCE((payload->>'newPromotions')::int, 0))::int AS new_promotions
      FROM acquisition_outbound_events
     WHERE tenant_id = '10' AND created_at > NOW() - ($2::int * INTERVAL '1 day') AND $1::int = 10
     GROUP BY 1, 2 ORDER BY last_at DESC`,
  // P0: per-day control-cycle answer to "did replenishment add qualified inventory?"
  replenishmentDaily: `
    SELECT date_trunc('day', created_at AT TIME ZONE 'America/New_York')::date AS day,
           COALESCE(payload->'replenishment'->>'status', 'not_reported') AS status,
           COALESCE(payload->'replenishment'->>'reason', '') AS reason,
           count(*)::int AS cycles,
           sum(COALESCE((payload->'replenishment'->>'newQualifiedInventory')::int, 0))::int AS new_qualified_inventory,
           sum(COALESCE((payload->'replenishment'->>'newQueueAdmissions')::int, 0))::int AS new_queue_admissions,
           count(*) FILTER (WHERE payload->>'scoutSearchGenerationExhausted' = 'true')::int AS exhausted_generations
      FROM acquisition_outbound_events
     WHERE tenant_id = '10' AND event_type IN ('max_outbound_control', 'scout_queue_outcome','scout_autonomous_outcome') AND $1::int = 10
       AND created_at > NOW() - ($2::int * INTERVAL '1 day')
     GROUP BY 1, 2, 3 ORDER BY 1 DESC, 4 DESC`,
  // Report an explicit abbreviated window separately from observed weekdays.
  queueClosures: `
    SELECT program_id, payload->>'priorRelease' AS release, 'abbreviated' AS status,
      payload->>'closedAt' AS closed_at, payload->'observedDays' AS observed_days,
      payload->'unobservedDays' AS unobserved_days
    FROM acquisition_outbound_events WHERE tenant_id='10' AND $1::int=10
      AND event_type='scout_queue_abbreviated'
      AND created_at > NOW() - ($2::int * INTERVAL '1 day') ORDER BY created_at DESC`,
  // A claim without an outcome is unresolved and must never be reissued.
  queueRecovery: `
    SELECT c.payload->>'day' AS day, c.payload->>'release' AS release,
      CASE WHEN c.event_type='scout_queue_observation' THEN 'observation_only'
        ELSE COALESCE(o.payload->'replenishment'->>'status','unresolved') END AS status,
      COALESCE(o.payload->>'reason',c.payload->>'reason') AS reason, h.id IS NOT NULL AS internal_handoff,
      o.payload->'contactResolution' AS contact_resolution,
      o.payload->'failure' AS failure,
      u.hunter, u.bouncer, u.other_providers, u.held, u.reserved_usd
    FROM acquisition_outbound_events c
    LEFT JOIN acquisition_outbound_events o ON o.tenant_id=c.tenant_id
      AND o.event_type='scout_queue_outcome' AND o.payload->>'fence'=c.payload->>'fence'
    LEFT JOIN acquisition_outbound_events h ON h.tenant_id=c.tenant_id
      AND h.event_type='scout_queue_handoff' AND h.payload->>'fence'=c.payload->>'fence'
    CROSS JOIN LATERAL (
      SELECT count(*) FILTER (WHERE provider='hunter')::int AS hunter,
        count(*) FILTER (WHERE provider='bouncer')::int AS bouncer,
        count(*) FILTER (WHERE provider NOT IN ('hunter','bouncer'))::int AS other_providers,
        count(*) FILTER (WHERE status IN ('reserved','uncertain'))::int AS held,
        COALESCE(sum(reserved_usd),0) AS reserved_usd
      FROM api_usage_events WHERE tenant_id=$1 AND usage->>'budgetScope'='scout_p0_queue_v1'
        AND usage->>'cycleId'=c.payload->>'fence'
    ) u
    WHERE c.tenant_id='10' AND $1::int=10 AND c.event_type IN ('scout_queue_claim','scout_queue_observation')
      AND c.created_at > NOW() - ($2::int * INTERVAL '1 day') ORDER BY c.created_at DESC`,
  autonomousRecovery: `
    SELECT c.payload->>'day' AS day,c.payload->>'release' AS release,
      c.payload->>'authority' AS authority,c.program_id,
      COALESCE(o.payload->'replenishment'->>'status','unresolved') AS status,
      o.payload->>'reason' AS reason,o.payload->'failure' AS failure,
      COALESCE((o.payload->>'netCleanInventoryDelta')::int,0) AS new_qualified_inventory,
      h.id IS NOT NULL AS internal_handoff,u.places,u.hunter,u.bouncer,u.held,u.reserved_usd,
      u.supplemental_hunter,u.supplemental_bouncer,u.estimated_usd,
      (SELECT count(DISTINCT e.payload#>>'{identity,place}')::int FROM acquisition_outbound_events e
        WHERE e.tenant_id=c.tenant_id AND e.event_type='scout_autonomous_candidate'
          AND e.payload->>'fence'=c.payload->>'fence') AS attempted_identities,
      CASE WHEN h.id IS NOT NULL THEN 1 ELSE 0 END AS completed_identities,
      (SELECT coalesce(jsonb_agg(jsonb_build_object('identity',e.payload->'identity',
          'reason',e.payload->'reason','history',e.payload->'history')
          ORDER BY e.created_at,e.id),'[]'::jsonb) FROM acquisition_outbound_events e
        WHERE e.tenant_id=c.tenant_id AND e.payload->>'fence'=c.payload->>'fence'
          AND (e.event_type='scout_autonomous_identity_hold' OR
            (e.event_type='scout_autonomous_candidate_rejected' AND e.payload->>'attempted'='false'))
        ) AS eligibility_exclusions,
      (SELECT coalesce(jsonb_agg(jsonb_build_object('identity',e.payload->'identity',
          'reason',e.payload->'reason','history',e.payload->'history','failure',e.payload->'failure')
          ORDER BY e.created_at,e.id),'[]'::jsonb) FROM acquisition_outbound_events e
        WHERE e.tenant_id=c.tenant_id AND e.event_type='scout_autonomous_candidate_rejected'
          AND e.payload->>'attempted' IS DISTINCT FROM 'false'
          AND e.payload->>'fence'=c.payload->>'fence') AS candidate_rejections
    FROM acquisition_outbound_events c
    LEFT JOIN acquisition_outbound_events o ON o.tenant_id=c.tenant_id AND o.program_id=c.program_id
      AND o.event_type='scout_autonomous_outcome' AND o.payload->>'fence'=c.payload->>'fence'
    LEFT JOIN acquisition_outbound_events h ON h.tenant_id=c.tenant_id AND h.program_id=c.program_id
      AND h.event_type='scout_autonomous_handoff' AND h.payload->>'fence'=c.payload->>'fence'
    CROSS JOIN LATERAL (
      SELECT count(*) FILTER(WHERE provider='google_places')::int places,
        count(*) FILTER(WHERE provider='hunter')::int hunter,
        count(*) FILTER(WHERE provider='bouncer')::int bouncer,
        count(*) FILTER(WHERE provider='hunter' AND usage ? 'successorBudgetRef')::int supplemental_hunter,
        count(*) FILTER(WHERE provider='bouncer' AND usage ? 'successorBudgetRef')::int supplemental_bouncer,
        count(*) FILTER(WHERE status IN ('reserved','uncertain'))::int held,
        coalesce(sum(reserved_usd),0) reserved_usd,sum(estimated_usd) estimated_usd
      FROM api_usage_events WHERE tenant_id=$1 AND usage->>'budgetScope'='scout_p0_autonomous_v1'
        AND usage->>'cycleId'=c.payload->>'fence'
    ) u
    WHERE c.tenant_id='10' AND $1::int=10 AND c.event_type='scout_autonomous_claim'
      AND c.created_at>NOW()-($2::int*INTERVAL '1 day') ORDER BY c.payload->>'day'`,
  // P0: the approved targeting Scout is actually executing
  sourceMission: `
    SELECT m.id, m.payload->'structuredMission'->'market'->'eligibleSubsegments' AS eligible_subsegments,
           m.payload->'structuredMission'->'geography'->'cities' AS cities, m.updated_at
      FROM acquisition_outbound_programs p
      JOIN acquisition_missions m ON m.tenant_id = p.tenant_id AND m.id = p.source_mission_id
     WHERE p.tenant_id = '10' AND p.mode <> 'revoked' AND $1::int = 10 AND $2::int > 0
     ORDER BY p.authorized_at DESC LIMIT 1`,
  // P0: composition of raw queue and prospect inventory by vertical
  compositionByVertical: `
    SELECT 'raw_queue' AS stage, COALESCE(vertical, 'unknown') AS vertical, count(*)::int AS rows,
           count(*) FILTER (WHERE last_attempt_at > NOW() - ($2::int * INTERVAL '1 day'))::int AS active_in_window
      FROM scout_unenriched WHERE client_id = $1 GROUP BY 2
    UNION ALL
    SELECT 'prospects', COALESCE(vertical, 'unknown'), count(*)::int,
           count(*) FILTER (WHERE created_at > NOW() - ($2::int * INTERVAL '1 day'))::int
      FROM prospects WHERE client_id = $1 GROUP BY 2
     ORDER BY 1, 3 DESC`,
  // 6, 7: verified sendable stock and prospects awaiting outreach
  inventory: `
    SELECT count(*)::int AS prospects,
           count(*) FILTER (WHERE created_at > NOW() - ($2::int * INTERVAL '1 day'))::int AS created_in_window,
           count(*) FILTER (WHERE email IS NOT NULL)::int AS with_email,
           count(*) FILTER (WHERE email IS NOT NULL AND email_verified = true
             AND COALESCE(do_not_contact, false) = false)::int AS verified_contactable,
           count(*) FILTER (WHERE COALESCE(do_not_contact, false) = true)::int AS do_not_contact
      FROM prospects WHERE client_id = $1`,
  // 8: first touches by business day
  firstTouches: `
    SELECT date_trunc('day', t.created_at AT TIME ZONE 'America/New_York')::date AS day,
           count(DISTINCT t.prospect_id)::int AS first_touches
      FROM touchpoints t
     WHERE t.client_id = $1 AND t.created_at > NOW() - ($2::int * INTERVAL '1 day')
       AND t.action_type IN ('email_sent', 'sent', 'outbound_email')
       AND NOT EXISTS (SELECT 1 FROM touchpoints p WHERE p.prospect_id = t.prospect_id AND p.client_id = $1
         AND p.action_type IN ('email_sent', 'sent', 'outbound_email') AND p.created_at < t.created_at)
     GROUP BY 1 ORDER BY 1 DESC`,
  // 9: recovery/quarantine singleton (shape only)
  recoveryControl: `
    SELECT maintenance_armed, manifest IS NULL AS manifest_missing, manifest->>'kind' AS manifest_kind
      FROM anchor_email_recovery_control WHERE $1::int = 10 AND $2::int > 0`,
  // Operator holds raised by the control loop
  openHolds: `
    SELECT payload->>'reason' AS reason, status, count(*)::int AS items, max(created_at) AS last_at
      FROM agent_actions
     WHERE client_id = $1 AND action_type = 'scout_replenishment_blocked'
       AND created_at > NOW() - ($2::int * INTERVAL '1 day')
     GROUP BY 1, 2`,
  program: `
    SELECT id, mode, policy->>'dailyCap' AS daily_cap, (policy->>'preparationOnly')::boolean AS preparation_only,
           last_tick_at, last_error
      FROM acquisition_outbound_programs WHERE tenant_id = '10' AND mode <> 'revoked' AND $1::int = 10 AND $2::int > 0
     ORDER BY authorized_at DESC LIMIT 1`,
};

function parseDays(argv) {
  const index = argv.indexOf('--days');
  const days = index >= 0 ? Number(argv[index + 1]) : 7;
  if (!Number.isInteger(days) || days < 1 || days > 60) throw new Error('--days must be an integer from 1 to 60');
  return days;
}

async function collectScorecard(pool, { days = 7, env = process.env } = {}) {
  const client = await pool.connect();
  const report = { tenant: CLIENT_ID, windowDays: days, generatedAt: new Date().toISOString(),
    flags: Object.fromEntries(CONTROL_FLAGS.map(name => [name, env[name] ?? null])),
    revision: env.RENDER_GIT_COMMIT || env.RAILWAY_GIT_COMMIT_SHA || null, sections: {} };
  try {
    await client.query('BEGIN READ ONLY');
    await client.query("SET LOCAL statement_timeout = '15s'");
    for (const [name, sql] of Object.entries(QUERIES)) {
      await client.query(`SAVEPOINT s_${name}`);
      try {
        report.sections[name] = (await client.query(sql, [CLIENT_ID, days])).rows;
        await client.query(`RELEASE SAVEPOINT s_${name}`);
      } catch (error) {
        await client.query(`ROLLBACK TO SAVEPOINT s_${name}`);
        report.sections[name] = { unavailable: error.code || error.message };
      }
    }
  } finally {
    await client.query('ROLLBACK').catch(() => {});
    client.release();
  }
  return report;
}

module.exports = { collectScorecard, QUERIES, CONTROL_FLAGS };

if (require.main === module) {
  const pool = require('../db');
  collectScorecard(pool, { days: parseDays(process.argv.slice(2)) })
    .then(report => { console.log(JSON.stringify(report, null, 2)); process.exit(0); })
    .catch(error => { console.error(`[anchor-scout-scorecard] ${error.message}`); process.exit(1); });
}
