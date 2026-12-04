'use strict';

/**
 * Read-only Bouncer provenance for Anchor replenishment (tenant 10).
 *
 *   node scripts/diagnoseReplenishmentBouncerProvenance.js
 *   node scripts/diagnoseReplenishmentBouncerProvenance.js --days=3
 *   node scripts/diagnoseReplenishmentBouncerProvenance.js --email=jacob@gopulseforge.com
 */

require('dotenv').config();

const pool = require('../db');

const CLIENT_ID = 10;
const TENANT_ID = '10';

function parseArgs(argv = process.argv.slice(2)) {
  let days = 3;
  let email = null;
  for (const arg of argv) {
    if (arg.startsWith('--days=')) days = Math.max(1, Math.min(30, Number(arg.slice(7)) || 3));
    if (arg.startsWith('--email=')) email = String(arg.slice(8)).trim().toLowerCase();
    if (arg === '--help') {
      console.log(`Usage: node scripts/diagnoseReplenishmentBouncerProvenance.js [--days=N] [--email=addr]`);
      process.exit(0);
    }
  }
  return { days, email };
}

async function diagnose({ days, email, pool: poolOverride }) {
  const db = poolOverride || pool;
  const tenantId = Number(TENANT_ID);
  const params = [days, tenantId];
  let emailFilter = '';
  if (email) {
    params.push(email);
    emailFilter = `AND lower(trim(coalesce(e.usage->>'email', ''))) = $${params.length}`;
  }

  const bouncerEvents = (await db.query(`
    SELECT
      e.id AS api_usage_id,
      e.created_at AS bouncer_at,
      lower(trim(coalesce(e.usage->>'email', ''))) AS email,
      e.agent_name,
      e.operation,
      e.status AS spend_status,
      v.id AS verifier_log_id,
      v.called_at AS verifier_at,
      v.status AS verifier_status,
      v.prospect_id,
      v.duration_ms
    FROM api_usage_events e
    LEFT JOIN LATERAL (
      SELECT vl.id, vl.called_at, vl.status, vl.prospect_id, vl.duration_ms, vl.vendor, vl.email
      FROM verifier_call_log vl
      WHERE vl.vendor = 'bouncer'
        AND lower(vl.email) = lower(trim(coalesce(e.usage->>'email', '')))
        AND vl.called_at BETWEEN e.created_at - interval '5 minutes' AND e.created_at + interval '5 minutes'
      ORDER BY abs(EXTRACT(EPOCH FROM (vl.called_at - e.created_at)))
      LIMIT 1
    ) v ON true
    WHERE e.provider = 'bouncer'
      AND e.tenant_id = $2::int
      AND e.created_at > NOW() - ($1::int * INTERVAL '1 day')
      ${emailFilter}
    ORDER BY e.created_at DESC
  `, params)).rows;

  const enrichedRuns = (await db.query(`
    SELECT id, ran_at, payload
    FROM agent_log
    WHERE client_id = $2
      AND agent_name = 'scout_unenriched_enrichment'
      AND ran_at > NOW() - ($1::int * INTERVAL '1 day')
    ORDER BY ran_at DESC
  `, [days, CLIENT_ID])).rows;

  const prospects = email
    ? (await db.query(`
        SELECT p.id, p.email, p.client_id, p.discovery_method, p.source, p.company_id,
               c.name AS company_name, c.domain, c.location AS company_location, p.created_at
        FROM prospects p
        LEFT JOIN companies c ON c.id = p.company_id
        WHERE lower(p.email) = $1
      `, [email])).rows
    : [];

  const queueMatches = [];
  for (const event of bouncerEvents) {
    const em = event.email;
    if (!em) continue;
    const q = (await db.query(`
      SELECT u.id, u.company, u.domain, u.location, u.vertical, u.enrichment_attempts,
             u.last_attempt_at, u.source,
             substring(u.notes from 1 for 240) AS notes_preview
      FROM scout_unenriched u
      WHERE u.client_id = $1
        AND (
          u.notes ILIKE $2
          OR EXISTS (
            SELECT 1 FROM prospects p
            WHERE p.client_id = $1 AND lower(p.email) = $3
              AND (lower(trim(COALESCE(p.website_url, ''))) LIKE '%' || lower(u.domain) || '%'
                OR p.notes ILIKE '%' || u.id::text || '%')
          )
        )
      ORDER BY u.last_attempt_at DESC NULLS LAST
      LIMIT 5
    `, [CLIENT_ID, `%${em}%`, em])).rows;

    let outcome = null;
    for (const run of enrichedRuns) {
      const outs = (run.payload?.outcomes || []).find(o => String(o.company || '').length > 0);
      const hit = (run.payload?.outcomes || []).find(o => {
        const blob = JSON.stringify(o).toLowerCase();
        return blob.includes(em) || (q.length && String(o.company) === q[0].company);
      });
      if (hit) {
        outcome = { agent_log_id: run.id, ran_at: run.ran_at, outcome: hit };
        break;
      }
    }

    queueMatches.push({
      email: em,
      path: 'scout_unenriched_enrichment → promoteRecord → resolveEmailVerification → verifyEmail',
      bouncer: event,
      queue_rows: q,
      prospect: event.prospect_id
        ? (await db.query(`SELECT id, email, client_id, company_id FROM prospects WHERE id = $1`, [event.prospect_id])).rows[0] || null
        : prospects.find(p => p.email?.toLowerCase() === em) || null,
      enrichment_outcome: outcome,
    });
  }

  return {
    tenantId: TENANT_ID,
    clientId: CLIENT_ID,
    windowDays: days,
    emailFilter: email,
    bouncerCallCount: bouncerEvents.length,
    calls: queueMatches,
    enrichmentRunsInWindow: enrichedRuns.length,
  };
}

async function main() {
  const args = parseArgs(process.argv.slice(2));
  try {
    const report = await diagnose(args);
    console.log(JSON.stringify(report, null, 2));
  } finally {
    await pool.end().catch(() => {});
  }
}

module.exports = { diagnose, parseArgs, CLIENT_ID, TENANT_ID };

if (require.main === module) {
  main().catch(err => {
    console.error(`[diagnoseReplenishmentBouncerProvenance] ${err.stack || err.message}`);
    process.exit(1);
  });
}