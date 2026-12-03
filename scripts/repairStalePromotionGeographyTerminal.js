'use strict';

/**
 * Repair scout_unenriched rows terminalized as outside_geography when the active
 * mission geography actually admits their city (stale clients.service_area promotion).
 *
 * Dry-run (default):
 *   node scripts/repairStalePromotionGeographyTerminal.js
 *
 * Apply (production writes):
 *   node scripts/repairStalePromotionGeographyTerminal.js --confirm-production --apply
 */

require('dotenv').config();

const pool = require('../db');
const { ensureScoutUnenrichedTable } = require('../utils/scoutUnenrichedSchema');
const { loadMissionAdmissionContext } = require('./reconcileLegacyMaxReplenishment');
const {
  planStalePromotionGeographyTerminalRepair,
  archiveQueueTerminalMarker,
  appendGeographyTerminalRepairNote,
} = require('../utils/scoutUnenrichedQueueHygiene');

const CLIENT_ID = 10;

function parseArgs(argv = process.argv.slice(2)) {
  const apply = argv.includes('--apply');
  const confirmProduction = argv.includes('--confirm-production');
  if (argv.includes('--help')) {
    console.log(`Usage: node scripts/repairStalePromotionGeographyTerminal.js [--confirm-production --apply]

Defaults to dry-run. Archives | queue_terminal: → | queue_terminal_archived: and appends
geography_terminal_repair when active mission geography admits the row location.`);
    process.exit(0);
  }
  if (apply && !confirmProduction) {
    throw Object.assign(
      new Error('Refusing writes without --confirm-production.'),
      { code: 'confirm_production_required' },
    );
  }
  return { dryRun: !apply, apply, confirmProduction };
}

async function loadTerminalGeographyRows(db) {
  const { rows } = await db.query(`
    SELECT id, client_id, company, domain, website_url, vertical, location, source, notes,
           enrichment_attempts, last_attempt_at
    FROM scout_unenriched
    WHERE client_id = $1
      AND COALESCE(notes, '') LIKE '%| queue_terminal:%'
      AND COALESCE(notes, '') LIKE '%"reason":"outside_geography"%'
    ORDER BY company ASC, id ASC
  `, [CLIENT_ID]);
  return rows;
}

function planRepair(rows, admissionContext, { dryRun, at = new Date().toISOString(), runId = null }) {
  const plan = {
    dryRun,
    runId: runId || `geography-terminal-repair-${at}`,
    at,
    sourceMissionId: admissionContext.sourceMissionId || null,
    allowedCities: admissionContext.allowedCities || [],
    summary: { repair: 0, skip: 0 },
    repair: [],
    skip: [],
  };

  for (const row of rows) {
    const decision = planStalePromotionGeographyTerminalRepair(row, admissionContext);
    if (!decision.repair) {
      plan.skip.push({ id: row.id, company: row.company, location: row.location, reason: decision.reason });
      plan.summary.skip += 1;
      continue;
    }
    const repairMarker = {
      version: 'geography-terminal-repair-v1',
      at,
      reason: decision.reason,
      priorTerminal: decision.terminalReason,
      allowedCities: decision.allowedCities,
      sourceMissionId: plan.sourceMissionId,
    };
    plan.repair.push({
      id: row.id,
      company: row.company,
      domain: row.domain,
      location: row.location,
      notesAfter: appendGeographyTerminalRepairNote(
        archiveQueueTerminalMarker(row.notes),
        repairMarker,
      ),
      repairMarker,
    });
    plan.summary.repair += 1;
  }

  return plan;
}

async function applyRepair(db, plan) {
  if (plan.dryRun) return { ...plan, applied: false };
  let repaired = 0;
  for (const item of plan.repair) {
    const { rowCount } = await db.query(`
      UPDATE scout_unenriched
      SET notes = $2
      WHERE id = $1
        AND client_id = $3
        AND COALESCE(notes, '') LIKE '%| queue_terminal:%'
        AND COALESCE(notes, '') NOT LIKE '%| geography_terminal_repair:%'
      RETURNING id
    `, [item.id, item.notesAfter, CLIENT_ID]);
    repaired += rowCount;
  }
  return { ...plan, applied: true, appliedCounts: { repaired } };
}

async function run(options = {}) {
  const db = options.db || pool;
  const args = options.args || parseArgs(options.argv);
  await ensureScoutUnenrichedTable();
  const admissionContext = options.admissionContext || await loadMissionAdmissionContext(db);
  const rows = options.rows || await loadTerminalGeographyRows(db);
  const plan = planRepair(rows, admissionContext, { dryRun: args.dryRun });
  if (args.apply) return applyRepair(db, plan);
  return plan;
}

module.exports = {
  CLIENT_ID,
  parseArgs,
  loadTerminalGeographyRows,
  planRepair,
  applyRepair,
  run,
};

if (require.main === module) {
  run({ argv: process.argv.slice(2) })
    .then(report => { console.log(JSON.stringify(report, null, 2)); })
    .catch(err => {
      console.error(`[repairStalePromotionGeographyTerminal] ${err.stack || err.message}`);
      process.exit(err.code === 'confirm_production_required' ? 2 : 1);
    });
}