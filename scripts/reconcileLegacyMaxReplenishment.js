'use strict';

/**
 * One-time reconciliation for legacy Max buffer replenishment rows in scout_unenriched.
 *
 * Dry-run (default):
 *   node scripts/reconcileLegacyMaxReplenishment.js
 *
 * Apply (production writes):
 *   node scripts/reconcileLegacyMaxReplenishment.js --confirm-production --apply
 */

require('dotenv').config();

const pool = require('../db');
const { normalizeVertical } = require('../utils/normalize');
const {
  isCanonicalEnrichableVertical,
  evaluateReplenishmentAdmission,
  resolveLegacyReconciliationOutcome,
} = require('../utils/replenishmentVertical');
const { ensureScoutUnenrichedTable } = require('../utils/scoutUnenrichedSchema');
const { admissionContextFromConfig } = require('../utils/scoutUnenrichedQueueHygiene');
const { resolveMissionAllowedCities } = require('../utils/missionGeography');

const CLIENT_ID = 10;
const SOURCE = 'max_buffer_replenishment';

function parseArgs(argv = process.argv.slice(2)) {
  const apply = argv.includes('--apply');
  const confirmProduction = argv.includes('--confirm-production');
  if (argv.includes('--help')) {
    console.log(`Usage: node scripts/reconcileLegacyMaxReplenishment.js [--confirm-production --apply]

Defaults to dry-run. Writes require both --confirm-production and --apply.`);
    process.exit(0);
  }
  if (apply && !confirmProduction) {
    throw Object.assign(
      new Error('Refusing writes without --confirm-production.'),
      { code: 'confirm_production_required' }
    );
  }
  return {
    dryRun: !apply,
    apply,
    confirmProduction,
  };
}

function isNonCanonicalVertical(vertical) {
  return !isCanonicalEnrichableVertical(vertical);
}

function parseDiscoveryFromNotes(notes) {
  const text = String(notes || '');
  const match = text.match(/\|\s*discovery:\s*(\{.*?\})\s*(?:\||$)/);
  if (!match) return {};
  try {
    const parsed = JSON.parse(match[1]);
    return parsed && typeof parsed === 'object' ? parsed : {};
  } catch {
    return {};
  }
}

function legacyConceptFromVertical(vertical) {
  const normalized = normalizeVertical(vertical);
  if (!normalized) return null;
  return normalized.replace(/_/g, ' ');
}

function appendReconciliationNote(notes, payload) {
  const base = String(notes || '').trim();
  const marker = ` | legacy_reconciliation: ${JSON.stringify(payload)}`;
  return base ? `${base}${marker}` : marker.trim();
}

function rowToCandidate(row) {
  const discovery = parseDiscoveryFromNotes(row.notes);
  const legacyConcept = legacyConceptFromVertical(row.vertical);
  return {
    id: row.id,
    name: row.company,
    company: row.company,
    website: row.website_url,
    website_url: row.website_url,
    domain: row.domain,
    location: row.location,
    vertical: row.vertical,
    industry: row.vertical,
    businessType: row.businessType || null,
    description: row.description || null,
    snippet: row.snippet || null,
    discoveryQuery: discovery.discoveryQuery || legacyConcept,
    discoveryConcept: discovery.discoveryConcept || legacyConcept,
    discoveryCity: discovery.discoveryCity || row.location,
    discoverySource: discovery.discoverySource || row.source || SOURCE,
  };
}

async function loadMissionAdmissionContext(db) {
  const program = (await db.query(`
    SELECT source_mission_id
    FROM acquisition_outbound_programs
    WHERE tenant_id = $1 AND mode <> 'revoked'
    ORDER BY authorized_at DESC NULLS LAST, id DESC
    LIMIT 1
  `, [String(CLIENT_ID)])).rows[0];

  let missionPayload = {};
  if (program?.source_mission_id) {
    const source = (await db.query(`
      SELECT payload
      FROM acquisition_missions
      WHERE tenant_id = $1 AND id = $2
      LIMIT 1
    `, [String(CLIENT_ID), program.source_mission_id])).rows[0];
    missionPayload = source?.payload && typeof source.payload === 'object' ? source.payload : {};
  }

  const client = (await db.query(`
    SELECT service_area
    FROM clients
    WHERE id = $1
    LIMIT 1
  `, [CLIENT_ID])).rows[0];

  const clientConfig = {
    service_area: Array.isArray(client?.service_area) ? client.service_area : [],
  };

  const admissionContext = admissionContextFromConfig(clientConfig, missionPayload);
  const allowedCities = resolveMissionAllowedCities(admissionContext);

  return {
    ...admissionContext,
    allowedCities,
    sourceMissionId: program?.source_mission_id || null,
  };
}

async function loadLegacyRows(db) {
  const { rows } = await db.query(`
    SELECT id, client_id, company, website_url, domain, vertical, location, source, notes,
           enrichment_attempts, last_attempt_at
    FROM scout_unenriched
    WHERE client_id = $1
      AND source = $2
      AND COALESCE(enrichment_attempts, 0) = 0
    ORDER BY id ASC
  `, [CLIENT_ID, SOURCE]);

  return rows.filter(row => isNonCanonicalVertical(row.vertical));
}

function planLegacyReconciliation(rows, admissionContext, options = {}) {
  const runId = options.runId || `legacy_reconcile_${Date.now()}`;
  const at = options.at || new Date().toISOString();
  const plan = {
    runId,
    at,
    clientId: CLIENT_ID,
    source: SOURCE,
    missionSegment: admissionContext.missionSegment,
    allowedCities: admissionContext.allowedCities
      || resolveMissionAllowedCities(admissionContext),
    sourceMissionId: admissionContext.sourceMissionId || null,
    dryRun: options.dryRun !== false,
    scanned: rows.length,
    canonicalize: [],
    hold: [],
    remove: [],
    summary: {
      scanned: rows.length,
      canonicalize: 0,
      hold: 0,
      remove: 0,
      rejected: {
        outside_geography: 0,
        segment_mismatch: 0,
        contradictory_business_type: 0,
        unclassifiable_vertical: 0,
        suppressed: 0,
        owned_elsewhere: 0,
        insufficient_business_fit: 0,
      },
    },
  };

  for (const row of rows) {
    const candidate = rowToCandidate(row);
    const admission = evaluateReplenishmentAdmission(candidate, admissionContext);
    const decision = resolveLegacyReconciliationOutcome(admission);

    if (decision.outcome === 'canonicalize') {
      const reconciliation = {
        runId,
        at,
        action: 'canonicalized',
        previousVertical: row.vertical,
        canonicalVertical: decision.vertical,
        dryRun: plan.dryRun,
      };
      plan.canonicalize.push({
        id: row.id,
        company: row.company,
        domain: row.domain,
        previousVertical: row.vertical,
        canonicalVertical: decision.vertical,
        notes: appendReconciliationNote(row.notes, reconciliation),
        reconciliation,
      });
      plan.summary.canonicalize += 1;
      continue;
    }

    const reason = decision.reason || 'unclassifiable_vertical';
    plan.summary.rejected[reason] = (plan.summary.rejected[reason] || 0) + 1;

    if (decision.outcome === 'hold') {
      const reconciliation = {
        runId,
        at,
        action: 'hold',
        previousVertical: row.vertical,
        reason,
        detail: decision.detail || null,
        dryRun: plan.dryRun,
      };
      plan.hold.push({
        id: row.id,
        company: row.company,
        domain: row.domain,
        previousVertical: row.vertical,
        reason,
        detail: decision.detail || null,
        reconciliation,
      });
      plan.summary.hold += 1;
      continue;
    }

    const reconciliation = {
      runId,
      at,
      action: 'removed',
      previousVertical: row.vertical,
      reason,
      detail: decision.detail || null,
      dryRun: plan.dryRun,
    };
    plan.remove.push({
      id: row.id,
      company: row.company,
      domain: row.domain,
      website_url: row.website_url,
      location: row.location,
      notes: row.notes,
      client_id: row.client_id,
      previousVertical: row.vertical,
      reason,
      detail: decision.detail || null,
      reconciliation,
    });
    plan.summary.remove += 1;
  }

  return plan;
}

async function applyLegacyReconciliation(db, plan) {
  if (plan.dryRun) {
    return { ...plan, applied: false };
  }

  let canonicalized = 0;
  let removed = 0;

  for (const item of plan.canonicalize) {
    const result = await db.query(`
      UPDATE scout_unenriched
      SET vertical = $1,
          notes = $2
      WHERE id = $3
        AND client_id = $4
        AND source = $5
        AND COALESCE(enrichment_attempts, 0) = 0
        AND vertical = $6
      RETURNING id
    `, [
      item.canonicalVertical,
      item.notes,
      item.id,
      CLIENT_ID,
      SOURCE,
      item.previousVertical,
    ]);
    canonicalized += result.rowCount;
  }

  const { terminalizeEnrichmentQueueRow } = require('../utils/scoutUnenrichedQueueHygiene');
  for (const item of plan.remove) {
    if (await terminalizeEnrichmentQueueRow(db, {
      id: item.id,
      client_id: CLIENT_ID,
      company: item.company,
      domain: item.domain,
      website_url: item.website_url,
      location: item.location,
      vertical: item.previousVertical,
      notes: item.notes,
    }, item.reason, { legacyReconciliation: item.reconciliation })) {
      removed += 1;
    }
  }

  return {
    ...plan,
    applied: true,
    appliedCounts: {
      canonicalized,
      removed,
    },
  };
}

function resolveReconcileCliArgs(options = {}) {
  if (options.args) return options.args;
  const argv = options.argv !== undefined ? options.argv : process.argv.slice(2);
  return parseArgs(argv);
}

async function runLegacyMaxReplenishmentReconciliation(options = {}) {
  const db = options.db || pool;
  const args = resolveReconcileCliArgs(options);
  if (options.skipEnsureTable !== true) {
    await ensureScoutUnenrichedTable();
  }

  const admissionContext = options.admissionContext || await loadMissionAdmissionContext(db);
  const rows = options.rows || await loadLegacyRows(db);
  const plan = planLegacyReconciliation(rows, admissionContext, {
    dryRun: args.dryRun,
    runId: options.runId,
    at: options.at,
  });

  if (args.apply) {
    return applyLegacyReconciliation(db, plan);
  }
  return plan;
}

async function main() {
  if (process.env.RECONCILE_CLI_SELFTEST === '1') {
    const args = resolveReconcileCliArgs({ argv: process.argv.slice(2) });
    console.log(JSON.stringify({ cliResolution: args }));
    return;
  }
  const report = await runLegacyMaxReplenishmentReconciliation({
    argv: process.argv.slice(2),
  });
  console.log(JSON.stringify(report, null, 2));
}

module.exports = {
  CLIENT_ID,
  SOURCE,
  parseArgs,
  isNonCanonicalVertical,
  parseDiscoveryFromNotes,
  rowToCandidate,
  loadLegacyRows,
  loadMissionAdmissionContext,
  planLegacyReconciliation,
  applyLegacyReconciliation,
  resolveLegacyReconciliationOutcome,
  runLegacyMaxReplenishmentReconciliation,
  resolveReconcileCliArgs,
};

if (require.main === module) {
  main().catch(error => {
    console.error(`[reconcileLegacyMaxReplenishment] ${error.stack || error.message}`);
    process.exit(error.code === 'confirm_production_required' ? 2 : 1);
  });
}
