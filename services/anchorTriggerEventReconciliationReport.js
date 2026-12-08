'use strict';

const cycleMod = require('./anchorTriggerEventCycle');

async function resolveCycleExecutionWindow(pool, tenantId, cycleId) {
  if (!cycleId) return null;
  const { rows } = await pool.query(
    `SELECT created_at, payload
     FROM acquisition_outbound_events
     WHERE tenant_id = $1
       AND event_type = 'max_outbound_control'
       AND payload->>'cycleId' = $2
     ORDER BY created_at DESC
     LIMIT 1`,
    [String(tenantId), cycleId],
  );
  const row = rows[0];
  if (!row) {
    return { cycleId, found: false, reason: 'max_outbound_control_event_not_found' };
  }
  const payload = row.payload && typeof row.payload === 'object' ? row.payload : {};
  const startedAt = payload.cycleStartedAt || new Date(row.created_at).toISOString();
  const completedAt = payload.cycleCompletedAt || startedAt;
  return {
    cycleId,
    found: true,
    startedAt,
    completedAt,
    eventCreatedAt: new Date(row.created_at).toISOString(),
    source: 'acquisition_outbound_events.max_outbound_control',
    cycleLevelSpendAttribution: false,
    note: 'api_usage_events rows are not keyed by cycleId; usage is scoped to execution window only.',
  };
}

async function buildAnchorTriggerEventReconciliationReport(pool, scope = {}) {
  const tenantId = String(scope.tenantId || '10');
  const missionId = scope.missionId;
  const targetingHash = scope.targetingHash;
  const cycleId = scope.cycleId || null;

  const program = (await pool.query(
    `SELECT * FROM acquisition_outbound_programs
     WHERE tenant_id=$1 AND mode<>'revoked' ORDER BY authorized_at DESC LIMIT 1`,
    [tenantId],
  )).rows[0];
  const source = program
    ? (await pool.query('SELECT * FROM acquisition_missions WHERE tenant_id=$1 AND id=$2',
      [tenantId, missionId])).rows[0]
    : null;

  const ledgerByKind = (await pool.query(
    `SELECT record_kind, primary_trigger_category, count(*)::int AS n
     FROM anchor_trigger_event_records
     WHERE tenant_id=$1 AND mission_id=$2 AND targeting_hash=$3 AND invalidated_at IS NULL
     GROUP BY record_kind, primary_trigger_category ORDER BY 1, 2`,
    [tenantId, missionId, targetingHash],
  )).rows;

  const cycleRows = cycleId
    ? (await pool.query(
      `SELECT CASE WHEN cycle_id=$4 AND provenance->>'promotionCycleId' IS NOT NULL
                     THEN 'inventory_pending' ELSE record_kind END AS record_kind,
              record_kind AS current_record_kind, organization_key, primary_trigger_category, reason,
              created_at, invalidated_at, cycle_id AS origin_cycle_id,
              provenance->>'promotionCycleId' AS promotion_cycle_id
       FROM anchor_trigger_event_records
       WHERE tenant_id=$1 AND mission_id=$2 AND targeting_hash=$3
         AND (cycle_id=$4 OR provenance->>'promotionCycleId'=$4)
       ORDER BY created_at`,
      [tenantId, missionId, targetingHash, cycleId],
    )).rows
    : [];

  const invalidated = (await pool.query(
    `SELECT count(*)::int AS n FROM anchor_trigger_event_records
     WHERE tenant_id=$1 AND mission_id=$2 AND targeting_hash=$3 AND invalidated_at IS NOT NULL`,
    [tenantId, missionId, targetingHash],
  )).rows[0].n;

  const executionWindow = await resolveCycleExecutionWindow(pool, tenantId, cycleId);

  let apiUsage = [];
  let providerUsageScope = { mode: 'none', reason: 'cycle_id_required_for_execution_window' };
  const budgetScope = 'anchor_trigger_event_research';
  if (cycleId) {
    const { rows: cycleScoped } = await pool.query(
      `SELECT provider, operation, count(*)::int AS calls,
              coalesce(sum(coalesce(estimated_usd, reserved_usd)), 0)::numeric AS usd_sum
       FROM api_usage_events
       WHERE tenant_id = $1::int
         AND usage->>'budgetScope' = $2
         AND usage->>'cycleId' = $3
       GROUP BY provider, operation
       ORDER BY provider, operation`,
      [Number(tenantId), budgetScope, cycleId],
    );
    if (cycleScoped.length) {
      apiUsage = cycleScoped;
      providerUsageScope = {
        mode: 'cycle_budget_metadata',
        budgetScope,
        cycleId,
        cycleLevelSpendAttribution: true,
      };
    }
  }
  if (!apiUsage.length && executionWindow?.found) {
    const { rows } = await pool.query(
      `SELECT provider, operation, count(*)::int AS calls,
              coalesce(sum(coalesce(estimated_usd, reserved_usd)), 0)::numeric AS usd_sum
       FROM api_usage_events
       WHERE tenant_id = $1::int
         AND created_at >= $2::timestamptz
         AND created_at <= $3::timestamptz
       GROUP BY provider, operation
       ORDER BY provider, operation`,
      [Number(tenantId), executionWindow.startedAt, executionWindow.completedAt],
    );
    apiUsage = rows;
    providerUsageScope = {
      mode: 'execution_window_fallback',
      startedAt: executionWindow.startedAt,
      completedAt: executionWindow.completedAt,
      cycleLevelSpendAttribution: false,
      note: 'Fallback when cycle-scoped budget metadata is unavailable.',
    };
  }

  // Provider spend recorded in this cycle's execution window that is NOT bound to
  // the cycle's authorized budget scope (for example a legacy Places path running
  // outside the admission). Cycle-scoped rows alone would hide it, so surface it
  // explicitly; any such row means the $2 ceiling was not the whole story.
  let unscopedWindowUsage = [];
  if (cycleId && executionWindow?.found) {
    const { rows } = await pool.query(
      `SELECT provider, operation, count(*)::int AS calls,
              coalesce(sum(coalesce(estimated_usd, reserved_usd)), 0)::numeric AS usd_sum
       FROM api_usage_events
       WHERE tenant_id = $1::int
         AND created_at >= $2::timestamptz
         AND created_at <= $3::timestamptz
         AND provider IN ('serpapi', 'google_places', 'hunter', 'prospeo', 'bouncer')
         AND (usage->>'budgetScope' IS DISTINCT FROM $4 OR usage->>'cycleId' IS DISTINCT FROM $5)
       GROUP BY provider, operation
       ORDER BY provider, operation`,
      [Number(tenantId), executionWindow.startedAt, executionWindow.completedAt, budgetScope, cycleId],
    );
    unscopedWindowUsage = rows;
  }

  const outbound = (await pool.query(
    `SELECT count(*) FILTER (WHERE i.status = 'sent')::int AS sent_items,
            count(*) FILTER (WHERE i.status IN ('pending','attempted','uncertain'))::int AS prepared_items,
            count(*) FILTER (WHERE e.status IN ('open','executing'))::int AS open_envelopes
     FROM acquisition_outbound_envelopes e
     LEFT JOIN acquisition_outbound_items i ON i.envelope_id = e.id AND i.tenant_id = e.tenant_id
     WHERE e.tenant_id=$1`,
    [tenantId],
  )).rows[0];

  let maxReporting = null;
  if (source) {
    const { resolveTriggerEventTargeting, targetingStrategyHash } = require('../packages/acquisition-mission/AnchorTriggerEventTargeting');
    if (targetingStrategyHash(resolveTriggerEventTargeting(source)) === targetingHash) {
      maxReporting = await cycleMod.buildMaxTriggerEventReporting(pool, source);
    }
  }

  // Delivered excludes pending inventory, including rows the next
  // reconciliation would promote (counted in the projected qualifiedTotal).
  const deliveredQualified = maxReporting?.fulfillment?.deliveredQualified
    ?? maxReporting?.allocation?.qualifiedTotal ?? null;
  const inventoryPendingCount = Array.isArray(maxReporting?.inventoryPending)
    ? maxReporting.inventoryPending.length
    : ledgerByKind.filter(r => r.record_kind === 'inventory_pending')
      .reduce((s, r) => s + r.n, 0);

  return {
    scope: { tenantId, missionId, targetingHash, cycleId },
    program: program ? { id: program.id, mode: program.mode, source_mission_id: program.source_mission_id } : null,
    executionWindow,
    ledgerByKind,
    cycleScopedRows: cycleRows,
    invalidatedCount: invalidated,
    fulfillment: {
      deliveredQualifiedOrganizations: deliveredQualified,
      inventoryPendingNotCountedInDelivered: inventoryPendingCount,
      promotablePendingInventory: maxReporting?.fulfillment?.promotablePending ?? null,
      projectedQualifiedTotal: maxReporting?.allocation?.qualifiedTotal ?? null,
      missionComplete: maxReporting?.complete ?? false,
      missionCompleteDelivered: maxReporting?.fulfillment?.deliveredComplete ?? null,
      categoryDeficits: maxReporting?.allocation?.deficits ?? null,
      hiringShortageShare: maxReporting?.allocation?.hiringShortageShare ?? null,
    },
    providerUsageScope,
    providerUsage: apiUsage,
    unscopedWindowUsage,
    providerSpendFullyScoped: Boolean(cycleId && executionWindow?.found) ? unscopedWindowUsage.length === 0 : null,
    outboundInvariants: outbound,
    triggerEventResearchObjectives: maxReporting?.triggerEventResearch || null,
  };
}

module.exports = {
  buildAnchorTriggerEventReconciliationReport,
  resolveCycleExecutionWindow,
};