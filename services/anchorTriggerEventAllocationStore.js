'use strict';

const { hash } = require('../packages/acquisition-mission/DailyOutboundPolicy');
const { resolveTriggerEventTargeting, targetingStrategyHash } = require('../packages/acquisition-mission/AnchorTriggerEventTargeting');
const { qualifyTriggerEventCandidate } = require('./anchorTriggerEventQualification');
const { planCycleAdmissions } = require('./anchorTriggerEventAllocationLedger');

const LOCK_NS = 'anchor_trigger_event_allocation';

function fail(code) {
  const err = new Error(code);
  err.code = code;
  throw err;
}

async function assertSchema(db) {
  try {
    await db.query(`SELECT id,tenant_id,mission_id,targeting_hash,record_kind,organization_key,solicitation_id,
      primary_trigger_category,evidence,provenance,cycle_id,reason,created_at,invalidated_at
      FROM anchor_trigger_event_records LIMIT 0`);
  } catch {
    fail('anchor_trigger_allocation_schema_missing');
  }
}

function missionIdentity(source) {
  const payload = source?.payload || source || {};
  const missionId = source?.id || payload.id;
  const targeting = resolveTriggerEventTargeting(source);
  if (!missionId || !targeting) fail('anchor_trigger_targeting_unavailable');
  return {
    tenantId: String(payload.tenantId || source?.tenant_id || '10'),
    missionId,
    targeting,
    targetingHash: targetingStrategyHash(targeting),
    parentMissionId: payload.predecessorMissionId || null,
    authorizationEvidence: payload.authorizationEvidence || null,
  };
}

async function loadActiveRecords(db, identity) {
  const { rows } = await db.query(`SELECT * FROM anchor_trigger_event_records
    WHERE tenant_id=$1 AND mission_id=$2 AND targeting_hash=$3 AND invalidated_at IS NULL
    ORDER BY created_at ASC`, [identity.tenantId, identity.missionId, identity.targetingHash]);
  return rows;
}

function partitionRecords(rows) {
  const delivered = [];
  const inventoryPending = [];
  const rejected = [];
  const duplicates = [];
  let procurementCount = 0;
  for (const row of rows) {
    const evidence = row.evidence || {};
    if (evidence.discoveryChannel === 'government_procurement' || evidence.discoverySource === 'government_procurement') {
      procurementCount += 1;
    }
    if (row.record_kind === 'delivered') delivered.push(row);
    else if (row.record_kind === 'inventory_pending') inventoryPending.push(row);
    else if (row.record_kind === 'rejected') rejected.push(row);
    else if (row.record_kind === 'duplicate') duplicates.push(row);
  }
  return { delivered, inventoryPending, rejected, duplicates, procurementCount };
}

async function loadMissionAllocationState(db, source) {
  const identity = missionIdentity(source);
  await assertSchema(db);
  const rows = await loadActiveRecords(db, identity);
  const parts = partitionRecords(rows);
  const ledger = require('./anchorTriggerEventAllocationLedger');
  const { snapshot, promoted } = ledger.promoteInventoryPending(
    parts.delivered, parts.inventoryPending, identity.targeting,
  );
  // Delivered-only batch: the authority for objective deficits. Pending
  // inventory (even rows the next reconciliation would promote) never reduces
  // what Max asks Scout to research.
  const deliveredAllocation = ledger.rebuildDeliveredBatch(parts.delivered, identity.targeting).snapshot;
  // `allocation.qualifiedTotal` is the projected batch: it already counts
  // inventory_pending rows that the next reconciliation will promote. Delivered
  // and pending are reported separately so neither completion nor fulfillment
  // presents a pending row as a delivered organization.
  const fulfillment = {
    deliveredQualified: deliveredAllocation.qualifiedTotal,
    pendingAllocation: parts.inventoryPending.length,
    promotablePending: promoted.length,
    projectedQualifiedTotal: snapshot.qualifiedTotal,
    batchSize: Number(identity.targeting?.batchSize || 0) || null,
    projectedComplete: snapshot.complete === true,
    deliveredComplete: deliveredAllocation.complete === true,
  };
  return {
    missionRevisionId: identity.missionId,
    parentMissionId: identity.parentMissionId,
    targetingStrategyHash: identity.targetingHash,
    authorizationProvenance: identity.authorizationEvidence,
    allocation: snapshot,
    deliveredAllocation,
    organizations: parts.delivered.map(r => ({
      organizationKey: r.organization_key,
      primaryTriggerCategory: r.primary_trigger_category,
      evidence: r.evidence,
      provenance: r.provenance,
      cycleId: r.cycle_id,
      admittedAt: r.created_at,
    })),
    inventoryPending: parts.inventoryPending,
    rejectedCount: parts.rejected.length,
    duplicateCount: parts.duplicates.length,
    governmentProcurementDiscovered: parts.procurementCount,
    complete: snapshot.complete,
    fulfillment,
    outboundDisabled: true,
  };
}

function recordId(parts) {
  return hash(parts);
}

async function insertRecord(client, row) {
  await client.query(`INSERT INTO anchor_trigger_event_records
    (id,tenant_id,mission_id,targeting_hash,record_kind,organization_key,solicitation_id,primary_trigger_category,
     evidence,provenance,cycle_id,reason)
    VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9::jsonb,$10::jsonb,$11,$12) ON CONFLICT (id) DO NOTHING`, [
    row.id, row.tenantId, row.missionId, row.targetingHash, row.recordKind, row.organizationKey || null,
    row.solicitationId || null, row.primaryTriggerCategory || null, JSON.stringify(row.evidence || {}),
    JSON.stringify(row.provenance || {}), row.cycleId || null, row.reason || null,
  ]);
}

async function reconcileInventoryPromotions(client, identity) {
  const existing = await loadActiveRecords(client, identity);
  const parts = partitionRecords(existing);
  const { promoted } = require('./anchorTriggerEventAllocationLedger').promoteInventoryPending(
    parts.delivered, parts.inventoryPending, identity.targeting,
  );
  for (const row of promoted) {
    // promotedAt orders the row in the delivered batch by delivery time.
    await client.query(`UPDATE anchor_trigger_event_records SET record_kind='delivered',
        provenance = coalesce(provenance, '{}'::jsonb) || jsonb_build_object('promotedAt', now())
      WHERE tenant_id=$1 AND mission_id=$2 AND organization_key=$3
        AND record_kind='inventory_pending' AND invalidated_at IS NULL`, [
      identity.tenantId, identity.missionId, row.organization_key || row.organizationKey,
    ]);
  }
}

async function processTriggerEventResearchCycle(db, { source, cycleId, candidates = [] }) {
  const identity = missionIdentity(source);
  const client = await db.connect();
  try {
    await client.query('BEGIN');
    await assertSchema(client);
    await client.query(`SELECT pg_advisory_xact_lock(hashtextextended($1, 0))`, [`${LOCK_NS}:${identity.missionId}`]);
    await reconcileInventoryPromotions(client, identity);
    const existing = await loadActiveRecords(client, identity);
    const parts = partitionRecords(existing);
    const qualifiedRows = [];
    const rejectedRows = [];
    for (const candidate of candidates) {
      const result = qualifyTriggerEventCandidate(candidate, {
        targeting: identity.targeting,
        missionCities: identity.targeting.geography.cities,
        missionRevisionId: identity.missionId,
      });
      if (!result.qualified) {
        rejectedRows.push({ candidate, reason: result.reason, evidence: result.evidence || null });
        continue;
      }
      qualifiedRows.push(result);
    }
    const plan = planCycleAdmissions({
      deliveredRows: parts.delivered,
      inventoryRows: parts.inventoryPending,
      newQualifiedRows: qualifiedRows,
      targeting: identity.targeting,
    });
    for (const dup of plan.duplicates) {
      await insertRecord(client, {
        id: recordId(['duplicate', identity.missionId, dup.row.organizationKey, cycleId]),
        tenantId: identity.tenantId,
        missionId: identity.missionId,
        targetingHash: identity.targetingHash,
        recordKind: 'duplicate',
        organizationKey: dup.row.organizationKey,
        primaryTriggerCategory: dup.row.primaryTriggerCategory,
        evidence: dup.row.evidence || {},
        provenance: { cycleId, reason: dup.reason },
        cycleId,
        reason: dup.reason,
      });
    }
    for (const rej of plan.rejected) {
      await insertRecord(client, {
        id: recordId(['rejected', identity.missionId, rej.row.organizationKey, cycleId, rej.reason]),
        tenantId: identity.tenantId,
        missionId: identity.missionId,
        targetingHash: identity.targetingHash,
        recordKind: 'rejected',
        organizationKey: rej.row.organizationKey,
        primaryTriggerCategory: rej.row.primaryTriggerCategory,
        evidence: rej.row.evidence || {},
        provenance: { cycleId, reason: rej.reason },
        cycleId,
        reason: rej.reason,
      });
    }
    for (const prior of rejectedRows) {
      const key = prior.candidate.organizationKey || prior.candidate.name;
      await insertRecord(client, {
        id: recordId(['rejected', identity.missionId, key, cycleId, prior.reason]),
        tenantId: identity.tenantId,
        missionId: identity.missionId,
        targetingHash: identity.targetingHash,
        recordKind: 'rejected',
        organizationKey: key,
        evidence: prior.evidence || {},
        provenance: { cycleId, reason: prior.reason },
        cycleId,
        reason: prior.reason,
      });
    }
    for (const row of plan.admitted) {
      const sol = row.evidence?.procurement?.solicitationId || row.solicitationId || null;
      await insertRecord(client, {
        id: recordId(['admitted', identity.missionId, row.organizationKey, row.recordKind]),
        tenantId: identity.tenantId,
        missionId: identity.missionId,
        targetingHash: identity.targetingHash,
        recordKind: row.recordKind,
        organizationKey: row.organizationKey,
        solicitationId: sol,
        primaryTriggerCategory: row.primaryTriggerCategory,
        evidence: row.evidence || {},
        provenance: { cycleId, missionRevisionId: identity.missionId },
        cycleId,
      });
    }
    await client.query('COMMIT');
    const state = await loadMissionAllocationState(db, source);
    return {
      cycleId,
      admitted: plan.admitted.length,
      rejected: plan.rejected.length + rejectedRows.length,
      duplicates: plan.duplicates.length,
      allocation: state.allocation,
      complete: state.complete,
      fulfillment: state.fulfillment,
      deliveredAllocation: state.deliveredAllocation,
      triggerEventResearch: require('./anchorTriggerEventResearchObjectives').resolveMissionResearchObjectives(source, state.deliveredAllocation),
      outboundDisabled: true,
    };
  } catch (err) {
    try { await client.query('ROLLBACK'); } catch { /* discard */ }
    throw err;
  } finally {
    client.release();
  }
}

async function invalidateOrganization(db, { source, organizationKey, reason }) {
  const identity = missionIdentity(source);
  await db.query(`UPDATE anchor_trigger_event_records SET invalidated_at=now(), reason=COALESCE(reason,$4)
    WHERE tenant_id=$1 AND mission_id=$2 AND organization_key=$3 AND invalidated_at IS NULL`, [
    identity.tenantId, identity.missionId, organizationKey, reason || 'evidence_invalidated',
  ]);
  return loadMissionAllocationState(db, source);
}

module.exports = {
  assertSchema,
  loadMissionAllocationState,
  processTriggerEventResearchCycle,
  invalidateOrganization,
  missionIdentity,
};