'use strict';

const { hash } = require('../packages/acquisition-mission/DailyOutboundPolicy');
const { resolveTriggerEventTargeting, normalizeTargetingStrategy, targetingStrategyHash } = require('../packages/acquisition-mission/AnchorTriggerEventTargeting');
const { qualifyTriggerEventCandidate } = require('./anchorTriggerEventQualification');
const { planCycleAdmissions, rebuildDeliveredBatch, promoteInventoryPending } = require('./anchorTriggerEventAllocationLedger');
const { inspectCrossChannelIdentity } = require('./scoutCrossChannelIdentity');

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
  const researchOnly = payload.researchOnly === true && payload.outboundEligible === false;
  const targeting = resolveTriggerEventTargeting(source) || (researchOnly
    ? normalizeTargetingStrategy({ enabled: true, geography: { cities: payload.structuredMission?.geography?.cities } }) : null);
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
    ORDER BY created_at ASC, id ASC`, [identity.tenantId, identity.missionId, identity.targetingHash]);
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
  const { snapshot, accepted } = rebuildDeliveredBatch(parts.delivered, identity.targeting);
  const promotablePending = promoteInventoryPending(parts.delivered, parts.inventoryPending, identity.targeting,
    row => row.provenance?.researchOnly !== true && qualifyTriggerEventCandidate({ triggerEvidence: row.evidence, vertical: row.evidence?.vertical,
      primaryTriggerCategory: row.primary_trigger_category }, { targeting: identity.targeting }).qualified).promoted.length;
  const fulfillment = {
    deliveredQualified: snapshot.qualifiedTotal,
    pendingAllocation: parts.inventoryPending.length,
    promotablePending,
    deliveredComplete: snapshot.complete,
  };
  return {
    missionRevisionId: identity.missionId,
    parentMissionId: identity.parentMissionId,
    targetingStrategyHash: identity.targetingHash,
    authorizationProvenance: identity.authorizationEvidence,
    allocation: { ...snapshot, deliveredTotal: snapshot.qualifiedTotal, inventoryPending: parts.inventoryPending.length },
    deliveredAllocation: snapshot,
    organizations: accepted.map(r => ({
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
  const { rowCount } = await client.query(`INSERT INTO anchor_trigger_event_records
    (id,tenant_id,mission_id,targeting_hash,record_kind,organization_key,solicitation_id,primary_trigger_category,
     evidence,provenance,cycle_id,reason)
    VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9::jsonb,$10::jsonb,$11,$12) ON CONFLICT (id) DO NOTHING`, [
    row.id, row.tenantId, row.missionId, row.targetingHash, row.recordKind, row.organizationKey || null,
    row.solicitationId || null, row.primaryTriggerCategory || null, JSON.stringify(row.evidence || {}),
    JSON.stringify(row.provenance || {}), row.cycleId || null, row.reason || null,
  ]);
  return rowCount === 1;
}

function countBy(rows, reasonOf) {
  const out = {};
  for (const row of rows) {
    const key = reasonOf(row) || 'unspecified';
    out[key] = (out[key] || 0) + 1;
  }
  return out;
}

// One accountable disposition per candidate evaluated this cycle:
// qualified (delivered), deferred (inventory pending), rejected, or duplicate.
function summarizeQualification({ candidates, rejectedRows, plan, promoted }) {
  const urlOf = (row) => row?.evidence?.evidenceUrl || row?.candidate?.triggerEvidence?.evidenceUrl || null;
  const dispositions = [
    ...rejectedRows.map(row => ({ url: urlOf(row) || row.candidate?.triggerEvidence?.evidenceUrl || null,
      stage: 'qualification', disposition: 'rejected', reason: row.reason,
      ...(row.crossChannel ? { crossChannel: row.crossChannel } : {}) })),
    ...plan.rejected.map(row => ({ url: urlOf(row.row), stage: 'allocation', disposition: 'rejected', reason: row.reason })),
    ...plan.duplicates.map(row => ({ url: urlOf(row.row), stage: 'allocation', disposition: 'duplicate', reason: row.reason })),
    ...plan.admitted.map(row => ({ url: urlOf(row), stage: 'allocation',
      disposition: row.recordKind === 'delivered' ? 'qualified' : 'deferred',
      reason: row.recordKind === 'delivered' ? null : 'inventory_pending' })),
  ];
  return {
    evaluated: candidates.length,
    // Dispositions of this cycle's candidates; earlier inventory promoted this
    // cycle is reported separately and never double-counted against them.
    qualified: plan.admitted.filter(row => row.recordKind === 'delivered').length,
    deferred: plan.admitted.filter(row => row.recordKind !== 'delivered').length,
    promotedFromInventory: promoted,
    rejected: rejectedRows.length + plan.rejected.length,
    duplicates: plan.duplicates.length,
    rejectedByReason: countBy([...rejectedRows, ...plan.rejected], row => row.reason),
    duplicatesByReason: countBy(plan.duplicates, row => row.reason),
    dispositions,
  };
}

async function processTriggerEventResearchCycle(db, { source, cycleId, candidates = [], researchOnly = false }) {
  const identity = missionIdentity(source);
  if (source?.payload?.researchOnly === true && !researchOnly) fail('research_only_delivery_forbidden');
  const client = await db.connect();
  try {
    await client.query('BEGIN');
    await assertSchema(client);
    await client.query(`SELECT pg_advisory_xact_lock(hashtextextended($1, 0))`, [`${LOCK_NS}:${identity.missionId}`]);
    const existing = await loadActiveRecords(client, identity);
    const parts = partitionRecords(existing);
    const qualificationContext = {
      targeting: identity.targeting,
      missionCities: identity.targeting.geography.cities,
      missionRevisionId: identity.missionId,
    };
    const qualifiedRows = [];
    const rejectedRows = [];
    for (const candidate of candidates) {
      const result = qualifyTriggerEventCandidate(candidate, qualificationContext);
      if (!result.qualified) {
        rejectedRows.push({ candidate, reason: result.reason, evidence: result.evidence || null });
        continue;
      }
      if (researchOnly) {
        result.evidence.purchasingResponsibility = 'unconfirmed';
        const crossChannel = await inspectCrossChannelIdentity(client, {
          tenantId: identity.tenantId, missionId: identity.missionId,
          organizationName: result.evidence.organizationName,
        });
        if (crossChannel.state !== 'unseen') {
          rejectedRows.push({ candidate, reason: crossChannel.reason, evidence: result.evidence,
            crossChannel });
          continue;
        }
        // The legacy trigger ledger allocates by buyer. A research observation
        // is a facility opportunity, so distinct cities for one buyer must not
        // collapse. Same-city facilities remain one unresolved identity until
        // an independently verified street/location key exists.
        result.canonicalOrganizationKey = result.organizationKey;
        result.organizationKey = `${result.organizationKey}|facility:${result.evidence.facilityLocation.toLowerCase()}`;
      }
      qualifiedRows.push(result);
    }
    const plan = planCycleAdmissions({
      deliveredRows: parts.delivered,
      inventoryRows: parts.inventoryPending,
      canPromote: (row) => {
        const result = row.provenance?.researchOnly === true ? { qualified: false } : qualifyTriggerEventCandidate({
          triggerEvidence: row.evidence,
          vertical: row.evidence?.vertical,
          primaryTriggerCategory: row.primary_trigger_category,
        }, qualificationContext);
        return result.qualified && result.organizationKey === row.organization_key;
      },
      newQualifiedRows: qualifiedRows,
      targeting: identity.targeting,
    });
    if (researchOnly) {
      for (const row of plan.admitted) row.recordKind = 'inventory_pending';
      plan.promoted.length = 0;
    }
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
        provenance: { cycleId, reason: prior.reason,
          ...(prior.crossChannel ? { crossChannel: prior.crossChannel } : {}) },
        cycleId,
        reason: prior.reason,
      });
    }
    let newDelivered = 0;
    let promoted = 0;
    let pendingAllocation = 0;
    for (const row of plan.admitted) {
      const sol = row.evidence?.procurement?.solicitationId || row.solicitationId || null;
      const inserted = await insertRecord(client, {
        id: recordId(['admitted', identity.tenantId, identity.missionId, identity.targetingHash, row.organizationKey, cycleId]),
        tenantId: identity.tenantId,
        missionId: identity.missionId,
        targetingHash: identity.targetingHash,
        recordKind: row.recordKind,
        organizationKey: row.organizationKey,
        solicitationId: sol,
        primaryTriggerCategory: row.primaryTriggerCategory,
        evidence: row.evidence || {},
        provenance: { cycleId, missionRevisionId: identity.missionId, ...(researchOnly ? {
          researchOnly: true, canonicalOrganizationKey: row.canonicalOrganizationKey,
          purchasingResponsibility: 'unconfirmed', facilityIdentityBasis: 'verified_city_only',
        } : {}) },
        cycleId,
        reason: researchOnly ? 'research_only_hold' : null,
      });
      if (inserted && row.recordKind === 'delivered') newDelivered += 1;
      if (inserted && row.recordKind === 'inventory_pending') pendingAllocation += 1;
    }
    for (const row of plan.promoted) {
      const { rowCount } = await client.query(`UPDATE anchor_trigger_event_records
        SET record_kind='delivered', provenance=provenance || jsonb_build_object('promotionCycleId', $2::text, 'promotedAt', now())
        WHERE id=$1 AND record_kind='inventory_pending' AND invalidated_at IS NULL`, [row.id, cycleId]);
      promoted += rowCount;
    }
    const state = await loadMissionAllocationState(client, source);
    await client.query('COMMIT');
    const qualification = summarizeQualification({ candidates, rejectedRows, plan, promoted });
    return {
      cycleId,
      qualification,
      researchOnly,
      researchQualified: researchOnly ? pendingAllocation : 0,
      admitted: newDelivered + promoted,
      newDelivered,
      promoted,
      pendingAllocation,
      rejected: plan.rejected.length + rejectedRows.length,
      duplicates: plan.duplicates.length,
      allocation: state.allocation,
      deliveredAllocation: state.deliveredAllocation,
      fulfillment: state.fulfillment,
      complete: state.complete,
      triggerEventResearch: require('./anchorTriggerEventResearchObjectives').resolveMissionResearchObjectives(source, state.allocation),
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
