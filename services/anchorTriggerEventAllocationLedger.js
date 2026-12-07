'use strict';

/**
 * Pure mission-level allocation ledger: delivered batch + inventory_pending promotion.
 */

const { TRIGGER_CATEGORIES } = require('../config/anchorTriggerEventTargeting');
const { createAllocator } = require('./anchorTriggerEventAllocation');

// Batch order is delivery order: a promoted inventory row joins the delivered
// batch when it is promoted (provenance.promotedAt / deliveredAt), not when it
// was first recorded. Times compare numerically (PostgreSQL returns Date
// objects; String(Date) would order by weekday name). A row with no time sorts
// last, keeping insertion order (sort is stable).
function deliveryTime(row = {}) {
  const raw = row.deliveredAt ?? row.provenance?.promotedAt ?? row.created_at ?? row.admittedAt;
  if (raw == null) return Number.POSITIVE_INFINITY;
  if (typeof raw === 'number') return Number.isFinite(raw) ? raw : Number.POSITIVE_INFINITY;
  const ms = raw instanceof Date ? raw.getTime() : Date.parse(String(raw));
  return Number.isFinite(ms) ? ms : Number.POSITIVE_INFINITY;
}

function sortByCreated(rows) {
  return [...rows].sort((a, b) => {
    const ta = deliveryTime(a);
    const tb = deliveryTime(b);
    if (ta === tb) return 0;
    return ta < tb ? -1 : 1;
  });
}

function rebuildDeliveredBatch(deliveredRows, targeting) {
  const allocator = createAllocator(targeting);
  const accepted = [];
  for (const row of sortByCreated(deliveredRows)) {
    const result = allocator.tryAssign({
      organizationKey: row.organization_key || row.organizationKey,
      primaryTriggerCategory: row.primary_trigger_category || row.primaryTriggerCategory,
    });
    if (result.accepted) accepted.push(row);
  }
  return { allocator, accepted, snapshot: allocator.snapshot() };
}

function promoteInventoryPending(deliveredRows, inventoryRows, targeting) {
  const delivered = [...deliveredRows];
  let { snapshot } = rebuildDeliveredBatch(delivered, targeting);
  const promoted = [];
  const remainingInventory = [];
  for (const row of sortByCreated(inventoryRows)) {
    // A promotion would join the batch now, after every delivered row.
    const asPromoted = { ...row, deliveredAt: Number.MAX_SAFE_INTEGER };
    const trial = [...delivered, asPromoted];
    const next = rebuildDeliveredBatch(trial, targeting);
    const cat = row.primary_trigger_category || row.primaryTriggerCategory;
    if ((next.snapshot.qualifiedByCategory[cat] || 0) > (snapshot.qualifiedByCategory[cat] || 0)
      && next.snapshot.qualifiedTotal === snapshot.qualifiedTotal + 1) {
      delivered.push(asPromoted);
      snapshot = next.snapshot;
      promoted.push(row);
    } else {
      remainingInventory.push(row);
    }
  }
  return { delivered, inventoryPending: remainingInventory, promoted, snapshot };
}

function planCycleAdmissions({ deliveredRows, inventoryRows, newQualifiedRows, targeting }) {
  const base = promoteInventoryPending(deliveredRows, inventoryRows, targeting);
  let delivered = base.delivered.map(r => ({ ...r }));
  const inventoryPending = [...base.inventoryPending];
  const admitted = [];
  const rejected = [];
  const duplicates = [];
  const seen = new Set(delivered.map(r => String(r.organization_key || r.organizationKey || '').toLowerCase()));
  let snapshot = base.snapshot;

  for (const row of newQualifiedRows || []) {
    const key = String(row.organizationKey || '').toLowerCase();
    if (!key || seen.has(key)) {
      duplicates.push({ row, reason: 'duplicate' });
      continue;
    }
    // Joins the batch now: after every recorded and earlier-admitted row.
    const trial = [...delivered, {
      organization_key: key,
      primary_trigger_category: row.primaryTriggerCategory,
      deliveredAt: Number.MAX_SAFE_INTEGER,
    }];
    const next = rebuildDeliveredBatch(trial, targeting);
    const increased = next.snapshot.qualifiedTotal > snapshot.qualifiedTotal;
    if (increased) {
      delivered.push({ organization_key: key, primary_trigger_category: row.primaryTriggerCategory, evidence: row.evidence,
        deliveredAt: Number.MAX_SAFE_INTEGER });
      admitted.push({ ...row, recordKind: 'delivered' });
      seen.add(key);
      snapshot = next.snapshot;
      continue;
    }
    if (row.primaryTriggerCategory === TRIGGER_CATEGORIES.hiring_shortage) {
      const capBlocked = (next.snapshot.qualifiedByCategory[TRIGGER_CATEGORIES.hiring_shortage] || 0)
        === (snapshot.qualifiedByCategory[TRIGGER_CATEGORIES.hiring_shortage] || 0)
        && (snapshot.deficits[TRIGGER_CATEGORIES.hiring_shortage] || 0) > 0;
      if (capBlocked) {
        inventoryPending.push({ organization_key: key, primary_trigger_category: row.primaryTriggerCategory, evidence: row.evidence });
        admitted.push({ ...row, recordKind: 'inventory_pending' });
        seen.add(key);
        continue;
      }
    }
    const cat = row.primaryTriggerCategory;
    if ((snapshot.qualifiedByCategory[cat] || 0) >= (targeting.triggerCategoryAllocation[cat] || 0)) {
      rejected.push({ row, reason: 'category_full' });
    } else {
      rejected.push({ row, reason: 'allocation_blocked' });
    }
  }

  return {
    admitted,
    rejected,
    duplicates,
    snapshot,
    delivered,
    inventoryPending,
    complete: snapshot.complete,
  };
}

module.exports = {
  deliveryTime,
  rebuildDeliveredBatch,
  promoteInventoryPending,
  planCycleAdmissions,
};