'use strict';

const { TRIGGER_CATEGORIES } = require('../config/anchorTriggerEventTargeting');
const { createAllocator } = require('./anchorTriggerEventAllocation');

function keyOf(row) {
  return row.organization_key || row.organizationKey;
}

function categoryOf(row) {
  return row.primary_trigger_category || row.primaryTriggerCategory;
}

function isHiring(row) {
  return categoryOf(row) === TRIGGER_CATEGORIES.hiring_shortage;
}

function rebuildDeliveredBatch(deliveredRows, targeting) {
  const allocator = createAllocator(targeting);
  const accepted = [];
  // Rebuild the denominator first. The order a now-delivered hiring row was
  // originally discovered must not determine whether the batch is supported.
  const ordered = [...deliveredRows.filter(row => !isHiring(row)), ...deliveredRows.filter(isHiring)];
  for (const row of ordered) {
    const result = allocator.tryAssign({
      organizationKey: keyOf(row),
      primaryTriggerCategory: categoryOf(row),
    });
    if (result.accepted) accepted.push(row);
  }
  return { allocator, accepted, snapshot: allocator.snapshot() };
}

function planCycleAdmissions({ deliveredRows, inventoryRows, newQualifiedRows = [], targeting, canPromote = () => true }) {
  const { allocator } = rebuildDeliveredBatch(deliveredRows, targeting);
  const seen = new Set([...deliveredRows, ...inventoryRows].map(keyOf));
  const admitted = [];
  const promoted = [];
  const rejected = [];
  const duplicates = [];

  function admit(row) {
    const key = keyOf(row);
    if (!key || seen.has(key)) {
      duplicates.push({ row, reason: 'duplicate' });
      return;
    }
    const result = allocator.tryAssign(row);
    if (result.accepted || result.reason === 'hiring_shortage_cap') {
      seen.add(key);
      admitted.push({ ...row, recordKind: result.accepted ? 'delivered' : 'inventory_pending' });
    } else {
      rejected.push({ row, reason: result.reason });
    }
  }

  for (const row of newQualifiedRows.filter(row => !isHiring(row))) admit(row);
  for (const row of inventoryRows) {
    if (canPromote(row) && allocator.tryAssign({
      organizationKey: keyOf(row),
      primaryTriggerCategory: categoryOf(row),
    }).accepted) promoted.push(row);
  }
  for (const row of newQualifiedRows.filter(isHiring)) admit(row);

  const snapshot = allocator.snapshot();
  return { admitted, promoted, rejected, duplicates, snapshot, complete: snapshot.complete };
}

module.exports = { rebuildDeliveredBatch, planCycleAdmissions };
