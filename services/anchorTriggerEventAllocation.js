'use strict';

const { TRIGGER_CATEGORIES, HIRING_SHORTAGE_MAX_SHARE } = require('../config/anchorTriggerEventTargeting');

function emptyCounts(allocation = {}) {
  const counts = {};
  for (const key of Object.keys(allocation)) counts[key] = 0;
  return counts;
}

function createAllocator(targeting) {
  const allocation = { ...targeting.triggerCategoryAllocation };
  const assigned = emptyCounts(allocation);
  const overflow = [];
  const seen = new Set();

  function hiringShare(count) {
    if (!count) return 0;
    return assigned[TRIGGER_CATEGORIES.hiring_shortage] / count;
  }

  function canAssign(category, batchCount) {
    if (!Object.hasOwn(allocation, category)) return { ok: false, reason: 'unknown_category' };
    if (assigned[category] >= allocation[category]) return { ok: false, reason: 'category_full' };
    if (category === TRIGGER_CATEGORIES.hiring_shortage) {
      // Strictly below the cap for every delivered batch, partial or final:
      // a share equal to the cap (e.g. 1 of 5 at 20%) is refused.
      const projected = (assigned[category] + 1) / Math.max(1, batchCount + 1);
      if (projected >= targeting.hiringShortageMaxShare - 1e-9) {
        return { ok: false, reason: 'hiring_shortage_cap' };
      }
    }
    return { ok: true };
  }

  function tryAssign(qualifiedRow) {
    const key = qualifiedRow.organizationKey;
    if (!key || seen.has(key)) return { accepted: false, reason: 'duplicate' };
    const category = qualifiedRow.primaryTriggerCategory;
    const batchCount = seen.size;
    const gate = canAssign(category, batchCount);
    if (!gate.ok) {
      if (gate.reason === 'category_full') overflow.push({ ...qualifiedRow, overflowReason: 'category_target_met' });
      return { accepted: false, reason: gate.reason };
    }
    seen.add(key);
    assigned[category] += 1;
    return { accepted: true, assigned: { ...assigned } };
  }

  function deficits() {
    const out = {};
    for (const [cat, target] of Object.entries(allocation)) {
      const gap = target - (assigned[cat] || 0);
      if (gap > 0) out[cat] = gap;
    }
    return out;
  }

  function snapshot() {
    const qualifiedTotal = seen.size;
    return {
      targetByCategory: { ...allocation },
      qualifiedByCategory: { ...assigned },
      hiringShortageShare: hiringShare(qualifiedTotal),
      hiringShortageCap: targeting.hiringShortageMaxShare,
      qualifiedTotal,
      deficits: deficits(),
      overflowCount: overflow.length,
      complete: Object.keys(deficits()).length === 0 && qualifiedTotal >= targeting.batchSize,
    };
  }

  function outstandingCategories() {
    return Object.entries(deficits()).sort((a, b) => b[1] - a[1]).map(([category, remaining]) => ({ category, remaining }));
  }

  return { tryAssign, snapshot, outstandingCategories, overflow };
}

function reconcileQualifiedBatch(qualifiedRows, targeting) {
  const allocator = createAllocator(targeting);
  const rejected = [];
  const accepted = [];
  for (const row of qualifiedRows || []) {
    const result = allocator.tryAssign(row);
    if (result.accepted) accepted.push(row);
    else rejected.push({ row, reason: result.reason });
  }
  return {
    accepted,
    rejected,
    allocation: allocator.snapshot(),
    outstanding: allocator.outstandingCategories(),
    overflow: allocator.overflow,
  };
}

module.exports = {
  createAllocator,
  reconcileQualifiedBatch,
};