'use strict';

const { SOURCE_TYPES } = require('../packages/max/scoutAcquisition/Types');

function isSerpTriggerWorkload(workload = {}) {
  return workload.source === SOURCE_TYPES.TRIGGER_EVENT_PUBLIC_WEB
    || workload.source === SOURCE_TYPES.GOVERNMENT_PROCUREMENT
    || workload.source === 'government_procurement';
}

function deficitMapFromContext({ triggerEventResearch, allocation } = {}) {
  const map = Object.create(null);
  if (allocation?.deficits && typeof allocation.deficits === 'object') {
    for (const [k, v] of Object.entries(allocation.deficits)) {
      map[k] = Math.max(0, Number(v) || 0);
    }
  }
  for (const o of triggerEventResearch?.objectives || []) {
    if (!o.triggerCategory) continue;
    if (o.remainingCount != null) map[o.triggerCategory] = Math.max(0, Number(o.remainingCount) || 0);
    else if (map[o.triggerCategory] == null) map[o.triggerCategory] = Math.max(0, Number(o.targetCount) || 0);
  }
  return map;
}

/**
 * Fair Serp scheduling: prioritize categories with highest remaining deficits,
 * round-robin across categories/cities/hints, cap total Serp workloads per cycle.
 */
function scheduleTriggerSerpWorkloads(workloads = [], opts = {}) {
  const serpBudget = Math.max(0, Number(opts.serpQueryBudget ?? 8));
  const cycleKey = String(opts.cycleKey ?? '0');
  const deficits = deficitMapFromContext(opts);
  const serp = workloads.filter(isSerpTriggerWorkload);
  const nonSerp = workloads.filter((w) => !isSerpTriggerWorkload(w));

  const eligible = serp.filter((w) => {
    const cat = w.triggerCategory;
    if (!cat) return true;
    const rem = deficits[cat];
    return rem == null || rem > 0;
  });

  const buckets = new Map();
  for (const row of eligible) {
    const cat = row.triggerCategory || 'unknown';
    if (!buckets.has(cat)) buckets.set(cat, []);
    buckets.get(cat).push(row);
  }
  for (const [, list] of buckets) {
    list.sort((a, b) => {
      const cityA = String(a.city || '');
      const cityB = String(b.city || '');
      if (cityA !== cityB) return cityA.localeCompare(cityB);
      return String(a.queryHint || a.concept || '').localeCompare(String(b.queryHint || b.concept || ''));
    });
  }

  const categories = [...buckets.keys()].sort((a, b) => {
    const defA = deficits[a] ?? 0;
    const defB = deficits[b] ?? 0;
    if (defB !== defA) return defB - defA;
    return a.localeCompare(b);
  });
  const rotation = Math.abs([...cycleKey].reduce((h, c) => ((h * 31) + c.charCodeAt(0)) | 0, 0)) % Math.max(1, categories.length);

  const orderedCats = [...categories.slice(rotation), ...categories.slice(0, rotation)];
  const selected = [];
  const deferred = [];
  const indices = Object.fromEntries(orderedCats.map((c) => [c, 0]));

  while (selected.length < serpBudget) {
    let progressed = false;
    for (const cat of orderedCats) {
      if (selected.length >= serpBudget) break;
      const list = buckets.get(cat) || [];
      const idx = indices[cat];
      if (idx >= list.length) continue;
      selected.push(list[idx]);
      indices[cat] = idx + 1;
      progressed = true;
    }
    if (!progressed) break;
  }

  for (const cat of orderedCats) {
    const list = buckets.get(cat) || [];
    const start = indices[cat] || 0;
    for (let i = start; i < list.length; i += 1) deferred.push(list[i]);
  }
  for (const row of serp) {
    if (!eligible.includes(row)) deferred.push(row);
  }

  return {
    workloads: [...nonSerp, ...selected],
    scheduling: {
      serpBudget,
      serpScheduled: selected.length,
      serpDeferred: deferred.length,
      categoriesRepresented: [...new Set(selected.map((w) => w.triggerCategory).filter(Boolean))],
      deficits,
      cycleKey,
    },
  };
}

module.exports = {
  isSerpTriggerWorkload,
  deficitMapFromContext,
  scheduleTriggerSerpWorkloads,
};