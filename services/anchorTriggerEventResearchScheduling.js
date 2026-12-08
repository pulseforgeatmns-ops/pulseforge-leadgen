'use strict';

const { SOURCE_TYPES } = require('../packages/max/scoutAcquisition/Types');
const { TRIGGER_CATEGORIES } = require('../config/anchorTriggerEventTargeting');

function isSerpTriggerWorkload(workload = {}) {
  return workload.source === SOURCE_TYPES.TRIGGER_EVENT_PUBLIC_WEB
    || workload.source === SOURCE_TYPES.GOVERNMENT_PROCUREMENT
    || workload.source === 'government_procurement';
}

function isProcurementWorkload(workload = {}) {
  return workload.source === SOURCE_TYPES.GOVERNMENT_PROCUREMENT || workload.source === 'government_procurement';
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

function cityKey(value) {
  return String(value || '').toLowerCase()
    .replace(/[,\s]+(?:[a-z]{2}|new hampshire)$/, '')
    .replace(/[^a-z0-9]+/g, ' ')
    .trim();
}

function isPublicWebTriggerWorkload(workload = {}) {
  return workload.source === SOURCE_TYPES.TRIGGER_EVENT_PUBLIC_WEB;
}

// Active purchasing qualifies only through the authoritative procurement lane
// (qualifiesActivePurchasing requires discoveryChannel government_procurement
// and verified solicitation evidence). Public-web results can never satisfy it.
function isPublicWebPurchasingWorkload(workload = {}) {
  return isPublicWebTriggerWorkload(workload)
    && workload.triggerCategory === 'active_purchasing_or_renewal';
}

// A hint is demonstrably low-yield only after repeated searches that returned
// results but never produced a single page-grounded event candidate. Searches
// that failed or returned nothing say nothing about the strategy.
const LOW_YIELD_MIN_SEARCHES = 3;

/**
 * Authorized territory + prior coverage carried on the trigger objective
 * (`triggerEventResearch.geographyCoverage`). Absent → no territory filter and
 * no coverage ordering beyond plan order.
 */
function geographyContext(triggerEventResearch) {
  const geo = triggerEventResearch?.geographyCoverage || {};
  const authorized = (Array.isArray(geo.authorizedCities) ? geo.authorizedCities : [])
    .map(cityKey).filter(Boolean);
  const order = new Map();
  authorized.forEach((key, i) => { if (!order.has(key)) order.set(key, i); });
  const byCity = new Map();
  const byHint = new Map();
  const yieldByHint = new Map();
  for (const row of Array.isArray(geo.searched) ? geo.searched : []) {
    const n = Math.max(0, Number(row.count) || 0);
    if (row.yieldSearches != null) {
      const yk = `${row.triggerCategory}|${String(row.queryHint || '').toLowerCase()}`;
      const agg = yieldByHint.get(yk) || { searches: 0, organic: 0, candidates: 0 };
      agg.searches += Math.max(0, Number(row.yieldSearches) || 0);
      agg.organic += Math.max(0, Number(row.organicResults) || 0);
      agg.candidates += Math.max(0, Number(row.candidates) || 0);
      yieldByHint.set(yk, agg);
    }
    const c = `${row.triggerCategory}|${cityKey(row.city)}`;
    byCity.set(c, (byCity.get(c) || 0) + n);
    const h = `${c}|${String(row.queryHint || '').toLowerCase()}`;
    byHint.set(h, (byHint.get(h) || 0) + n);
  }
  return { authorized: new Set(authorized), order, byCity, byHint, yieldByHint };
}

/**
 * Within one category: least-searched city first (ties → mission city order),
 * least-searched hint first within a city, interleaved so consecutive picks
 * cover different cities before a city's second hint.
 */
function isLowYieldHint(geo, category, hint) {
  const agg = geo.yieldByHint.get(`${category}|${String(hint || '').toLowerCase()}`);
  return Boolean(agg && agg.searches >= LOW_YIELD_MIN_SEARCHES && agg.organic > 0 && agg.candidates === 0);
}

function orderCategoryWorkloads(list, category, geo) {
  const cities = new Map();
  for (const row of list) {
    const key = cityKey(row.city);
    if (!cities.has(key)) cities.set(key, []);
    cities.get(key).push(row);
  }
  const hintCount = (row) => geo.byHint.get(
    `${category}|${cityKey(row.city)}|${String(row.queryHint || row.concept || '').toLowerCase()}`) || 0;
  for (const [, rows] of cities) {
    // Within a city: strategies that have not proven barren first, then least
    // searched, then the objective's vertical-tier order. A barren strategy is
    // demoted, never removed: the city and category stay covered.
    const barren = (row) => (isLowYieldHint(geo, category, row.queryHint || row.concept) ? 1 : 0);
    rows.sort((a, b) => (barren(a) - barren(b)) || (hintCount(a) - hintCount(b))
      || (Number(a.hintRank ?? 0) - Number(b.hintRank ?? 0))
      || String(a.queryHint || a.concept || '').localeCompare(String(b.queryHint || b.concept || '')));
  }
  const cityOrder = [...cities.keys()].sort((a, b) => {
    const ca = geo.byCity.get(`${category}|${a}`) || 0;
    const cb = geo.byCity.get(`${category}|${b}`) || 0;
    if (ca !== cb) return ca - cb;
    const oa = geo.order.has(a) ? geo.order.get(a) : Number.MAX_SAFE_INTEGER;
    const ob = geo.order.has(b) ? geo.order.get(b) : Number.MAX_SAFE_INTEGER;
    if (oa !== ob) return oa - ob;
    return a.localeCompare(b);
  });
  const out = [];
  for (let round = 0; out.length < list.length; round += 1) {
    for (const key of cityOrder) {
      const row = cities.get(key)[round];
      if (row) out.push(row);
    }
  }
  return out;
}

/**
 * Fair Serp scheduling: prioritize categories with highest remaining deficits,
 * round-robin across categories/cities/hints, cap total Serp workloads per cycle.
 */
function scheduleTriggerSerpWorkloads(workloads = [], opts = {}) {
  const serpBudget = Math.max(0, Number(opts.serpQueryBudget ?? 8));
  const cycleKey = String(opts.cycleKey ?? '0');
  const deficits = deficitMapFromContext(opts);
  // A procurement workload only consumes Serp budget when its live lane runs.
  // With the lane off it makes no provider call, so it must not take one of
  // the shared query slots (it would be scheduled, count as a workload, and
  // silently reduce the cycle's real searches). `procurementLive` omitted keeps
  // the historical behavior for callers that do not know the lane state.
  const procurementLaneOff = opts.procurementLive === false;
  // A Serp workload without a trigger category is the generic city x concept
  // expansion (e.g. "academy Manchester NH"): the snippet screen needs a
  // category, so it can never yield a trigger candidate yet it spends a shared
  // query (or, for the procurement source, takes a slot without making one).
  const uncategorized = workloads.filter((w) => isSerpTriggerWorkload(w) && !w.triggerCategory);
  // Public-web purchasing queries can never qualify (active purchasing qualifies only through
  // the authoritative procurement lane), so they take no scarce capacity: always deferred,
  // whether or not the procurement lane is live. The purchasing deficit and mission allocation
  // are untouched (deficits are read from the allocation, not from scheduled work).
  const purchasingDeferred = workloads.filter(isPublicWebPurchasingWorkload);
  const procurementDeferred = [
    ...(procurementLaneOff ? workloads.filter(isProcurementWorkload) : []),
    ...purchasingDeferred,
    ...uncategorized,
  ].filter((w, i, all) => all.indexOf(w) === i);
  const serp = workloads.filter((w) => isSerpTriggerWorkload(w) && !procurementDeferred.includes(w));
  const nonSerp = workloads.filter((w) => !isSerpTriggerWorkload(w));

  const geo = geographyContext(opts.triggerEventResearch);
  const outOfTerritory = geo.authorized.size
    ? serp.filter((w) => isPublicWebTriggerWorkload(w) && !geo.authorized.has(cityKey(w.city)))
    : [];
  const eligible = serp.filter((w) => {
    if (outOfTerritory.includes(w)) return false;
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
  for (const [cat, list] of buckets) {
    buckets.set(cat, orderCategoryWorkloads(list, cat, geo));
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

  // A live procurement workload runs up to `procurementQueryWeight` queries
  // (its sub-cap), all inside the shared budget, so it occupies that many slots.
  const procurementWeight = Math.max(1, Number(opts.procurementQueryWeight) || 1);
  const costOf = (row) => (isProcurementWorkload(row) ? procurementWeight : 1);
  let slotsUsed = 0;
  while (slotsUsed < serpBudget) {
    let progressed = false;
    for (const cat of orderedCats) {
      const list = buckets.get(cat) || [];
      const idx = indices[cat];
      if (idx >= list.length) continue;
      const cost = costOf(list[idx]);
      if (slotsUsed + cost > serpBudget) continue;
      selected.push(list[idx]);
      slotsUsed += cost;
      indices[cat] = idx + 1;
      progressed = true;
      if (slotsUsed >= serpBudget) break;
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
  deferred.push(...procurementDeferred);

  return {
    workloads: [...nonSerp, ...selected],
    scheduling: {
      serpBudget,
      serpScheduled: selected.length,
      serpSlotsUsed: slotsUsed,
      serpDeferred: deferred.length,
      categoriesRepresented: [...new Set(selected.map((w) => w.triggerCategory).filter(Boolean))],
      citiesRepresented: [...new Set(selected.filter(isPublicWebTriggerWorkload).map((w) => w.city).filter(Boolean))],
      authorizedCities: geo.authorized.size ? [...geo.authorized] : null,
      outOfTerritoryDeferred: outOfTerritory.length,
      procurementLaneDeferred: procurementDeferred.filter(isProcurementWorkload).length,
      purchasingPublicWebDeferred: purchasingDeferred.length,
      lowYieldDemoted: selected.filter((w) => isPublicWebTriggerWorkload(w)
        && isLowYieldHint(geo, w.triggerCategory, w.queryHint || w.concept)).length,
      uncategorizedDeferred: uncategorized.length,
      publicWebPurchasingDeferred: purchasingDeferred.length,
      deficits,
      cycleKey,
    },
  };
}

module.exports = {
  cityKey,
  isSerpTriggerWorkload,
  isPublicWebPurchasingWorkload,
  LOW_YIELD_MIN_SEARCHES,
  deficitMapFromContext,
  scheduleTriggerSerpWorkloads,
};