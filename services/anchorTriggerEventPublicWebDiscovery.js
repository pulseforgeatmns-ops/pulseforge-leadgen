'use strict';

/**
 * Event-first public-web trigger discovery via SerpAPI, with per-hit source investigation.
 * Places validation is optional (identity/geography), not generic keyword Places search.
 */

const { asText, SOURCE_TYPES } = require('../packages/max/scoutAcquisition/Types');
const { investigateSerpHit } = require('./anchorTriggerEventSourceInvestigation');
const { formatCityState } = require('../packages/scout/coverage/SearchGeography');
const { createResearchFunnel } = require('./anchorTriggerEventResearchFunnel');

const SOURCE_ID = 'trigger_event_public_web';

function buildSerpQuery(workload = {}, searchDefinition = {}) {
  const hint = asText(workload.queryHint || workload.concept);
  const city = asText(workload.city || searchDefinition.geography?.label);
  const state = asText(searchDefinition.geography?.state) || 'NH';
  const cityLabel = city.includes(',') ? city : formatCityState(city, state) || `${city} ${state}`;
  return `${hint} ${cityLabel}`.trim();
}

function serpOperationForWorkload(workload) {
  return workload.source === SOURCE_TYPES.GOVERNMENT_PROCUREMENT
    ? 'procurement_serp_query'
    : 'trigger_event_serp_query';
}

async function discoverTriggerEventSerpWorkload(searchDefinition = {}, opts = {}) {
  const workload = searchDefinition._coverageWorkload || searchDefinition.triggerEventWorkload || {};
  const searchFn = opts.searchFn || require('../lib/serpapi').searchSerpApi;
  const tenantId = searchDefinition.tenantId || '10';
  const query = buildSerpQuery(workload, searchDefinition);
  const operation = serpOperationForWorkload(workload);
  let response;
  try {
    response = await searchFn({
      query,
      num: opts.num || 8,
      tenantId,
      operation,
      coverage: {
        triggerCategory: workload.triggerCategory,
        city: workload.city,
        queryHint: workload.queryHint || workload.concept,
      },
    });
  } catch (err) {
    // A refused or failed search is still a scheduled workload with a reason.
    require('./anchorTriggerEventResearchBudget').getResearchBudgetScope()?.funnel?.recordSearchWorkload({
      workload,
      response: { organicResults: [], requestCount: 0,
        error: { code: err.detail ? `${err.code}:${err.detail}` : (err.code || 'search_refused') } },
    });
    throw err;
  }
  const errors = [];
  if (response?.error) {
    errors.push({ code: response.error.code || 'serp_error', message: response.error.message });
  }
  const candidates = [];
  const investigations = { attempted: 0, rejected: 0, accepted: 0 };
  const outcomes = [];
  // Other categories with an open mission deficit: a page found under this
  // workload's query is also evaluated against them (same strict extraction and
  // qualification). Satisfied categories and purchasing are never alternates.
  const alternateCategories = (searchDefinition.triggerEventResearch?.objectives || [])
    .filter((o) => o.triggerCategory && o.triggerCategory !== workload.triggerCategory
      && Number(o.remainingCount ?? o.targetCount ?? 0) > 0)
    .map((o) => o.triggerCategory);
  for (const item of response?.organicResults || []) {
    investigations.attempted += 1;
    const hit = { ...item, sourceQuery: query };
    const outcome = await investigateSerpHit(
      hit,
      {
        triggerCategory: workload.triggerCategory,
        alternateCategories,
        city: workload.city,
        validateWithPlaces: opts.validateWithPlaces === true,
        placesProvider: opts.placesProvider,
        fetchPage: opts.fetchPage,
        shadowReader: opts.shadowReader,
      },
    );
    outcomes.push({ hit, outcome });
    if (outcome.rejected) {
      investigations.rejected += 1;
      continue;
    }
    investigations.accepted += 1;
    candidates.push(outcome.candidate);
  }
  // Every organic result is accounted for, whether or not it became a candidate.
  const funnel = createResearchFunnel();
  funnel.recordSearchWorkload({ workload, response, outcomes });
  const funnelSnapshot = funnel.snapshot();
  const budgetScope = require('./anchorTriggerEventResearchBudget').getResearchBudgetScope();
  budgetScope?.funnel?.recordSearchWorkload({ workload, response, outcomes });
  // What this search yielded, kept on its own reservation: later cycles order
  // strategies by it (barren hints are demoted, never removed from coverage).
  if (response?.reservationId != null && !response.error) {
    await budgetScope?.recordSearchYield?.(response.reservationId, {
      organicResults: (response.organicResults || []).length,
      candidates: candidates.length,
      crossCategory: candidates.filter((c) => c.crossCategoryRecovery).length,
    });
  }
  return {
    candidates,
    coverage: {
      query,
      operation,
      triggerCategory: workload.triggerCategory,
      investigations,
      funnel: funnelSnapshot,
      resultCount: (response?.organicResults || []).length,
    },
    errors,
  };
}

function createTriggerEventPublicWebAdapter(opts = {}) {
  const useFixtures = opts.mode === 'fixture' || Array.isArray(opts.fixtures);
  const discoverFn = opts.discover || (useFixtures
    ? async (def) => {
      const wl = def._coverageWorkload || {};
      const fixtures = (opts.fixtures || []).filter((row) => !wl.triggerCategory || row.triggerCategory === wl.triggerCategory);
      const candidates = [];
      for (const hit of fixtures) {
        const outcome = await investigateSerpHit(hit, {
          triggerCategory: wl.triggerCategory || hit.triggerCategory,
          city: wl.city || hit.city,
          vertical: hit.vertical,
          fetchPage: opts.fetchPage,
        });
        if (!outcome.rejected) candidates.push(outcome.candidate);
      }
      return { candidates, coverage: { fixture: true, count: candidates.length }, errors: [] };
    }
    : (def) => discoverTriggerEventSerpWorkload(def, opts));
  return {
    id: SOURCE_ID,
    sourceType: SOURCE_TYPES.TRIGGER_EVENT_PUBLIC_WEB,
    required: false,
    available() {
      if (useFixtures) return true;
      return typeof discoverFn === 'function';
    },
    async discover(searchDefinition) {
      if (!this.available()) {
        return {
          source: SOURCE_ID,
          sourceType: SOURCE_TYPES.TRIGGER_EVENT_PUBLIC_WEB,
          available: false,
          candidates: [],
          errors: [{ code: 'adapter_unavailable', message: 'Trigger public-web discovery unavailable.' }],
        };
      }
      try {
        const result = await discoverFn(searchDefinition);
        return {
          source: SOURCE_ID,
          sourceType: SOURCE_TYPES.TRIGGER_EVENT_PUBLIC_WEB,
          candidates: result.candidates || [],
          coverage: result.coverage || {},
          errors: result.errors || [],
          available: true,
        };
      } catch (err) {
        const budgetMod = require('./anchorTriggerEventResearchBudget');
        if (budgetMod.isBudgetExhaustionError(err)) throw err;
        return {
          source: SOURCE_ID,
          sourceType: SOURCE_TYPES.TRIGGER_EVENT_PUBLIC_WEB,
          candidates: [],
          errors: [{ code: err.code || 'provider_error', message: err.message || String(err) }],
          available: false,
        };
      }
    },
  };
}

module.exports = {
  SOURCE_ID,
  buildSerpQuery,
  discoverTriggerEventSerpWorkload,
  createTriggerEventPublicWebAdapter,
};