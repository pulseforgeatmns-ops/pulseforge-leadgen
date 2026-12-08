'use strict';

const { AsyncLocalStorage } = require('async_hooks');
const { randomUUID } = require('node:crypto');
const { LIMIT } = require('./scoutBoundedAcquisitionBudget');
const {
  resolveTriggerEventTargeting,
  targetingStrategyHash,
} = require('../packages/acquisition-mission/AnchorTriggerEventTargeting');
const { PLACES_UPPER_BOUND } = require('../utils/apiPricing');
const { ApiSpendError, reserveApiCall, settleApiCall } = require('../utils/apiSpendControl');
const { assertResearchProviderAllowed } = require('../utils/anchorResearchProviderPause');
const { createResearchFunnel } = require('./anchorTriggerEventResearchFunnel');
const { PROCUREMENT_SERP_SUBCAP } = require('../config/anchorProcurementAuthority');

const BUDGET_SCOPE = 'anchor_trigger_event_research';
const LOCK_PREFIX = 'anchor-te-research-budget:';
const scopeStorage = new AsyncLocalStorage();

const DEFAULT_CYCLE_USD = 2.0;
const MAX_SERP_QUERIES = 8;
// Yield evidence ages out: a demoted strategy is re-tried once its evidence is older
// than this, so no strategy is penalised permanently (coverage counts are all-time).
const YIELD_EVIDENCE_WINDOW_DAYS = 30;
const DEFAULT_SERP_PER_QUERY_USD = 0.05;
const ENRICHMENT_PROVIDERS = new Set(['hunter', 'prospeo', 'bouncer']);

const PLACES_OP_LIMIT_KEY = Object.freeze({
  text_search: 'text_search',
  place_details: 'place_details',
  search_text: 'text_search',
  place_details_v1: 'place_details',
  nearby_search: 'text_search',
});

// `code` is the stable contract; `detail` says which limit refused the call so a
// receipt can tell the shared Serp ceiling from the cycle USD ceiling or a
// Places cap (all three previously surfaced as the same bare code).
function budgetError(code, detail = null) {
  return Object.assign(new Error(code), { code, ...(detail ? { detail } : {}) });
}

function missionPayload(source) {
  const payload = source?.payload || source || {};
  return payload.structuredMission || payload;
}

function normalizeLimits(raw = {}) {
  const places = raw.google_places || raw.places || {};
  return {
    google_places: {
      text_search: Number.isFinite(Number(places.text_search))
        ? Number(places.text_search) : LIMIT.text_search,
      place_details: Number.isFinite(Number(places.place_details))
        ? Number(places.place_details) : LIMIT.place_details,
    },
    cycleUsd: Number.isFinite(Number(raw.cycleUsd))
      ? Math.min(DEFAULT_CYCLE_USD, Number(raw.cycleUsd)) : DEFAULT_CYCLE_USD,
    // An unspecified ceiling is the documented shared maximum, the same value
    // the scheduler, preflight and cycle estimate assume. A divergent default
    // here made Scout schedule eight workloads under a six-call admission.
    serpQueries: Number.isFinite(Number(raw.serpQueries))
      ? Math.min(MAX_SERP_QUERIES, Math.floor(Number(raw.serpQueries))) : MAX_SERP_QUERIES,
    // Procurement queries are a sub-cap INSIDE serpQueries (never additional).
    procurementSerpQueries: Number.isFinite(Number(raw.procurementSerpQueries))
      ? Math.max(0, Math.floor(Number(raw.procurementSerpQueries))) : PROCUREMENT_SERP_SUBCAP,
    contactEnrichment: {
      hunter: Number.isFinite(Number(raw.contactEnrichment?.hunter))
        ? Number(raw.contactEnrichment.hunter) : 0,
      prospeo: Number.isFinite(Number(raw.contactEnrichment?.prospeo))
        ? Number(raw.contactEnrichment.prospeo) : 0,
      bouncer: Number.isFinite(Number(raw.contactEnrichment?.bouncer))
        ? Number(raw.contactEnrichment.bouncer) : 0,
    },
  };
}

function resolveTriggerEventResearchBudgetAuthorization(source, { tenantId } = {}) {
  const targeting = resolveTriggerEventTargeting(source);
  if (!targeting) return { active: false };
  const payload = missionPayload(source);
  const config = payload?.triggerEventResearchBudget;
  if (!config || config.authorized !== true) {
    return {
      active: true,
      ok: false,
      reason: 'anchor_trigger_research_budget_unauthorized',
      blockers: ['anchor_trigger_research_budget_unauthorized'],
    };
  }
  const targetingHash = targetingStrategyHash(targeting);
  if (config.targetingHash && config.targetingHash !== targetingHash) {
    return {
      active: true,
      ok: false,
      reason: 'anchor_trigger_research_budget_targeting_mismatch',
      blockers: ['anchor_trigger_research_budget_targeting_mismatch'],
    };
  }
  const tid = String(tenantId || source?.tenant_id || source?.client_id || '');
  const missionId = source?.id || source?.missionId || null;
  if (!missionId) {
    return {
      active: true,
      ok: false,
      reason: 'anchor_trigger_research_budget_mission_missing',
      blockers: ['anchor_trigger_research_budget_mission_missing'],
    };
  }
  return {
    active: true,
    ok: true,
    tenantId: tid,
    missionId: String(missionId),
    targetingHash,
    limits: normalizeLimits(config.limits),
    deferContactEnrichment: config.deferContactEnrichment !== false,
  };
}

async function hasPriorTriggerEventCycle(pool, tenantId, missionId, targetingHash) {
  const reg = await pool.query("SELECT to_regclass('public.anchor_trigger_event_records') AS rel");
  if (!reg.rows[0]?.rel) return false;
  const { rows } = await pool.query(
    `SELECT 1 FROM anchor_trigger_event_records
     WHERE tenant_id = $1 AND mission_id = $2 AND targeting_hash = $3
     LIMIT 1`,
    [String(tenantId), String(missionId), String(targetingHash)],
  );
  return rows.length > 0;
}

function isContactEnrichmentFullyBlocked(authorization) {
  if (!authorization?.ok) return false;
  const caps = authorization.limits.contactEnrichment;
  return caps.hunter <= 0 && caps.prospeo <= 0 && caps.bouncer <= 0;
}

function isContactEnrichmentProviderBlocked(authorization, provider) {
  if (!authorization?.ok || !ENRICHMENT_PROVIDERS.has(provider)) return false;
  const cap = authorization.limits.contactEnrichment[provider];
  return cap != null && cap <= 0;
}

function assertContactEnrichmentProviderAllowed(provider) {
  const scope = getResearchBudgetScope();
  if (!scope?.authorization) return;
  if (isContactEnrichmentProviderBlocked(scope.authorization, provider)) {
    throw budgetError('anchor_trigger_research_enrichment_not_authorized');
  }
}

async function shouldDeferContactEnrichment(pool, authorization) {
  if (!authorization?.ok || !authorization.deferContactEnrichment) return false;
  if (isContactEnrichmentFullyBlocked(authorization)) return true;
  const prior = await hasPriorTriggerEventCycle(
    pool,
    authorization.tenantId,
    authorization.missionId,
    authorization.targetingHash,
  );
  return !prior;
}

function lockKey(authorization, cycleId) {
  return `${LOCK_PREFIX}${authorization.tenantId}:${authorization.missionId}:${authorization.targetingHash}:${cycleId}`;
}

async function cycleUsageTotals(client, authorization, cycleId) {
  const { rows } = await client.query(
    `SELECT operation,
            count(*)::int AS n,
            coalesce(sum(coalesce(estimated_usd, reserved_usd, 0)), 0)::numeric AS usd
     FROM api_usage_events
     WHERE tenant_id = $1::int
       AND mission_id = $2
       AND usage->>'budgetScope' = $3
       AND usage->>'cycleId' = $4
       AND usage->>'targetingHash' = $5
     GROUP BY operation`,
    [Number(authorization.tenantId), authorization.missionId, BUDGET_SCOPE, cycleId, authorization.targetingHash],
  );
  const byOp = Object.create(null);
  let cycleUsd = 0;
  for (const row of rows) {
    byOp[row.operation] = Number(row.n);
    cycleUsd += Number(row.usd);
  }
  const serp = (byOp.procurement_serp_query || 0) + (byOp.trigger_event_serp_query || 0);
  return { byOp, cycleUsd, serpQueries: serp };
}

/**
 * ANCHOR-ACQ-TARGET-002 geography coverage: how often each (category, city,
 * hint) trigger Serp workload was already reserved under this mission and
 * targeting strategy, across all prior cycles. Read-only; drives scheduling
 * order only, never any limit.
 */
async function loadTriggerGeographyCoverage(pool, authorization) {
  if (!pool || !authorization?.ok) return [];
  // `yield` is recorded after each search's source investigation (see
  // recordSearchYield). Rows without it (older cycles, failed searches) count
  // toward coverage only and never toward a strategy's yield evidence.
  const { rows } = await pool.query(
    `SELECT usage->>'triggerCategory' AS "triggerCategory",
            usage->>'coverageCity' AS city,
            usage->>'queryHint' AS "queryHint",
            count(*)::int AS count,
            count(*) FILTER (WHERE usage->'yield' IS NOT NULL AND created_at >= now() - make_interval(days => $5))::int AS "yieldSearches",
            coalesce(sum((usage->'yield'->>'organicResults')::int) FILTER (WHERE created_at >= now() - make_interval(days => $5)), 0)::int AS "organicResults",
            coalesce(sum((usage->'yield'->>'candidates')::int) FILTER (WHERE created_at >= now() - make_interval(days => $5)), 0)::int AS candidates
       FROM api_usage_events
      WHERE tenant_id = $1::int
        AND mission_id = $2
        AND usage->>'budgetScope' = $3
        AND usage->>'targetingHash' = $4
        AND operation = 'trigger_event_serp_query'
        AND usage->>'coverageCity' IS NOT NULL
      GROUP BY 1, 2, 3`,
    [Number(authorization.tenantId), authorization.missionId, BUDGET_SCOPE, authorization.targetingHash, YIELD_EVIDENCE_WINDOW_DAYS],
  );
  return rows.map((r) => ({
    ...r,
    count: Number(r.count),
    yieldSearches: Number(r.yieldSearches),
    organicResults: Number(r.organicResults),
    candidates: Number(r.candidates),
  }));
}

function mapPlacesEndpoint(endpoint) {
  return PLACES_OP_LIMIT_KEY[endpoint] || null;
}

function createResearchBudgetAdmission({ pool, authorization, cycleId }) {
  if (!authorization?.ok) throw budgetError(authorization?.reason || 'anchor_trigger_research_budget_unauthorized');

  // Authoritative cycle attribution. Immutable for the admission's lifetime and
  // always applied last, so no caller- or provider-supplied usage field can
  // replace it at reservation or settlement.
  const usageBase = Object.freeze({
    budgetScope: BUDGET_SCOPE,
    cycleId,
    targetingHash: authorization.targetingHash,
  });
  // Descriptive usage recorded at reservation (e.g. category/city searched),
  // by reservation id; settlement keeps it instead of letting the provider
  // outcome replace it.
  const reservedUsage = new Map();

  async function admitAndReserve(metadata, options = {}) {
    const provider = metadata.provider;
    const operation = metadata.operation;
    const estimate = metadata.estimatedUsd == null ? null : Number(metadata.estimatedUsd);

    const client = await pool.connect();
    try {
      await client.query('BEGIN');
      await client.query("SET LOCAL lock_timeout = '2s'");
      await client.query('SELECT pg_advisory_xact_lock(hashtextextended($1, 0))', [lockKey(authorization, cycleId)]);
      try {
        assertResearchProviderAllowed(provider, authorization.tenantId);
      } catch (err) {
        throw budgetError(err.code || 'research_provider_paused');
      }
      const totals = await cycleUsageTotals(client, authorization, cycleId);
      const limits = authorization.limits;

      if (totals.cycleUsd + (estimate || 0) > limits.cycleUsd + 1e-9) {
        throw budgetError('anchor_trigger_research_budget_exhausted', 'cycle_usd_ceiling');
      }
      // Legacy Places spend shares the cycle ceiling and runs first in the plan.
      // It may never consume the USD the authorized Serp queries still need.
      if (provider === 'google_places') {
        const serpRemaining = Math.max(0, limits.serpQueries - totals.serpQueries);
        if (totals.cycleUsd + (estimate || 0) + serpRemaining * DEFAULT_SERP_PER_QUERY_USD > limits.cycleUsd + 1e-9) {
          throw budgetError('anchor_trigger_research_budget_exhausted', 'cycle_usd_reserved_for_serp');
        }
      }

      if (provider === 'google_places') {
        const limitKey = mapPlacesEndpoint(operation);
        if (!limitKey) throw budgetError('anchor_trigger_research_operation_not_authorized');
        const cap = limits.google_places[limitKey];
        const used = totals.byOp[operation] || 0;
        if (used + 1 > cap) throw budgetError('anchor_trigger_research_budget_exhausted', 'places_operation_cap');
      } else if (provider === 'serpapi'
        && (operation === 'procurement_serp_query' || operation === 'trigger_event_serp_query')) {
        if (totals.serpQueries + 1 > limits.serpQueries) {
          throw budgetError('anchor_trigger_research_budget_exhausted', 'serp_query_ceiling');
        }
        if (operation === 'procurement_serp_query'
          && (totals.byOp.procurement_serp_query || 0) + 1 > Math.min(limits.procurementSerpQueries, limits.serpQueries)) {
          throw budgetError('anchor_trigger_research_budget_exhausted', 'procurement_serp_subcap');
        }
      } else if (ENRICHMENT_PROVIDERS.has(provider)) {
        const cap = limits.contactEnrichment[provider];
        const used = totals.byOp[operation] || 0;
        if (cap <= 0 || used + 1 > cap) {
          throw budgetError('anchor_trigger_research_enrichment_not_authorized');
        }
      } else {
        throw budgetError('anchor_trigger_research_operation_not_authorized');
      }

      const usage = { ...(metadata.usage || {}), ...usageBase };
      const id = await reserveApiCall({
        ...metadata,
        tenantId: authorization.tenantId,
        missionId: authorization.missionId,
        usage,
      }, { db: pool, client, existingSchemaOnly: options.existingSchemaOnly });
      await client.query('COMMIT');
      if (id != null) reservedUsage.set(String(id), usage);
      return id;
    } catch (err) {
      await client.query('ROLLBACK').catch(() => {});
      throw err;
    } finally {
      client.release();
    }
  }

  return {
    authorization,
    cycleId,
    usageBase,
    pool,
    // True for a reservation this admission took: its settlement is part of the
    // same authorized cycle budget and must keep the cycle attribution.
    ownsReservation(id) { return id != null && reservedUsage.has(String(id)); },
    // The outcome with this admission's authoritative attribution applied last.
    scopedOutcome(id, outcome = {}) {
      const reserved = reservedUsage.get(String(id)) || {};
      return { ...outcome, usage: { ...(outcome.usage || {}), ...reserved, ...usageBase } };
    },
    // Observational: what one search yielded, kept on its own reservation row so
    // later cycles can order strategies by evidence. Never touches attribution.
    async recordSearchYield(id, yieldSummary = {}) {
      if (!this.ownsReservation(id)) return false;
      try {
        await pool.query(
          `UPDATE api_usage_events SET usage = usage || jsonb_build_object('yield', $2::jsonb)
            WHERE id = $1 AND usage->>'cycleId' = $3 AND usage->>'budgetScope' = $4`,
          [id, JSON.stringify(yieldSummary), cycleId, BUDGET_SCOPE],
        );
        return true;
      } catch { return false; }
    },
    // Observational per-cycle research funnel (never consulted by admission).
    funnel: createResearchFunnel(),
    admitAndReserve,
    async reserveApiCall(metadata, options) {
      return admitAndReserve(metadata, options);
    },
    // Settle on the pool the reservation was taken on (not the shared default)
    // and keep the cycle-scope keys: settleApiCall replaces `usage`, and a row
    // without budgetScope/cycleId/targetingHash would drop out of
    // cycleUsageTotals, letting later calls in the cycle exceed its caps.
    settleApiCall(id, outcome = {}, options = {}) {
      const reserved = reservedUsage.get(String(id)) || {};
      return settleApiCall(id, { ...outcome, usage: { ...(outcome.usage || {}), ...reserved, ...usageBase } },
        { db: pool, ...options });
    },
    // Read-only: provider calls this cycle has reserved under this budget scope.
    async cycleUsage() {
      return cycleUsageTotals(pool, authorization, cycleId);
    },
    isContactEnrichmentBlocked(provider = 'hunter') {
      return isContactEnrichmentProviderBlocked(authorization, provider);
    },
  };
}

function getResearchBudgetScope() {
  return scopeStorage.getStore() || null;
}

function withResearchBudgetScope(admission, fn) {
  if (!admission) return fn();
  return scopeStorage.run(admission, fn);
}

function wrapSpendControl(spend = {}) {
  const baseReserve = spend.reserveApiCall || reserveApiCall;
  const baseSettle = spend.settleApiCall || settleApiCall;
  return {
    reserveApiCall: async (metadata, options) => {
      const scope = getResearchBudgetScope();
      if (scope) return scope.admitAndReserve(metadata, options);
      return baseReserve(metadata, options);
    },
    settleApiCall: async (id, outcome, options) => {
      const scope = getResearchBudgetScope();
      // A reservation taken under the cycle budget settles under it, whichever
      // transport the caller injected: a caller-supplied settle (Places always
      // supplies one) would otherwise replace `usage` and drop the cycle keys,
      // removing a settled call from the cycle's ceiling and operation caps.
      if (scope?.ownsReservation?.(id)) {
        return baseSettle(id, scope.scopedOutcome(id, outcome), { ...options, db: options?.db || scope.pool });
      }
      if (scope && !spend.settleApiCall) return scope.settleApiCall(id, outcome, options);
      return baseSettle(id, outcome, options);
    },
  };
}

function isBudgetExhaustionError(err) {
  if (!err) return false;
  const code = err.code || err.message;
  return code === 'anchor_trigger_research_budget_exhausted'
    || code === 'anchor_trigger_research_enrichment_not_authorized'
    || code === 'anchor_trigger_research_budget_unauthorized'
    || (err instanceof ApiSpendError && /api_(daily|monthly)_/.test(code))
    || code === 'api_provider_paused'
    || code === 'api_cost_unknown';
}

module.exports = {
  loadTriggerGeographyCoverage,
  BUDGET_SCOPE,
  DEFAULT_CYCLE_USD,
  DEFAULT_SERP_PER_QUERY_USD,
  MAX_SERP_QUERIES,
  YIELD_EVIDENCE_WINDOW_DAYS,
  normalizeLimits,
  resolveTriggerEventResearchBudgetAuthorization,
  shouldDeferContactEnrichment,
  isContactEnrichmentFullyBlocked,
  isContactEnrichmentProviderBlocked,
  assertContactEnrichmentProviderAllowed,
  createResearchBudgetAdmission,
  getResearchBudgetScope,
  withResearchBudgetScope,
  wrapSpendControl,
  isBudgetExhaustionError,
  hasPriorTriggerEventCycle,
};