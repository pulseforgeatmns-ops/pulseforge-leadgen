const { assertResearchProviderAllowed, rethrowResearchProviderControl } = require('../utils/anchorResearchProviderPause');
const axios = require('axios');

const SERPAPI_URL = 'https://serpapi.com/search';

function normalizeOrganicResult(item, fallbackPosition) {
  return {
    ...item,
    title: item?.title || '',
    link: item?.link || '',
    snippet: item?.snippet || '',
    position: Number(item?.position) || fallbackPosition,
  };
}

async function searchSerpApi({
  query, page = 0, num = 10, engine = 'google', timeoutMs = 20000, tenantId = null,
  operation = 'procurement_serp_query', coverage = null,
} = {}) {
  const startedAt = Date.now();
  // Pilot tenants (utils/tenantPilotPolicy) never reach SerpAPI.
  require('../utils/anchorResearchProviderPause').assertPilotPaidResearchAllowed('serpapi', tenantId);
  if (!process.env.SERPAPI_KEY) {
    return {
      organicResults: [],
      requestCount: 0,
      error: { code: 'missing_key', message: 'SERPAPI_KEY is not configured' },
      durationMs: Date.now() - startedAt,
      page,
    };
  }

  let reservationId = null;
  const scope = require('../services/anchorTriggerEventResearchBudget').getResearchBudgetScope();
  const spend = require('../services/anchorTriggerEventResearchBudget').wrapSpendControl();
  try {
    assertResearchProviderAllowed('serpapi');
    if (scope) {
      reservationId = await scope.admitAndReserve({
        provider: 'serpapi',
        agentName: operation === 'trigger_event_serp_query' ? 'trigger_event_research' : 'government_procurement',
        tenantId,
        operation,
        estimatedUsd: require('../services/anchorTriggerEventResearchBudget').DEFAULT_SERP_PER_QUERY_USD,
        pricingBasis: 'serp_upper_bound_trigger_research',
        // Descriptive only (category/city/hint searched); the budget scope keys
        // always override anything supplied here.
        ...(coverage && typeof coverage === 'object' ? { usage: {
          ...(coverage.triggerCategory ? { triggerCategory: String(coverage.triggerCategory) } : {}),
          ...(coverage.city ? { coverageCity: String(coverage.city) } : {}),
          ...(coverage.queryHint ? { queryHint: String(coverage.queryHint) } : {}),
        } } : {}),
      }, { existingSchemaOnly: false });
    }
    const response = await axios.get(SERPAPI_URL, {
      params: {
        api_key: process.env.SERPAPI_KEY,
        q: query,
        num,
        start: page * num,
        engine,
      },
      timeout: timeoutMs,
    });
    const apiError = response.data?.error;
    if (reservationId) {
      await spend.settleApiCall(reservationId, {
        status: apiError ? 'error' : 'ok',
        estimatedUsd: require('../services/anchorTriggerEventResearchBudget').DEFAULT_SERP_PER_QUERY_USD,
        httpStatus: response.status,
      }).catch(() => {});
    }
    return {
      organicResults: apiError
        ? []
        : (response.data?.organic_results || []).map((item, index) => normalizeOrganicResult(item, page * num + index + 1)),
      requestCount: 1,
      error: apiError ? { code: 'api_error', message: String(apiError) } : null,
      durationMs: Date.now() - startedAt,
      page,
      // Lets the caller attach what the search yielded to its own reservation.
      reservationId,
    };
  } catch (err) {
    if (reservationId) {
      await spend.settleApiCall(reservationId, {
        status: err?.response ? 'error' : 'uncertain',
        httpStatus: err?.response?.status || null,
      }).catch(() => {});
    }
    const budgetMod = require('../services/anchorTriggerEventResearchBudget');
    if (budgetMod.isBudgetExhaustionError(err)) throw err;
    rethrowResearchProviderControl(err);
    return {
      organicResults: [],
      requestCount: 1,
      error: {
        code: err.response?.status === 429 ? 'rate_limited' : 'request_failed',
        message: String(err.response?.data?.error || err.message),
        status: err.response?.status || null,
      },
      durationMs: Date.now() - startedAt,
      page,
    };
  }
}

module.exports = { searchSerpApi };
