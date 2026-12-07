'use strict';
// Every paid Hunter request is reserved against the durable ledger first
// (api_spend_policies 'hunter': both request limits required, not paused) and
// settled afterwards. No policy, no limits, paused or exhausted => no HTTP.
const HUNTER_URL = 'https://api.hunter.io/v2/domain-search';

async function meteredHunterDomainSearch({ params, timeout, tenantId = null, agentName = 'hunter', axiosImpl, spend } = {}) {
  const budgetMod = require('../services/anchorTriggerEventResearchBudget');
  const scope = budgetMod.getResearchBudgetScope();
  if (scope?.isContactEnrichmentBlocked?.('hunter')) {
    throw Object.assign(new Error('anchor_trigger_research_enrichment_not_authorized'), {
      code: 'anchor_trigger_research_enrichment_not_authorized',
    });
  }
  const baseSpend = spend || require('./apiSpendControl');
  const { reserveApiCall, settleApiCall } = budgetMod.wrapSpendControl(baseSpend);
  const http = axiosImpl || require('axios');
  const id = await reserveApiCall({ provider: 'hunter', agentName, tenantId, operation: 'domain_search',
    pricingBasis: 'request_count', requireRequestLimits: true });
  let res;
  try {
    res = await http.get(HUNTER_URL, { params, timeout });
  } catch (err) {
    // A response means Hunter answered (error); no response means the outcome is unknown.
    await settleApiCall(id, { status: err && err.response ? 'error' : 'uncertain', httpStatus: err && err.response && err.response.status }).catch(() => {});
    throw err;
  }
  await settleApiCall(id, { status: 'ok', httpStatus: res && res.status }).catch(() => {});
  return res;
}

module.exports = { meteredHunterDomainSearch, HUNTER_URL };
