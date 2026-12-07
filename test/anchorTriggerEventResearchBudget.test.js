'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const {
  resolveTriggerEventResearchBudgetAuthorization,
  isBudgetExhaustionError,
  withResearchBudgetScope,
  getResearchBudgetScope,
} = require('../services/anchorTriggerEventResearchBudget');
const config = require('../config/anchorTriggerEventTargeting');
const {
  resolveTriggerEventTargeting,
  targetingStrategyHash,
} = require('../packages/acquisition-mission/AnchorTriggerEventTargeting');

function sourceWithBudget(extra = {}) {
  const targetingStrategy = {
    specId: config.SPEC_ID,
    version: config.TARGETING_VERSION,
    enabled: true,
    geography: { cities: [...config.SERVICE_CITIES], state: 'NH' },
    ...extra.targeting,
  };
  const normalized = resolveTriggerEventTargeting({ payload: { structuredMission: { targetingStrategy } } });
  const hash = targetingStrategyHash(normalized);
  return {
    id: 'mission_test_budget',
    tenant_id: '10',
    payload: {
      structuredMission: {
        targetingStrategy,
        triggerEventResearchBudget: {
          authorized: true,
          targetingHash: hash,
          deferContactEnrichment: true,
          limits: {
            cycleUsd: 0.5,
            google_places: { text_search: 1, place_details: 1 },
            serpQueries: 1,
            contactEnrichment: { hunter: 0, prospeo: 0, bouncer: 0 },
          },
          ...extra.budget,
        },
      },
    },
  };
}

test('resolve authorization fails closed without operator approval', () => {
  const source = sourceWithBudget();
  delete source.payload.structuredMission.triggerEventResearchBudget.authorized;
  source.payload.structuredMission.triggerEventResearchBudget.authorized = false;
  const auth = resolveTriggerEventResearchBudgetAuthorization(source, { tenantId: '10' });
  assert.equal(auth.ok, false);
  assert.equal(auth.reason, 'anchor_trigger_research_budget_unauthorized');
});

test('non-trigger missions do not activate budget layer', () => {
  const auth = resolveTriggerEventResearchBudgetAuthorization({ id: 'm1', tenant_id: '10', payload: {} }, { tenantId: '10' });
  assert.equal(auth.active, false);
});

test('budget exhaustion errors are detectable', () => {
  const { ApiSpendError } = require('../utils/apiSpendControl');
  assert.equal(isBudgetExhaustionError({ code: 'anchor_trigger_research_budget_exhausted' }), true);
  assert.equal(isBudgetExhaustionError(new ApiSpendError('api_daily_usd_limit')), true);
  assert.equal(isBudgetExhaustionError({ code: 'other' }), false);
});

test('replenishment outcome reports budget exhaustion as blocked', () => {
  const { _test: { replenishmentOutcome } } = require('../services/maxOutboundControlLoop');
  const out = replenishmentOutcome({
    plan: { shouldRunScoutAcquisition: true },
    execute: true,
    scout: { discovery: { kind: 'blocked', reason: 'anchor_trigger_research_budget_exhausted' } },
    newCleanInventoryAdded: 0,
  });
  assert.equal(out.status, 'blocked');
  assert.equal(out.reason, 'anchor_trigger_research_budget_exhausted');
});

test('withResearchBudgetScope exposes admission in async local storage', () => {
  const admission = { cycleId: 'c1', authorization: { ok: true } };
  let seen = null;
  withResearchBudgetScope(admission, () => { seen = getResearchBudgetScope(); });
  assert.equal(seen, admission);
});

test('authorized mission carries configurable per-cycle limits', () => {
  const auth = resolveTriggerEventResearchBudgetAuthorization(sourceWithBudget(), { tenantId: '10' });
  assert.equal(auth.ok, true);
  assert.equal(auth.limits.google_places.text_search, 1);
  assert.equal(auth.limits.cycleUsd, 0.5);
  assert.equal(auth.deferContactEnrichment, true);
});

test('zero enrichment caps stay enforced regardless of defer flag', () => {
  const { isContactEnrichmentFullyBlocked } = require('../services/anchorTriggerEventResearchBudget');
  const auth = resolveTriggerEventResearchBudgetAuthorization(sourceWithBudget({
    budget: { deferContactEnrichment: false },
  }), { tenantId: '10' });
  assert.equal(isContactEnrichmentFullyBlocked(auth), true);
});
test('trigger authorization cannot raise the cycle dollar and Serp ceilings', () => {
  const source = sourceWithBudget({ budget: { limits: { cycleUsd: 3, serpQueries: 10 } } });
  const auth = resolveTriggerEventResearchBudgetAuthorization(source, { tenantId: '10' });
  assert.equal(auth.limits.cycleUsd, 2);
  assert.equal(auth.limits.serpQueries, 8);
  assert.deepEqual(auth.limits.contactEnrichment, { hunter: 0, prospeo: 0, bouncer: 0 });
});
