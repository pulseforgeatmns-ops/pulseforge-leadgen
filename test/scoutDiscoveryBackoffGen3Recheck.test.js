'use strict';

require('./helpers/denyExternalProviders.cjs');
const test = require('node:test');
const assert = require('node:assert/strict');

const { loadScoutDiscoveryBackoff } = require('../services/maxOutboundControlLoop');

const FP = 'b28ecbd6ee975c0b412667d47bf75875cd77ac63b1524fec4b1f1aa9a071a739';
const TENANT = '10';
const COOLDOWN_MIN = 60;

function eventsPool(rows) {
  return { query: async (sql, params) => {
    assert.match(sql, /FROM acquisition_outbound_events/);
    return { rows: rows.slice(0, params[2]) };
  } };
}

function zeroAttempt(generation, createdAt) {
  return {
    created_at: createdAt,
    payload: {
      scoutSearchGeneration: generation,
      newCleanInventoryAdded: 0,
      newPromotions: 0,
      recoveredExisting: 0,
    },
  };
}

/** Production-shaped window: three zeros with max gen 3; last attempt anchors cooldown. */
function productionWindow() {
  return [
    zeroAttempt(0, '2026-12-03T17:45:30.238Z'),
    zeroAttempt(0, '2026-12-03T16:31:03.706Z'),
    zeroAttempt(3, '2026-12-03T15:22:24.834Z'),
  ];
}

test('max generation before cooldown expiry stays on generation_limit hold', async () => {
  const rows = productionWindow();
  const duringHold = new Date('2026-12-03T18:21:23.382Z');
  const backoff = await loadScoutDiscoveryBackoff(eventsPool(rows), TENANT, FP, duringHold);
  assert.deepEqual({
    reason: backoff.reason,
    diversify: backoff.diversify,
    searchGeneration: backoff.searchGeneration,
    retryAt: backoff.retryAt,
    lastAttemptAt: backoff.lastAttemptAt,
  }, {
    reason: 'repeated_zero_yield_generation_limit_reached',
    diversify: false,
    searchGeneration: 3,
    retryAt: '2026-12-03T18:45:30.238Z',
    lastAttemptAt: '2026-12-03T17:45:30.238Z',
  });
});

test('max generation after cooldown expires resumes at final generation with diversify', async () => {
  const rows = productionWindow();
  const afterCooldown = new Date('2026-12-03T18:46:00.000Z');
  const recheck = await loadScoutDiscoveryBackoff(eventsPool(rows), TENANT, FP, afterCooldown);
  assert.deepEqual({
    reason: recheck.reason,
    diversify: recheck.diversify,
    searchGeneration: recheck.searchGeneration,
    retryAt: recheck.retryAt,
  }, {
    reason: 'repeated_zero_yield_generation_limit_recheck',
    diversify: true,
    searchGeneration: 3,
    retryAt: undefined,
  });
  assert.notEqual(recheck.searchGeneration, 0);
});

test('below max generation after cooldown keeps rotate_search_resume semantics', async () => {
  const now = new Date('2026-11-06T12:00:00Z');
  const zero = (generation, minutesAgo) => ({
    created_at: new Date(+now - minutesAgo * 60_000),
    payload: {
      scoutSearchGeneration: generation,
      newCleanInventoryAdded: 0,
      newPromotions: 0,
      recoveredExisting: 0,
    },
  });
  const resumed = await loadScoutDiscoveryBackoff(
    eventsPool([zero(1, 120), zero(1, 135), zero(0, 150)]),
    '13',
    FP,
    now,
  );
  assert.deepEqual(
    [resumed.reason, resumed.searchGeneration, resumed.diversify],
    ['repeated_zero_yield_rotate_search_resume', 2, true],
  );
});

test('post-recheck zero-yield attempt re-establishes generation_limit backoff with new retryAt', async () => {
  const prior = productionWindow();
  const newAttemptAt = '2026-12-03T19:00:00.000Z';
  const rows = [
    zeroAttempt(3, newAttemptAt),
    ...prior,
  ];
  const shortlyAfter = new Date(+new Date(newAttemptAt) + 5 * 60_000);
  const backoff = await loadScoutDiscoveryBackoff(eventsPool(rows), TENANT, FP, shortlyAfter);
  const expectedRetry = new Date(new Date(newAttemptAt).getTime() + COOLDOWN_MIN * 60_000).toISOString();
  assert.equal(backoff.reason, 'repeated_zero_yield_generation_limit_reached');
  assert.equal(backoff.diversify, false);
  assert.equal(backoff.retryAt, expectedRetry);
  assert.equal(backoff.lastAttemptAt, newAttemptAt);
});

test('during active hold discovery stays blocked until strictly after retryAt', async () => {
  const rows = productionWindow();
  const beforeExpiry = new Date('2026-12-03T18:45:30.237Z');
  const stillHolding = await loadScoutDiscoveryBackoff(eventsPool(rows), TENANT, FP, beforeExpiry);
  assert.equal(stillHolding.reason, 'repeated_zero_yield_generation_limit_reached');
  assert.equal(stillHolding.diversify, false);
  const afterExpiry = new Date('2026-12-03T18:45:30.239Z');
  const recheck = await loadScoutDiscoveryBackoff(eventsPool(rows), TENANT, FP, afterExpiry);
  assert.equal(recheck.reason, 'repeated_zero_yield_generation_limit_recheck');
  assert.equal(recheck.diversify, true);
});