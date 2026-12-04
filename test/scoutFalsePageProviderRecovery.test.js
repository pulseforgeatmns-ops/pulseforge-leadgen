'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const {
  PINNED_ROOT_QUERY_KEY,
  bindingFromInput,
  enrichRawPlaces,
  observationSufficient,
  planRecovery,
  applyRecovery,
  recoveryKey,
  _test: { rawHitFromObservation },
} = require('../services/scoutFalsePageProviderRecovery');
const { evaluateReplenishmentAdmission } = require('../utils/replenishmentVertical');

const FINGERPRINT = 'abc'.repeat(21).slice(0, 64).replace(/c/g, 'd');
const ROOT = PINNED_ROOT_QUERY_KEY;
const QUERY_TEXT = 'Restaurant Manchester NH';

function makeRaw(n = 3) {
  return Array.from({ length: n }, (_, i) => ({
    place_id: `place-${i}`,
    name: `Restaurant ${i}`,
    formatted_address: '123 Elm St, Manchester, NH 03101',
    types: ['restaurant'],
  }));
}

function observation(placeId, website = `https://${placeId}.example`) {
  return {
    candidate: {
      placeId,
      companyName: `Restaurant ${placeId}`,
      source: 'google_places',
      website,
      address: '123 Elm St, Manchester, NH 03101',
      placeTypes: ['restaurant'],
    },
    observedAt: '2026-12-03T15:00:40.000Z',
  };
}

test('binding pins production page by default', () => {
  const binding = bindingFromInput({});
  assert.equal(binding.rootQueryKey, ROOT);
  assert.equal(binding.queryKey, ROOT);
  assert.equal(binding.pageIndex, 0);
});

test('enrichRawPlaces reuses observations without provider calls in dry-run', async () => {
  const raw = makeRaw(4);
  const known = new Map(raw.map((row, i) => [row.place_id, observation(row.place_id, i < 2 ? `https://${row.place_id}.example` : null)]));
  const result = await enrichRawPlaces({
    page: { rawResults: raw, search_fingerprint: FINGERPRINT, query_key: ROOT, page_index: 0 },
    queryText: QUERY_TEXT,
    requireWebsite: true,
    loadKnown: async placeId => known.get(placeId) || null,
    apply: false,
  });
  assert.equal(result.counts.observationsReused, 2);
  assert.equal(result.counts.detailsWouldFetch, 2);
  assert.equal(result.counts.textSearchCalls, 0);
  assert.equal(result.candidates.length, 2);
});

test('detail-only path builds candidate when observation insufficient', async () => {
  const prior = process.env.ANCHOR_RESEARCH_PROVIDERS_PAUSED;
  process.env.ANCHOR_RESEARCH_PROVIDERS_PAUSED = 'false';
  test.after(() => { process.env.ANCHOR_RESEARCH_PROVIDERS_PAUSED = prior; });
  const details = [];
  const raw = makeRaw(1);
  const { withResearchProviderScope } = require('../utils/anchorResearchProviderPause');
  const result = await withResearchProviderScope('10', () => enrichRawPlaces({
    page: { rawResults: raw, search_fingerprint: FINGERPRINT, query_key: ROOT, page_index: 0 },
    queryText: QUERY_TEXT,
    requireWebsite: true,
    loadKnown: async () => null,
    apply: true,
    apiKey: 'key',
    fetchImpl: async () => ({
      ok: true,
      status: 200,
      json: async () => ({
        status: 'OK',
        result: {
          place_id: 'place-0',
          name: 'Fixture Restaurant',
          website: 'https://place-0.example',
          formatted_address: '123 Elm St, Manchester, NH 03101',
          types: ['restaurant'],
        },
      }),
    }),
    placesApiDeps: { db: { query: async () => ({ rows: [] }) }, reserveApiCall: async () => 'u1', settleApiCall: async () => {} },
    missionId: 'mission-1',
    onDetailAttempt: endpoint => details.push(endpoint),
  }));
  assert.deepEqual(details, ['place_details']);
  assert.equal(result.candidates.length, 1);
  assert.equal(result.candidates[0].placeId, 'place-0');
});

test('current geography and qualification still gate admission', () => {
  const hit = rawHitFromObservation(observation('place-1').candidate, QUERY_TEXT);
  const outside = evaluateReplenishmentAdmission(
    { ...hit, name: hit.companyName, location: 'Denver, Colorado, United States' },
    {
      tenantId: '10',
      missionSegment: 'restaurant_foh',
      missionSegments: ['restaurant_foh'],
      allowedCities: ['manchester', 'bedford'],
      missionCities: ['manchester'],
    },
  );
  assert.equal(outside.admitted, false);
  assert.equal(outside.reason, 'outside_geography');
  const inside = evaluateReplenishmentAdmission(
    { ...hit, name: hit.companyName, location: '123 Elm St, Manchester, NH 03101' },
    {
      tenantId: '10',
      missionSegment: 'restaurant_foh',
      missionSegments: ['restaurant_foh'],
      allowedCities: ['manchester'],
      missionCities: ['manchester'],
    },
  );
  assert.ok(inside.admitted === true || inside.reason !== 'outside_geography');
});

test('planRecovery dry-run preserves blocked page metadata', async () => {
  const { scoutSearchFingerprint } = require('../services/maxOutboundControlLoop');
  const program = { tenant_id: '10', source_mission_id: 'mis' };
  const source = {
    id: 'mis',
    payload: {
      structuredMission: {
        market: { segment: 'restaurant_foh', eligibleSubsegments: ['restaurant_foh'] },
        geography: { region: 'NH', scope: 'local', cities: ['Manchester'] },
      },
    },
    target_segment: 'restaurant_foh',
  };
  const fp = scoutSearchFingerprint(program, source);
  const pool = {
    query: async (sql, params) => {
      if (sql.includes('FROM scout_query_pages')) {
        return { rows: [{
          tenant_id: '10',
          search_fingerprint: fp,
          query_key: ROOT,
          root_query_key: ROOT,
          page_index: 0,
          state: 'blocked',
          blocked_reason: 'page_provider_failure',
          raw_results: makeRaw(20),
          created_at: '2026-12-03T15:00:33.020Z',
          query_text: QUERY_TEXT,
        }] };
      }
      if (sql.includes('FROM acquisition_outbound_programs')) {
        return { rows: [{ id: 'prog', tenant_id: '10', source_mission_id: 'mis', mode: 'paused', policy: {}, policy_hash: 'p', scope_hash: 's', authorized_by: 'op', authorized_at: new Date() }] };
      }
      if (sql.includes('FROM acquisition_missions')) return { rows: [source] };
      if (sql.includes('scout_tenant_place_observations') && sql.includes('count')) return { rows: [{ n: 13 }] };
      if (sql.includes('scout_tenant_place_observations')) {
        return { rows: [{ state: 'observed', candidate: observation(params[1]).candidate, observed_at: new Date() }] };
      }
      if (sql.includes('acquisition_outbound_events')) return { rows: [] };
      if (sql.includes('scout_query_checkpoints')) return { rows: [] };
      throw new Error(`unexpected sql: ${sql.slice(0, 80)}`);
    },
  };
  const report = await planRecovery(pool, { rootQueryKey: ROOT });
  assert.equal(report.mode, 'dry_run');
  assert.equal(report.page.state, 'blocked');
  assert.equal(report.page.blockedReason, 'page_provider_failure');
  assert.equal(report.page.rawPlaceCount, 20);
  assert.equal(report.historicalFailurePreserved, true);
});

test('applyRecovery replays idempotently when recovery event completed', async () => {
  const { scoutSearchFingerprint } = require('../services/maxOutboundControlLoop');
  const programRow = { id: 'p', tenant_id: '10', source_mission_id: 'm', mode: 'paused', policy: {}, policy_hash: 'h', scope_hash: 's', authorized_by: 'x', authorized_at: new Date() };
  const source = { id: 'm', target_segment: 'restaurant_foh', payload: { structuredMission: { market: { segment: 'restaurant_foh', eligibleSubsegments: ['restaurant_foh'] }, geography: { cities: ['Manchester'] } } } };
  const fp = scoutSearchFingerprint(programRow, source);
  const key = recoveryKey({ tenantId: '10', searchFingerprint: fp, queryKey: ROOT, pageIndex: 0 });
  const { hash } = require('../packages/acquisition-mission/DailyOutboundPolicy');
  const eventId = hash(['scout_false_page_provider_recovery', key]);
  const pool = {
    query: async (sql) => {
      if (sql.includes('FROM scout_query_pages')) {
        return { rows: [{
          tenant_id: '10', search_fingerprint: fp, query_key: ROOT, root_query_key: ROOT,
          page_index: 0, state: 'blocked', blocked_reason: 'page_provider_failure', raw_results: makeRaw(1), query_text: QUERY_TEXT,
        }] };
      }
      if (sql.includes('FROM acquisition_outbound_programs')) return { rows: [programRow] };
      if (sql.includes('FROM acquisition_missions')) return { rows: [source] };
      return { rows: [] };
    },
    connect: async () => { throw new Error('should not connect on idempotent replay'); },
  };
  const original = require('../services/governedOutboundStore').GovernedOutboundStore.prototype.one;
  require('../services/governedOutboundStore').GovernedOutboundStore.prototype.one = async (sql, params) => {
    if (sql.includes('acquisition_outbound_events') && params[2] === eventId) {
      return { id: eventId, payload: { status: 'completed', recoveryKey: key, counts: { inserted: 1 } }, created_at: new Date() };
    }
    return original.call(this, sql, params);
  };
  test.after(() => { require('../services/governedOutboundStore').GovernedOutboundStore.prototype.one = original; });
  process.env.ANCHOR_GOVERNED_OUTBOUND_ENABLED = 'false';
  process.env.ANCHOR_RESEARCH_PROVIDERS_PAUSED = 'false';
  const result = await applyRecovery(pool, {
    rootQueryKey: ROOT,
    apiKey: 'k',
    fetchImpl: async () => ({ ok: true, json: async () => ({}) }),
  });
  assert.equal(result.idempotent, true);
  assert.equal(result.status, 'completed');
});

test('observationSufficient requires website when configured', () => {
  assert.ok(observationSufficient(observation('a').candidate, { requireWebsite: true }));
  assert.equal(observationSufficient({ ...observation('b').candidate, website: null }, { requireWebsite: true }), false);
});