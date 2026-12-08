'use strict';

/**
 * SPEC-SCOUT-P0-YIELD-001 — explicit authorized production budget through the canonical
 * scheduler and budget admission. Production preflight confirmed
 * { cycleUsd: 2, serpQueries: 8, google_places: { text_search: 3, place_details: 20 },
 *   contactEnrichment: 0 }: with an explicit ceiling of eight, eight scheduled workloads must be
 * eight searches, every one of them a categorized trigger query, cycle after cycle.
 */
const test = require('node:test');
const assert = require('node:assert/strict');
const { runBoundedMaxOutboundControl } = require('../services/governedOutboundControlDispatch');
const budget = require('../services/anchorTriggerEventResearchBudget');
const { startHarness, installMission, seedLegacyBacklog, installNetworkBoundary, controlOptions, serpUsage } = require('./helpers/anchorTriggerEntrypointHarness');

const PRODUCTION_LIMITS = Object.freeze({
  cycleUsd: 2,
  serpQueries: 8,
  google_places: { text_search: 3, place_details: 20 },
  contactEnrichment: { hunter: 0, prospeo: 0, bouncer: 0 },
});

test('explicit serpQueries=8: every cycle schedules and runs eight categorized trigger searches', { timeout: 400000 }, async (t) => {
  const pool = await startHarness(t);
  const { mission, source } = await installMission(pool, { limits: { ...PRODUCTION_LIMITS } });
  await seedLegacyBacklog(pool, mission);
  const net = await installNetworkBoundary(t, pool, source, () => []);
  const seenCities = new Set();
  for (let cycleNumber = 1; cycleNumber <= 4; cycleNumber += 1) {
    const before = net.serpCalls.length;
    const cycle = await runBoundedMaxOutboundControl(controlOptions(pool));
    const routing = cycle.triggerEventExecution;
    const plan = cycle.scout.discovery.result.payload.discoveryPlan;
    const calls = net.serpCalls.slice(before);
    assert.equal(plan.serpScheduling.serpScheduled, 8, `cycle ${cycleNumber} schedules eight`);
    assert.equal(calls.length, 8, `cycle ${cycleNumber} runs eight`);
    assert.equal(routing.scheduledTriggerWorkloads, routing.providerCallsAttempted, 'scheduled == attempted');
    assert.equal(routing.providerCallsAttempted, 8);
    assert.deepEqual(routing.providerCallsBlocked, []);
    assert.ok(calls.every(call => call.category), `no uncategorized query: ${calls.map(c => c.query).join(' | ')}`);
    const scheduled = plan.workloads.filter(w => /trigger_event|procurement/.test(w.source));
    assert.ok(scheduled.every(w => w.source === 'trigger_event_public_web' && w.triggerCategory),
      'only categorized public-web trigger workloads are scheduled while the procurement lane is off');
    assert.equal(routing.researchFunnel.searchCalls, 8);
    assert.equal(routing.researchFunnel.searchResponses, 8);
    assert.deepEqual(routing.researchFunnel.searchFailures, {});
    const usage = await serpUsage(pool, mission.id);
    assert.equal(usage.filter(row => row.cycle === cycle.cycleId).length, 8);
    for (const w of scheduled) seenCities.add(w.city);
  }
  assert.ok(seenCities.size >= 4, `geography coverage advances across cycles: ${[...seenCities]}`);
});

test('legacy Places spend cannot consume the USD the authorized Serp queries need', { timeout: 200000 }, async (t) => {
  const pool = await startHarness(t);
  // Authorized Places caps large enough that, unguarded, details alone could use $1.5 and
  // leave room for only six $0.05 Serp queries inside the $2 cycle ceiling.
  const limits = budget.normalizeLimits({ ...PRODUCTION_LIMITS, google_places: { text_search: 6, place_details: 62 } });
  const admission = budget.createResearchBudgetAdmission({
    pool, cycleId: 'cycle-places-pressure',
    authorization: { ok: true, tenantId: '10', missionId: 'mission-places-pressure', targetingHash: 'hash', limits },
  });
  const places = (operation, estimatedUsd) => admission.admitAndReserve({
    provider: 'google_places', agentName: 'PlacesProvider', tenantId: '10', operation, estimatedUsd,
    pricingBasis: 'places_gross_upper_field_tier_2026_10_14' });
  const serp = () => admission.admitAndReserve({
    provider: 'serpapi', agentName: 'trigger_event_research', tenantId: '10', operation: 'trigger_event_serp_query',
    estimatedUsd: budget.DEFAULT_SERP_PER_QUERY_USD, pricingBasis: 'serp_upper_bound_trigger_research' });

  for (let i = 0; i < 6; i += 1) await places('text_search', 0.04);
  let admitted = 0;
  let refusal = null;
  for (let i = 0; i < 62; i += 1) {
    try { await places('place_details', 0.025); admitted += 1; } catch (err) { refusal = err; break; }
  }
  assert.ok(refusal, 'Places is stopped before it takes the Serp headroom');
  assert.equal(refusal.code, 'anchor_trigger_research_budget_exhausted');
  assert.equal(refusal.detail, 'cycle_usd_reserved_for_serp');
  assert.ok(admitted < 62);

  for (let i = 0; i < 8; i += 1) await serp();
  await assert.rejects(serp(), (err) => err.code === 'anchor_trigger_research_budget_exhausted' && ['serp_query_ceiling', 'cycle_usd_ceiling'].includes(err.detail));
  const usage = await admission.cycleUsage();
  assert.equal(usage.serpQueries, 8);
  assert.ok(usage.cycleUsd <= 2 + 1e-9, `cycle spend ${usage.cycleUsd} within $2`);
});
