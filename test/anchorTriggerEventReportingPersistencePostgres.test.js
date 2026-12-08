'use strict';

/**
 * Trigger-event reporting persistence (production cycle moc_10_2db6ee9c08f172a4 follow-up).
 *
 * The canonical `max_outbound_control` event written to acquisition_outbound_events
 * must carry the same `triggerEventExecution` / `triggerEventReporting` objects the
 * cycle returns, including the bounded research funnel, qualification counts and
 * dispositions, so a cycle's research stages stay diagnosable without another paid
 * cycle. Disposable PostgreSQL; only axios.get (SerpAPI and public pages) is mocked.
 * Never skips: missing PostgreSQL fails.
 */
const test = require('node:test');
const assert = require('node:assert/strict');
const { TRIGGER_CATEGORIES: C } = require('../config/anchorTriggerEventTargeting');
const { pageHtmlForCategory } = require('./helpers/triggerEventFixturePages');
const { runBoundedMaxOutboundControl } = require('../services/governedOutboundControlDispatch');
const {
  startHarness, installMission, seedLegacyBacklog, installNetworkBoundary, controlOptions, serpUsage, triggerRecords,
} = require('./helpers/anchorTriggerEntrypointHarness');

const json = (value) => JSON.parse(JSON.stringify(value));

async function persistedEvent(pool, cycle) {
  const { rows } = await pool.query(
    `SELECT payload FROM acquisition_outbound_events
      WHERE tenant_id = '10' AND event_type = 'max_outbound_control' AND payload->>'cycleId' = $1`, [cycle.cycleId]);
  assert.equal(rows.length, 1, 'exactly one canonical control event per cycle');
  return rows[0].payload;
}

async function usageRowCount(pool, missionId) {
  const { rows } = await pool.query('SELECT count(*)::int AS n FROM api_usage_events WHERE mission_id = $1', [missionId]);
  return rows[0].n;
}

function assertPersistedEqualsReturned(cycle, event) {
  // The persisted objects are exactly the returned ones (JSON round trip of the same values).
  assert.deepEqual(event.triggerEventExecution, json(cycle.triggerEventExecution));
  assert.deepEqual(event.triggerEventReporting, json(cycle.triggerEventReporting));
  const persistedFunnel = event.triggerEventExecution.researchFunnel;
  const returnedFunnel = json(cycle.triggerEventExecution.researchFunnel);
  assert.ok(persistedFunnel, 'research funnel is persisted');
  assert.deepEqual(persistedFunnel, returnedFunnel);
  assert.deepEqual(persistedFunnel.qualification, returnedFunnel.qualification);
  assert.deepEqual(persistedFunnel.dispositions, returnedFunnel.dispositions);
  assert.ok(persistedFunnel.dispositions.length <= 200, 'dispositions stay bounded');
  // The reporting copy carries the same funnel (one reporting path, not a second one).
  assert.deepEqual(event.triggerEventReporting.researchFunnel, returnedFunnel);
  assert.deepEqual(event.triggerEventReporting.executionRouting, event.triggerEventExecution);
}

test('persisted control event carries the returned research funnel: zero-yield cycle', { timeout: 300000 }, async (t) => {
  const pool = await startHarness(t);
  const { mission, source } = await installMission(pool);
  await seedLegacyBacklog(pool, mission);
  const net = await installNetworkBoundary(t, pool, source, () => []);

  const cycle = await runBoundedMaxOutboundControl(controlOptions(pool));
  assert.ok(cycle.programId && !cycle.halted, `control loop must complete: ${cycle.halted}`);
  const event = await persistedEvent(pool, cycle);
  assertPersistedEqualsReturned(cycle, event);

  const funnel = event.triggerEventExecution.researchFunnel;
  assert.equal(funnel.searchCalls, 8);
  assert.equal(funnel.organicResults, 0);
  assert.equal(event.triggerEventExecution.objectiveExecutionStatus, 'executed_no_qualifying_evidence');
  assert.equal(funnel.qualification.qualified, 0);
  assert.equal(event.triggerEventExecution.providerCallsAttempted, 8);

  // Persistence performed no provider call and no extra spend record.
  assert.equal(net.serpCalls.length, 8);
  // Zero organic results means no trigger source page was retrieved; the only fetches are the
  // seeded legacy backlog's own website investigations (unchanged legacy behavior).
  assert.ok(net.pageFetches.every((url) => /legacy-backlog-\d\.example/.test(String(url))), JSON.stringify(net.pageFetches.slice(0, 3)));
  assert.equal((await serpUsage(pool, mission.id)).length, 8);
  assert.equal((await triggerRecords(pool, mission.id)).filter((r) => r.record_kind === 'delivered').length, 0);
});

test('persisted control event carries the returned research funnel: successful qualification cycle', { timeout: 300000 }, async (t) => {
  const pool = await startHarness(t);
  const { mission, source } = await installMission(pool);
  await seedLegacyBacklog(pool, mission);
  const names = {
    [C.opening_or_expansion]: 'Granite Distribution',
    [C.regulatory_or_compliance]: 'Elm Manufacturing',
    [C.construction_turnover_or_occupancy]: 'Pine Office Group',
    [C.hiring_shortage]: 'Brookside School District',
  };
  const net = await installNetworkBoundary(t, pool, source, (category) => names[category] ? [{
    title: `Event notice ${category}`,
    link: `https://persistence.test/${category}`,
    snippet: 'new location expansion sanitation compliance renovation occupancy staffing shortage',
    pageHtml: pageHtmlForCategory(category, names[category], 'Nashua'),
  }] : []);

  const cycle = await runBoundedMaxOutboundControl(controlOptions(pool));
  assert.ok(cycle.programId && !cycle.halted, `control loop must complete: ${cycle.halted}`);
  const event = await persistedEvent(pool, cycle);
  assertPersistedEqualsReturned(cycle, event);

  const funnel = event.triggerEventExecution.researchFunnel;
  assert.ok(funnel.qualification.qualified >= 1, JSON.stringify(funnel.qualification));
  assert.ok(funnel.dispositions.some((d) => d.disposition === 'qualified'));
  assert.ok(funnel.sourceRetrieval.retrieved >= 1);
  assert.ok(['partially_fulfilled', 'executed_pending_allocation', 'completed']
    .includes(event.triggerEventExecution.objectiveExecutionStatus), event.triggerEventExecution.objectiveExecutionStatus);
  const delivered = (await triggerRecords(pool, mission.id)).filter((r) => r.record_kind === 'delivered');
  assert.equal(delivered.length, funnel.qualification.qualified, 'allocation unchanged by persistence');

  // Spend and provider usage are exactly what research made; persistence added none.
  const usage = await serpUsage(pool, mission.id);
  assert.equal(usage.length, net.serpCalls.length);
  assert.equal(await usageRowCount(pool, mission.id), usage.length);
  assert.equal(event.triggerEventExecution.cycleProviderUsage.serpQueries, net.serpCalls.length);
  // Outbound stays off: nothing prepared or sent.
  assert.equal(event.preparedAdded, 0);
  assert.equal(event.sentToday, 0);
});

test('a budget-blocked cycle persists the same routing it returns, and carries no funnel when none ran', { timeout: 240000 }, async (t) => {
  const pool = await startHarness(t);
  const { mission, source } = await installMission(pool, { serpQueries: 0 });
  await seedLegacyBacklog(pool, mission);
  await installNetworkBoundary(t, pool, source, () => assert.fail('no Serp call may be made'));

  const cycle = await runBoundedMaxOutboundControl(controlOptions(pool));
  assert.ok(cycle.programId && !cycle.halted);
  const event = await persistedEvent(pool, cycle);
  assert.deepEqual(event.triggerEventExecution, json(cycle.triggerEventExecution));
  assert.deepEqual(event.triggerEventReporting ?? null, json(cycle.triggerEventReporting ?? null));
  assert.equal(event.triggerEventExecution.objectiveExecutionStatus, 'research_blocked');
  assert.equal(event.triggerEventExecution.providerCallsAttempted, 0);
  assert.equal((await serpUsage(pool, mission.id)).length, 0);
});
