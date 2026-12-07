'use strict';

require('./helpers/denyExternalProviders.cjs');
const fs = require('node:fs');
const path = require('node:path');
const test = require('node:test');
const assert = require('node:assert/strict');
const { Pool } = require('pg');
const { startDisposablePostgres } = require('./helpers/disposablePostgres');

const MIGRATION = path.join(__dirname, '..', 'migrations', '2026-12-07-anchor-trigger-event-allocation.sql');

const CYCLES = [
  { active_purchasing_or_renewal: 3, opening_or_expansion: 2, regulatory_or_compliance: 2, construction_turnover_or_occupancy: 2, hiring_shortage: 1 },
  { active_purchasing_or_renewal: 3, opening_or_expansion: 3, regulatory_or_compliance: 2, construction_turnover_or_occupancy: 2, hiring_shortage: 2 },
  { active_purchasing_or_renewal: 2, opening_or_expansion: 2, regulatory_or_compliance: 1, construction_turnover_or_occupancy: 1, hiring_shortage: 2 },
];

const { buildQualifiedTriggerCandidate } = require('./helpers/triggerEventQualifiedCandidate');

function mk(id, category, city = 'Manchester') {
  return buildQualifiedTriggerCandidate(id, category, city);
}

function cycleCandidates(plan, startId) {
  const rows = [];
  let id = startId;
  for (const [category, count] of Object.entries(plan)) {
    for (let i = 0; i < count; i += 1) rows.push(mk(id++, category));
  }
  return rows;
}

async function withDisposablePostgres(t, fn) {
  let pg;
  try {
    pg = await startDisposablePostgres('anchor-trigger-event-');
  } catch (error) {
    t.skip(`disposable postgres unavailable: ${error.message.split('\n')[0]}`);
    return;
  }
  const pool = new Pool({ connectionString: pg.connectionString, max: 3 });
  // An idle client terminated by pg.stop() emits 'error' after the test ends;
  // that is teardown, not a test failure.
  pool.on('error', () => {});
  t.after(async () => {
    await pool.end().catch(() => {});
    await pg.stop().catch(() => {});
  });
  await fn(pool);
}

test('cross-cycle allocation persists across runtime replacement', { timeout: 120000 }, async (t) => {
  await withDisposablePostgres(t, async (pool) => {
    await pool.query(fs.readFileSync(MIGRATION, 'utf8'));
    await pool.query(`CREATE TABLE IF NOT EXISTS acquisition_missions (
    id text PRIMARY KEY, tenant_id text, client_id int, stage text, status text, objective text,
    target_segment text, campaign text, title text, priority int, confidence numeric, owner text,
    created_by text, orchestration_mission_id text, payload jsonb, created_at timestamptz, updated_at timestamptz)`);
    const { triggerEventSuccessorMission } = require('../services/anchorTriggerEventMissionRevision');
    const cycle = require('../services/anchorTriggerEventCycle');
    const predecessor = {
      id: 'mission_predecessor_fixture',
      client_id: 10,
      stage: 'discover',
      status: 'active',
      objective: 'Anchor',
      target_segment: 'managed_facilities',
      payload: {
        structuredMission: {
          geography: { cities: ['Manchester', 'Bedford', 'Londonderry', 'Hooksett', 'Auburn', 'Goffstown', 'Nashua', 'Merrimack'] },
        },
      },
    };
    const mission = triggerEventSuccessorMission(predecessor);
    await pool.query(`INSERT INTO acquisition_missions (id,tenant_id,client_id,stage,status,objective,target_segment,payload,created_at,updated_at)
    VALUES ($1,'10',10,'discover','active',$2,'managed_facilities',$3::jsonb,now(),now()) ON CONFLICT DO NOTHING`,
    [mission.id, mission.objective, JSON.stringify(mission)]);
    const source = { id: mission.id, payload: mission };
    let nextId = 1;
    const summaries = [];
    const connectionString = pool.options.connectionString;
    for (let i = 0; i < CYCLES.length; i += 1) {
      const freshPool = new Pool({ connectionString, max: 2 });
      const result = await cycle.processTriggerEventResearchCycle(freshPool, {
        source,
        cycleId: `cycle-${i + 1}`,
        candidates: cycleCandidates(CYCLES[i], nextId),
      });
      nextId += Object.values(CYCLES[i]).reduce((a, b) => a + b, 0);
      summaries.push(result);
      await freshPool.end();
    }
    const finalPool = new Pool({ connectionString, max: 2 });
    const rebuilt = await cycle.buildMaxTriggerEventReporting(finalPool, source, { researchOnly: true });
    await finalPool.end();
    assert.equal(rebuilt.missionRevisionId, mission.id);
    assert.equal(rebuilt.allocation.qualifiedTotal, 30);
    assert.equal(rebuilt.allocation.qualifiedByCategory.active_purchasing_or_renewal, 8);
    assert.equal(rebuilt.allocation.qualifiedByCategory.opening_or_expansion, 7);
    assert.equal(rebuilt.allocation.qualifiedByCategory.regulatory_or_compliance, 5);
    assert.equal(rebuilt.allocation.qualifiedByCategory.construction_turnover_or_occupancy, 5);
    assert.equal(rebuilt.allocation.qualifiedByCategory.hiring_shortage, 5);
    assert.ok(rebuilt.allocation.hiringShortageShare < 0.2 + 1e-9);
    assert.equal(rebuilt.missionComplete, true);
    assert.equal(Object.keys(summaries[2].allocation.deficits || {}).length, 0);
    assert.equal(summaries[0].allocation.qualifiedTotal, 10);
    assert.equal(summaries[1].allocation.qualifiedTotal, 22);
    assert.equal(summaries[2].allocation.qualifiedTotal, 30);
    const midObjectives = summaries[0].triggerEventResearch.objectives.filter(o => o.remainingCount != null);
    assert.ok(midObjectives.some(o => o.remainingCount > 0));
    const openMid = midObjectives.reduce((sum, o) => sum + o.remainingCount, 0);
    assert.equal(openMid, 20);
  });
});

test('duplicate replay and concurrent admission do not inflate counts', { timeout: 120000 }, async (t) => {
  await withDisposablePostgres(t, async (pool) => {
    await pool.query(fs.readFileSync(MIGRATION, 'utf8'));
    await pool.query(`CREATE TABLE IF NOT EXISTS acquisition_missions (
      id text PRIMARY KEY, tenant_id text, client_id int, stage text, status text, objective text,
      target_segment text, payload jsonb, created_at timestamptz, updated_at timestamptz)`);
    const { triggerEventSuccessorMission } = require('../services/anchorTriggerEventMissionRevision');
    const cycle = require('../services/anchorTriggerEventCycle');
    const mission = triggerEventSuccessorMission({
      id: 'mission_pred2', client_id: 10, objective: 'Anchor',
      payload: { structuredMission: { geography: { cities: ['Manchester'] } } },
    });
    await pool.query(`INSERT INTO acquisition_missions (id,tenant_id,client_id,stage,status,objective,target_segment,payload,created_at,updated_at)
      VALUES ($1,'10',10,'discover','active',$2,'x',$3::jsonb,now(),now()) ON CONFLICT DO NOTHING`,
    [mission.id, mission.objective, JSON.stringify(mission)]);
    const source = { id: mission.id, payload: mission };
    const row = mk(9001, 'opening_or_expansion');
    await cycle.processTriggerEventResearchCycle(pool, { source, cycleId: 'c1', candidates: [row] });
    const replay = await cycle.processTriggerEventResearchCycle(pool, { source, cycleId: 'c1-replay', candidates: [row] });
    assert.equal(replay.duplicates, 1);
    const concurrent = await Promise.all([
      cycle.processTriggerEventResearchCycle(pool, { source, cycleId: 'race-a', candidates: [mk(9002, 'regulatory_or_compliance')] }),
      cycle.processTriggerEventResearchCycle(pool, { source, cycleId: 'race-b', candidates: [mk(9002, 'regulatory_or_compliance')] }),
    ]);
    const state = await cycle.loadMissionAllocationState(pool, source);
    assert.equal(state.allocation.qualifiedByCategory.regulatory_or_compliance, 1);
    assert.ok(concurrent.some(r => r.duplicates >= 1) || state.duplicateCount >= 1);
  });
});

test('evidence invalidation removes delivered org and reopens deficits', { timeout: 120000 }, async (t) => {
  await withDisposablePostgres(t, async (pool) => {
    await pool.query(fs.readFileSync(MIGRATION, 'utf8'));
    await pool.query(`CREATE TABLE IF NOT EXISTS acquisition_missions (id text PRIMARY KEY, tenant_id text, client_id int, payload jsonb)`);
    const { triggerEventSuccessorMission } = require('../services/anchorTriggerEventMissionRevision');
    const cycle = require('../services/anchorTriggerEventCycle');
    const mission = triggerEventSuccessorMission({ id: 'mission_pred3', client_id: 10, objective: 'Anchor', payload: {} });
    await pool.query(`INSERT INTO acquisition_missions (id,tenant_id,client_id,payload) VALUES ($1,'10',10,$2::jsonb) ON CONFLICT DO NOTHING`,
      [mission.id, JSON.stringify(mission)]);
    const source = { id: mission.id, payload: mission };
    const row = mk(8001, 'construction_turnover_or_occupancy');
    await cycle.processTriggerEventResearchCycle(pool, { source, cycleId: 'inv1', candidates: [row] });
    const reportBefore = await cycle.buildMaxTriggerEventReporting(pool, source, { researchOnly: true });
    assert.equal(reportBefore.missionComplete, false);
    await cycle.invalidateOrganization(pool, { source, organizationKey: row.organizationKey, reason: 'procurement_closed' });
    const after = await cycle.loadMissionAllocationState(pool, source);
    assert.equal(after.allocation.qualifiedByCategory.construction_turnover_or_occupancy, 0);
    assert.equal(after.complete, false);
    const report = await cycle.buildMaxTriggerEventReporting(pool, source, { researchOnly: true });
    assert.ok(report.allocation.deficits.construction_turnover_or_occupancy >= 1);
    assert.ok(report.triggerEventResearch.outstandingCategories.some(
      c => c.category === 'construction_turnover_or_occupancy' && c.remaining >= 1,
    ));
  });
});

test('hiring inventory promotes only when delivered batch stays under 20% hiring', { timeout: 120000 }, async (t) => {
  await withDisposablePostgres(t, async (pool) => {
    await pool.query(fs.readFileSync(MIGRATION, 'utf8'));
    const { triggerEventSuccessorMission } = require('../services/anchorTriggerEventMissionRevision');
    const cycle = require('../services/anchorTriggerEventCycle');
    const mission = triggerEventSuccessorMission({ id: 'mission_hiring', client_id: 10, objective: 'Anchor', payload: {} });
    const source = { id: mission.id, payload: mission };
    const hiringOnly = await cycle.processTriggerEventResearchCycle(pool, {
      source, cycleId: 'h1', candidates: [mk(5001, 'hiring_shortage')],
    });
    const pending = await pool.query(`SELECT record_kind FROM anchor_trigger_event_records
      WHERE mission_id=$1 AND organization_key=$2`, [mission.id, 'org-5001']);
    assert.equal(pending.rows[0]?.record_kind, 'inventory_pending');
    assert.equal(hiringOnly.allocation.qualifiedByCategory.hiring_shortage, 0);
    const nonHiring = [];
    for (let i = 0; i < 8; i += 1) nonHiring.push(mk(6000 + i, 'active_purchasing_or_renewal'));
    for (let i = 0; i < 7; i += 1) nonHiring.push(mk(6100 + i, 'opening_or_expansion'));
    for (let i = 0; i < 2; i += 1) nonHiring.push(mk(6200 + i, 'regulatory_or_compliance'));
    for (let i = 0; i < 2; i += 1) nonHiring.push(mk(6300 + i, 'construction_turnover_or_occupancy'));
    await cycle.processTriggerEventResearchCycle(pool, { source, cycleId: 'h2', candidates: nonHiring });
    const state = await cycle.loadMissionAllocationState(pool, source);
    assert.equal(state.allocation.qualifiedByCategory.hiring_shortage, 1);
    assert.ok(state.allocation.hiringShortageShare < 0.2 + 1e-9);
  });
});

test('tenant and mission revision isolation', { timeout: 120000 }, async (t) => {
  await withDisposablePostgres(t, async (pool) => {
    await pool.query(fs.readFileSync(MIGRATION, 'utf8'));
    const { triggerEventSuccessorMission } = require('../services/anchorTriggerEventMissionRevision');
    const cycle = require('../services/anchorTriggerEventCycle');
    const mission10 = triggerEventSuccessorMission({ id: 'mission_t10', client_id: 10, objective: 'Anchor', payload: {} });
    const mission13 = triggerEventSuccessorMission({ id: 'mission_t13', client_id: 13, objective: 'Other', payload: {} });
    const source10 = { id: mission10.id, payload: mission10 };
    const source13 = { id: mission13.id, payload: { ...mission13, tenantId: '13' } };
    await cycle.processTriggerEventResearchCycle(pool, {
      source: source10, cycleId: 't10', candidates: [mk(7001, 'opening_or_expansion')],
    });
    const otherTenant = await cycle.loadMissionAllocationState(pool, source13);
    assert.equal(otherTenant.allocation.qualifiedTotal, 0);
    const { rows } = await pool.query('SELECT tenant_id, mission_id FROM anchor_trigger_event_records');
    assert.ok(rows.every(r => r.tenant_id === '10' && r.mission_id === mission10.id));
  });
});

test('migration applies idempotently without touching acquisition_missions', { timeout: 60000 }, async (t) => {
  await withDisposablePostgres(t, async (pool) => {
    const sql = fs.readFileSync(MIGRATION, 'utf8');
    await pool.query(`CREATE TABLE acquisition_missions (id text PRIMARY KEY, payload jsonb)`);
    await pool.query(`INSERT INTO acquisition_missions VALUES ('legacy', '{"x":1}'::jsonb)`);
    await pool.query(sql);
    await pool.query(sql);
    const legacy = await pool.query(`SELECT payload FROM acquisition_missions WHERE id='legacy'`);
    assert.deepEqual(legacy.rows[0].payload, { x: 1 });
    const idx = await pool.query(`SELECT indexname FROM pg_indexes WHERE tablename='anchor_trigger_event_records'`);
    const names = idx.rows.map(r => r.indexname);
    assert.ok(names.some(n => n.includes('delivered_org')));
    assert.ok(names.some(n => n.includes('active_solicitation')));
  });
});

test('advisory xact lock shares transaction with admission inserts', { timeout: 120000 }, async (t) => {
  await withDisposablePostgres(t, async (pool) => {
    await pool.query(fs.readFileSync(MIGRATION, 'utf8'));
    const store = require('../services/anchorTriggerEventAllocationStore');
    const src = fs.readFileSync(require.resolve('../services/anchorTriggerEventAllocationStore.js'), 'utf8');
    const fnStart = src.indexOf('async function processTriggerEventResearchCycle');
    const fnBody = src.slice(fnStart, src.indexOf('async function invalidateOrganization', fnStart));
    assert.match(fnBody, /BEGIN[\s\S]*pg_advisory_xact_lock[\s\S]*insertRecord/);
    assert.match(fnBody, /insertRecord[\s\S]*COMMIT/);
    const mission = require('../services/anchorTriggerEventMissionRevision').triggerEventSuccessorMission({
      id: 'mission_lock', client_id: 10, payload: {},
    });
    const result = await store.processTriggerEventResearchCycle(pool, {
      source: { id: mission.id, payload: mission },
      cycleId: 'lock-tx',
      candidates: [mk(7101, 'regulatory_or_compliance')],
    });
    assert.equal(result.admitted, 1);
    const lockAfter = await pool.query(`SELECT count(*)::int AS n FROM pg_locks WHERE locktype='advisory'`);
    assert.equal(lockAfter.rows[0].n, 0);
  });
});
test('pending inventory never reduces delivered-objective deficits; promotion is durable and ordered by delivery', { timeout: 120000 }, async (t) => {
  await withDisposablePostgres(t, async (pool) => {
    await pool.query(fs.readFileSync(MIGRATION, 'utf8'));
    const { triggerEventSuccessorMission } = require('../services/anchorTriggerEventMissionRevision');
    const cycle = require('../services/anchorTriggerEventCycle');
    const mission = triggerEventSuccessorMission({ id: 'mission_pending_deficit', client_id: 10, objective: 'Anchor', payload: {} });
    const source = { id: mission.id, payload: mission };
    // Cycle 1: a hiring organization first (1 of 1 → held as inventory_pending),
    // then five other organizations delivered. Record times are a day earlier
    // than now, as they would be across production cycles.
    await cycle.processTriggerEventResearchCycle(pool, { source, cycleId: 'pd1', candidates: [mk(7701, 'hiring_shortage')] });
    const others = [0, 1, 2, 3, 4].map((i) => mk(7710 + i, 'opening_or_expansion'));
    const c2 = await cycle.processTriggerEventResearchCycle(pool, { source, cycleId: 'pd2', candidates: others });
    await pool.query(`UPDATE anchor_trigger_event_records SET created_at = created_at - interval '1 day' WHERE mission_id = $1`, [mission.id]);
    await pool.query(`UPDATE anchor_trigger_event_records SET created_at = created_at - interval '1 hour'
      WHERE mission_id = $1 AND record_kind = 'inventory_pending'`, [mission.id]);

    const state = await cycle.loadMissionAllocationState(pool, source);
    assert.equal(state.fulfillment.pendingAllocation, 1);
    assert.equal(state.fulfillment.promotablePending, 1);
    assert.equal(state.fulfillment.deliveredQualified, 5);
    assert.equal(state.deliveredAllocation.deficits.hiring_shortage, 5, 'delivered-only deficit is untouched by pending');
    assert.equal(state.allocation.deficits.hiring_shortage, 4, 'only the projection counts the promotable row');
    const objective = (await cycle.buildMaxTriggerEventReporting(pool, source)).triggerEventResearch.objectives
      .find((o) => o.triggerCategory === 'hiring_shortage');
    assert.equal(objective.remainingCount, 5, 'the research objective Max delegates uses delivered deficits');
    assert.equal(c2.triggerEventResearch.objectives.find((o) => o.triggerCategory === 'hiring_shortage').remainingCount, 5);

    // Next cycle: reconciliation promotes the row, stamps promotedAt, and the
    // promoted row stays counted on every later rebuild.
    const c3 = await cycle.processTriggerEventResearchCycle(pool, { source, cycleId: 'pd3', candidates: [] });
    const { rows } = await pool.query(`SELECT record_kind, provenance->>'promotedAt' AS promoted_at FROM anchor_trigger_event_records
      WHERE mission_id = $1 AND organization_key = 'org-7701'`, [mission.id]);
    assert.equal(rows[0].record_kind, 'delivered');
    assert.ok(rows[0].promoted_at, 'promotion records its delivery time');
    assert.equal(c3.deliveredAllocation.qualifiedByCategory.hiring_shortage, 1);
    assert.equal(c3.fulfillment.pendingAllocation, 0);
    const after = await cycle.loadMissionAllocationState(pool, source);
    assert.equal(after.deliveredAllocation.qualifiedTotal, 6);
    assert.ok(after.deliveredAllocation.hiringShortageShare < 0.2);
  });
});
