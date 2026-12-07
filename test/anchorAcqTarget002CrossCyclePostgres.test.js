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

function mk(id, category, city = 'Manchester') {
  const base = {
    name: `Org ${id}`,
    organizationKey: `org-${id}`,
    location: `${city}, NH`,
    vertical: category === 'hiring_shortage' ? 'school' : 'manufacturer',
    primaryTriggerCategory: category,
    evidenceUrl: `https://example.test/${id}`,
  };
  let evidenceSummary = `Verified ${category} facility signal for org ${id}`;
  if (category === 'active_purchasing_or_renewal') {
    evidenceSummary = 'Janitorial RFP solicitation open for vendor proposals';
  } else if (category === 'hiring_shortage') {
    evidenceSummary = 'Custodial staffing vacancy with unfilled janitorial roles';
  }
  const triggerEvidence = {
    evidenceUrl: base.evidenceUrl,
    evidenceSummary,
    ...(category === 'active_purchasing_or_renewal' ? { opportunityStatus: 'open' } : {}),
    ...(category === 'hiring_shortage' ? { observedFacts: ['staffing gap', 'vacancy'] } : {}),
  };
  return { ...base, evidenceSummary, triggerEvidence, observedFacts: triggerEvidence.observedFacts };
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

test('evidence invalidation removes delivered org from completion batch', { timeout: 120000 }, async (t) => {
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
    await cycle.invalidateOrganization(pool, { source, organizationKey: row.organizationKey, reason: 'procurement_closed' });
    const after = await cycle.loadMissionAllocationState(pool, source);
    assert.equal(after.allocation.qualifiedByCategory.construction_turnover_or_occupancy, 0);
    assert.equal(after.complete, false);
  });
});