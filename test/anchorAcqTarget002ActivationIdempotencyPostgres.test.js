'use strict';

require('./helpers/denyExternalProviders.cjs');
const fs = require('node:fs');
const path = require('node:path');
const test = require('node:test');
const assert = require('node:assert/strict');
const { Pool } = require('pg');
const { startDisposablePostgres } = require('./helpers/disposablePostgres');

const ALLOCATION_MIGRATION = path.join(__dirname, '..', 'migrations', '2026-12-07-anchor-trigger-event-allocation.sql');

const LEGACY = {
  id: 'mission_predecessor_idem',
  client_id: 10,
  stage: 'discover',
  status: 'active',
  objective: 'Anchor',
  target_segment: 'anchor',
  campaign: 'anchor',
  title: 'Anchor',
  priority: 1,
  confidence: 0.5,
  owner: 'max',
  created_by: 'test',
  orchestration_mission_id: null,
  payload: {
    structuredMission: {
      market: { eligibleSubsegments: ['managed_facilities', 'restaurant_foh'] },
      geography: {
        cities: ['Manchester', 'Bedford', 'Londonderry', 'Hooksett', 'Auburn', 'Goffstown', 'Nashua', 'Merrimack'],
      },
    },
  },
  created_at: new Date().toISOString(),
  updated_at: new Date().toISOString(),
};

async function withPg(t, fn) {
  let pg;
  try {
    pg = await startDisposablePostgres('anchor-trigger-idem-');
  } catch (error) {
    t.skip(`disposable postgres unavailable: ${error.message.split('\n')[0]}`);
    return;
  }
  const pool = new Pool({ connectionString: pg.connectionString, max: 4 });
  t.after(async () => {
    await pool.end().catch(() => {});
    await pg.stop().catch(() => {});
  });
  await fn(pool);
}

test('repeated plan/admit/activate preserve mission pointer and allocation ledger', { timeout: 120000 }, async (t) => {
  await withPg(t, async (pool) => {
    await pool.query(fs.readFileSync(ALLOCATION_MIGRATION, 'utf8'));
    await pool.query(`CREATE TABLE acquisition_missions (
      id text PRIMARY KEY, tenant_id text, client_id int, stage text, status text, objective text,
      target_segment text, campaign text, title text, priority int, confidence numeric, owner text,
      created_by text, orchestration_mission_id text, payload jsonb, created_at timestamptz, updated_at timestamptz)`);
    await pool.query(`CREATE TABLE acquisition_outbound_programs (
      id text PRIMARY KEY, tenant_id text, mode text, source_mission_id text, policy jsonb,
      policy_hash text, scope_hash text, authorized_at timestamptz)`);
    await pool.query(`CREATE TABLE acquisition_outbound_envelopes (
      id text PRIMARY KEY, tenant_id text, program_id text, status text)`);
    await pool.query(`CREATE TABLE acquisition_outbound_items (
      id text PRIMARY KEY, tenant_id text, envelope_id text, status text)`);

    const { triggerEventSuccessorMission } = require('../services/anchorTriggerEventMissionRevision');
    const { targetingStrategyHash } = require('../packages/acquisition-mission/AnchorTriggerEventTargeting');
    const mission = triggerEventSuccessorMission(LEGACY);
    await pool.query(`INSERT INTO acquisition_missions VALUES ($1,'10',$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14::jsonb,$15,$16)`, [
      mission.id, mission.clientId, mission.stage, mission.status, mission.objective, mission.targetSegment,
      mission.campaign, mission.title, mission.priority, mission.confidence, mission.owner, mission.createdBy,
      mission.orchestrationMissionId, JSON.stringify(mission), mission.createdAt, mission.updatedAt,
    ]);
    const programId = 'prog_idem';
    await pool.query(`INSERT INTO acquisition_outbound_programs VALUES ($1,'10','shadow',$2,'{}'::jsonb,'ph','sh',now())`, [
      programId, mission.id,
    ]);

    const targetingHash = targetingStrategyHash(mission.structuredMission.targetingStrategy);
    const { processTriggerEventResearchCycle } = require('../services/anchorTriggerEventCycle');
    const mk = (id, cat) => ({
      name: `Org ${id}`,
      organizationKey: `org-idem-${id}`,
      location: 'Manchester, NH',
      vertical: 'school',
      primaryTriggerCategory: cat,
      evidenceUrl: `https://example.test/${id}`,
      evidenceSummary: 'Custodial staffing vacancy',
      triggerEvidence: { evidenceUrl: `https://example.test/${id}`, evidenceSummary: 'Custodial staffing vacancy', observedFacts: ['vacancy'] },
    });
    await processTriggerEventResearchCycle(pool, {
      source: { id: mission.id, payload: mission },
      cycleId: 'idem-cycle-1',
      candidates: [mk(1, 'opening_or_expansion')],
    });
    const beforeRows = (await pool.query(
      `SELECT count(*)::int AS n FROM anchor_trigger_event_records WHERE mission_id=$1 AND targeting_hash=$2`,
      [mission.id, targetingHash],
    )).rows[0].n;
    assert.equal(beforeRows, 1);

    const activate = require('../scripts/activateAnchorTriggerEventTargetingMission.js');
    const p1 = await activate.plan(pool);
    const a1 = await activate.admit(pool);
    const act1 = await activate.activateProgram(pool);
    assert.equal(p1.revisionSatisfied, true);
    assert.equal(p1.successorMissionId, mission.id);
    assert.equal(a1.idempotent, true);
    assert.equal(act1.idempotent, true);

    const p2 = await activate.plan(pool);
    await activate.admit(pool);
    await activate.activateProgram(pool);
    assert.equal(p2.successorMissionId, mission.id);

    const programAfter = (await pool.query('SELECT source_mission_id FROM acquisition_outbound_programs WHERE id=$1', [programId])).rows[0];
    assert.equal(programAfter.source_mission_id, mission.id);
    const missionCount = (await pool.query(`SELECT count(*)::int AS n FROM acquisition_missions`)).rows[0].n;
    assert.equal(missionCount, 1);
    const afterRows = (await pool.query(
      `SELECT count(*)::int AS n FROM anchor_trigger_event_records WHERE mission_id=$1 AND targeting_hash=$2`,
      [mission.id, targetingHash],
    )).rows[0].n;
    assert.equal(afterRows, beforeRows);
  });
});