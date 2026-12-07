'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const { inspectAnchorTriggerEventPreflight } = require('../services/anchorTriggerEventProductionPreflight');

const MISSION_ID = 'mission_anchor_trigger_events_d4485c27a777a54f886d';
const TARGETING_HASH = '12054f414cd97b4897a2aad1f45f2ae8d7fa93c59fac383b1d1517914a16ac26';

function missionRow() {
  const { triggerEventSuccessorMission } = require('../services/anchorTriggerEventMissionRevision');
  const mission = triggerEventSuccessorMission({
    id: 'legacy_mission',
    client_id: 10,
    payload: {
      structuredMission: {
        market: { eligibleSubsegments: ['managed_facilities', 'restaurant_foh'] },
        geography: {
          cities: ['Manchester', 'Bedford', 'Londonderry', 'Hooksett', 'Auburn', 'Goffstown', 'Nashua', 'Merrimack'],
        },
      },
    },
  });
  return {
    id: MISSION_ID,
    tenant_id: '10',
    payload: mission,
  };
}

function mockPool(handlers = {}) {
  return {
    query: async (sql, params) => {
      if (handlers.query) return handlers.query(sql, params);
      if (/anchor_email_recovery_control/.test(sql) && /to_regclass/.test(sql)) {
        return { rows: [{ control_table: null }] };
      }
      if (/acquisition_outbound_programs/.test(sql)) {
        return { rows: [{ id: 'prog', mode: 'shadow', source_mission_id: MISSION_ID }] };
      }
      if (/acquisition_missions/.test(sql) && params?.[1] === MISSION_ID) {
        return { rows: [missionRow()] };
      }
      if (/to_regclass\('public\.anchor_trigger_event_records'\)/.test(sql)) {
        return { rows: [{ rel: 'anchor_trigger_event_records' }] };
      }
      if (/anchor_trigger_event_records/.test(sql)) {
        return { rows: [] };
      }
      if (/scout_research_only_grants/.test(sql)) {
        return { rows: [] };
      }
      throw new Error(`unexpected sql: ${sql.slice(0, 80)}`);
    },
  };
}

test('preflight ready when all operator gates satisfied', async (t) => {
  const prev = { ...process.env };
  t.after(() => { process.env = prev; });
  process.env.ANCHOR_GOVERNED_OUTBOUND_ENABLED = 'false';
  process.env.ANCHOR_GOVERNED_PREPARATION_ENABLED = 'true';
  process.env.GOVERNED_OUTBOUND_DURABLE_SCHEDULING_ENABLED = 'false';
  process.env.SCOUT_ANCHOR_DISCOVERY_MEMORY_ENABLED = 'true';
  process.env.ANCHOR_PROCUREMENT_LIVE_SEARCH = 'false';
  delete process.env.ANCHOR_RESEARCH_PROVIDERS_PAUSED;
  delete process.env.ANCHOR_EMAIL_RECOVERY_MANIFEST_ID;
  delete process.env.ANCHOR_EMAIL_SCOPED_RESUME_ID;
  const pool = mockPool();
  const report = await inspectAnchorTriggerEventPreflight(pool, { env: process.env });
  assert.equal(report.ready, true, JSON.stringify(report.blockers));
  assert.equal(report.preparationGate.outboundDisabled, true);
  assert.equal(report.discoveryMemory.anchorDiscoveryMemoryEnabled, true);
  assert.equal(report.allocationSchema.available, true);
});

test('preflight blocks outbound send, durable scheduling, live procurement, missing discovery memory', async (t) => {
  const prev = { ...process.env };
  t.after(() => { process.env = prev; });
  process.env.ANCHOR_GOVERNED_OUTBOUND_ENABLED = 'true';
  process.env.ANCHOR_GOVERNED_PREPARATION_ENABLED = 'true';
  process.env.GOVERNED_OUTBOUND_DURABLE_SCHEDULING_ENABLED = 'true';
  process.env.SCOUT_ANCHOR_DISCOVERY_MEMORY_ENABLED = 'false';
  process.env.ANCHOR_PROCUREMENT_LIVE_SEARCH = 'true';
  delete process.env.ANCHOR_RESEARCH_PROVIDERS_PAUSED;
  delete process.env.ANCHOR_EMAIL_RECOVERY_MANIFEST_ID;
  const pool = mockPool();
  const report = await inspectAnchorTriggerEventPreflight(pool, { env: process.env });
  assert.equal(report.ready, false);
  assert.ok(report.blockers.includes('anchor_outbound_send_enabled'));
  assert.ok(report.blockers.includes('governed_outbound_durable_scheduling_enabled'));
  assert.ok(report.blockers.includes('scout_anchor_discovery_memory_required'));
  assert.ok(report.blockers.includes('anchor_procurement_live_search_enabled'));
});

test('preflight blocks mission id and targeting hash mismatch', async (t) => {
  const pool = mockPool({
    query: async (sql, params) => {
      if (/acquisition_outbound_programs/.test(sql)) {
        return { rows: [{ id: 'prog', mode: 'shadow', source_mission_id: 'other_mission_id' }] };
      }
      if (/acquisition_missions/.test(sql)) {
        return { rows: [{ ...missionRow(), id: 'other_mission_id' }] };
      }
      if (/to_regclass/.test(sql)) return { rows: [{ rel: 'anchor_trigger_event_records' }] };
      if (/scout_research_only_grants/.test(sql)) return { rows: [] };
      if (/anchor_trigger_event_records/.test(sql)) return { rows: [] };
      throw new Error(sql);
    },
  });
  const prev = { ...process.env };
  t.after(() => { process.env = prev; });
  process.env.ANCHOR_GOVERNED_OUTBOUND_ENABLED = 'false';
  process.env.ANCHOR_GOVERNED_PREPARATION_ENABLED = 'true';
  process.env.GOVERNED_OUTBOUND_DURABLE_SCHEDULING_ENABLED = 'false';
  process.env.SCOUT_ANCHOR_DISCOVERY_MEMORY_ENABLED = 'true';
  delete process.env.ANCHOR_EMAIL_RECOVERY_MANIFEST_ID;
  const report = await inspectAnchorTriggerEventPreflight(pool, {
    missionId: MISSION_ID,
    targetingHash: TARGETING_HASH,
    env: process.env,
  });
  assert.ok(report.blockers.includes('trigger_event_mission_id_mismatch'));
});

test('preflight blocks when anchor program is not shadow mode', async (t) => {
  const pool = mockPool({
    query: async (sql, params) => {
      if (/acquisition_outbound_programs/.test(sql)) {
        return { rows: [{ id: 'prog', mode: 'active', source_mission_id: MISSION_ID }] };
      }
      if (/acquisition_missions/.test(sql) && params?.[1] === MISSION_ID) {
        return { rows: [missionRow()] };
      }
      if (/to_regclass/.test(sql)) return { rows: [{ rel: 'anchor_trigger_event_records' }] };
      if (/scout_research_only_grants/.test(sql)) return { rows: [] };
      if (/anchor_trigger_event_records/.test(sql)) return { rows: [] };
      throw new Error(sql);
    },
  });
  const prev = { ...process.env };
  t.after(() => { process.env = prev; });
  process.env.ANCHOR_GOVERNED_OUTBOUND_ENABLED = 'false';
  process.env.ANCHOR_GOVERNED_PREPARATION_ENABLED = 'true';
  process.env.GOVERNED_OUTBOUND_DURABLE_SCHEDULING_ENABLED = 'false';
  process.env.SCOUT_ANCHOR_DISCOVERY_MEMORY_ENABLED = 'true';
  delete process.env.ANCHOR_EMAIL_RECOVERY_MANIFEST_ID;
  const report = await inspectAnchorTriggerEventPreflight(pool, { env: process.env });
  assert.ok(report.blockers.includes('anchor_program_not_shadow_active'));
});

test('preflight blocks missing allocation schema', async (t) => {
  const pool = mockPool({
    query: async (sql, params) => {
      if (/to_regclass/.test(sql)) return { rows: [{ rel: null }] };
      if (/acquisition_outbound_programs/.test(sql)) {
        return { rows: [{ id: 'prog', mode: 'shadow', source_mission_id: MISSION_ID }] };
      }
      if (/acquisition_missions/.test(sql) && params?.[1] === MISSION_ID) {
        return { rows: [missionRow()] };
      }
      if (/scout_research_only_grants/.test(sql)) return { rows: [] };
      throw new Error(sql);
    },
  });
  const prev = { ...process.env };
  t.after(() => { process.env = prev; });
  process.env.ANCHOR_GOVERNED_OUTBOUND_ENABLED = 'false';
  process.env.ANCHOR_GOVERNED_PREPARATION_ENABLED = 'true';
  process.env.GOVERNED_OUTBOUND_DURABLE_SCHEDULING_ENABLED = 'false';
  process.env.SCOUT_ANCHOR_DISCOVERY_MEMORY_ENABLED = 'true';
  delete process.env.ANCHOR_EMAIL_RECOVERY_MANIFEST_ID;
  const report = await inspectAnchorTriggerEventPreflight(pool, { env: process.env });
  assert.ok(report.blockers.includes('anchor_trigger_allocation_schema_missing'));
});