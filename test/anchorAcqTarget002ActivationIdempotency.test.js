'use strict';

require('./helpers/denyExternalProviders.cjs');
const test = require('node:test');
const assert = require('node:assert/strict');

const LEGACY_SOURCE = {
  id: 'mission_anchor_weekend_20261003_approved_market',
  client_id: 10,
  objective: 'Anchor acquisition',
  payload: {
    structuredMission: {
      market: { eligibleSubsegments: ['managed_facilities', 'restaurant_foh'] },
      geography: {
        cities: ['Manchester', 'Bedford', 'Londonderry', 'Hooksett', 'Auburn', 'Goffstown', 'Nashua', 'Merrimack'],
      },
    },
  },
};

function activeTriggerMissionRow() {
  const { triggerEventSuccessorMission } = require('../services/anchorTriggerEventMissionRevision');
  const mission = triggerEventSuccessorMission(LEGACY_SOURCE);
  return {
    id: mission.id,
    tenant_id: '10',
    client_id: 10,
    payload: mission,
  };
}

test('revision satisfaction detects canonical targeting on active mission', () => {
  const { evaluateRevisionSatisfaction } = require('../services/anchorTriggerEventActivationIdempotency');
  const legacy = evaluateRevisionSatisfaction(LEGACY_SOURCE);
  assert.equal(legacy.satisfied, false);
  const active = evaluateRevisionSatisfaction(activeTriggerMissionRow());
  assert.equal(active.satisfied, true);
  assert.equal(active.activeTargetingHash, active.canonicalTargetingHash);
});

test('plan treats satisfied revision as current mission (no new successor id)', async () => {
  const active = activeTriggerMissionRow();
  const programId = 'prog_anchor_test';
  const queries = [];
  const db = {
    query: async (sql, params) => {
      queries.push(sql);
      if (/FROM acquisition_outbound_programs/.test(sql)) {
        return { rows: [{ id: programId, mode: 'shadow', source_mission_id: active.id, policy: {} }] };
      }
      if (/FROM acquisition_missions/.test(sql) && params?.[1] === active.id) {
        return { rows: [active] };
      }
      if (/count\(\*\)/.test(sql)) return { rows: [{ n: 0 }] };
      return { rows: [] };
    },
  };
  const { plan } = require('../scripts/activateAnchorTriggerEventTargetingMission.js');
  const review = await plan(db);
  assert.equal(review.revisionSatisfied, true);
  assert.equal(review.currentMissionId, active.id);
  assert.equal(review.successorMissionId, active.id);
  assert.equal(review.targetingStrategyHash, review.targetingStrategyHash);
});

test('admit and activate are idempotent when revision satisfied', async () => {
  const active = activeTriggerMissionRow();
  const db = {
    query: async (sql, params) => {
      if (/FROM acquisition_outbound_programs/.test(sql)) {
        return { rows: [{ id: 'prog', mode: 'shadow', source_mission_id: active.id }] };
      }
      if (/FROM acquisition_missions/.test(sql)) return { rows: [active] };
      if (/count\(\*\)/.test(sql)) return { rows: [{ n: 0 }] };
      if (/INSERT INTO acquisition_missions/.test(sql)) {
        throw new Error('must_not_insert_when_revision_satisfied');
      }
      return { rows: [{ id: active.id }] };
    },
  };
  const { admit, activateProgram } = require('../scripts/activateAnchorTriggerEventTargetingMission.js');
  const admitted = await admit(db);
  assert.equal(admitted.idempotent, true);
  assert.equal(admitted.admitted, false);
  const activated = await activateProgram(db);
  assert.equal(activated.idempotent, true);
  assert.equal(activated.activated, false);
  assert.equal(activated.sourceMissionId, active.id);
});

test('production procurement adapter returns no synthetic candidates by default', async () => {
  const prev = process.env.ANCHOR_PROCUREMENT_LIVE_SEARCH;
  delete process.env.ANCHOR_PROCUREMENT_LIVE_SEARCH;
  const { createGovernmentProcurementAdapter, productionFixtureLaneDisabled } = require('../services/anchorGovernmentProcurementDiscovery');
  assert.equal(productionFixtureLaneDisabled(), true);
  const adapter = createGovernmentProcurementAdapter();
  const out = await adapter.discover({ tenantId: '10', geography: { cities: ['Manchester'] } });
  assert.equal(out.candidates.length, 0);
  if (prev === undefined) delete process.env.ANCHOR_PROCUREMENT_LIVE_SEARCH;
  else process.env.ANCHOR_PROCUREMENT_LIVE_SEARCH = prev;
});