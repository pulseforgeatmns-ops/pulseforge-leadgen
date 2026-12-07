'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');

test('bounded dispatch script calls fail-closed preflight before runBoundedMaxOutboundControl', () => {
  const src = fs.readFileSync(require.resolve('../scripts/anchorTriggerEventBoundedDispatch.cjs'), 'utf8');
  assert.match(src, /assertAnchorTriggerEventPreflightReady/);
  const mainBlock = src.slice(src.indexOf('async function main'));
  const preflightIdx = mainBlock.indexOf('assertAnchorTriggerEventPreflightReady');
  const runIdx = mainBlock.indexOf('runBoundedMaxOutboundControl');
  assert.ok(preflightIdx >= 0 && runIdx > preflightIdx);
});

test('assertAnchorTriggerEventPreflightReady throws with blockers when not ready', async (t) => {
  const { assertAnchorTriggerEventPreflightReady } = require('../services/anchorTriggerEventProductionPreflight');
  const prev = { ...process.env };
  t.after(() => { process.env = prev; });
  process.env.ANCHOR_GOVERNED_OUTBOUND_ENABLED = 'true';
  const pool = {
    query: async (sql) => {
      if (/acquisition_outbound_programs/.test(sql)) {
        return { rows: [{ id: 'prog', mode: 'shadow', source_mission_id: 'm1' }] };
      }
      if (/acquisition_missions/.test(sql)) {
        return { rows: [{ id: 'm1', tenant_id: '10', payload: {} }] };
      }
      if (/scout_research_only_grants/.test(sql)) return { rows: [] };
      if (/to_regclass/.test(sql)) return { rows: [{ rel: 'anchor_trigger_event_records' }] };
      if (/anchor_trigger_event_records/.test(sql)) return { rows: [] };
      throw new Error(`unexpected: ${sql.slice(0, 60)}`);
    },
  };
  await assert.rejects(
    () => assertAnchorTriggerEventPreflightReady(pool, { tenantId: '10', env: process.env }),
    (err) => err.code === 'anchor_trigger_event_preflight_blocked' && Array.isArray(err.blockers),
  );
});