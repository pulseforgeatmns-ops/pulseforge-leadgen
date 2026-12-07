'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const {
  buildAnchorTriggerEventReconciliationReport,
  resolveCycleExecutionWindow,
} = require('../services/anchorTriggerEventReconciliationReport');

test('resolveCycleExecutionWindow reads started and completed timestamps from control event payload', async () => {
  const cycleId = 'moc_10_abc123def4567890';
  const pool = {
    query: async (sql, params) => {
      if (/max_outbound_control/.test(sql)) {
        return {
          rows: [{
            created_at: new Date('2026-12-07T10:00:00.000Z'),
            payload: {
              cycleId,
              cycleStartedAt: '2026-12-07T10:00:01.000Z',
              cycleCompletedAt: '2026-12-07T10:05:00.000Z',
            },
          }],
        };
      }
      throw new Error(sql);
    },
  };
  const window = await resolveCycleExecutionWindow(pool, '10', cycleId);
  assert.equal(window.found, true);
  assert.equal(window.startedAt, '2026-12-07T10:00:01.000Z');
  assert.equal(window.completedAt, '2026-12-07T10:05:00.000Z');
  assert.equal(window.cycleLevelSpendAttribution, false);
});

test('reconciliation scopes api usage to execution window not fixed interval', async () => {
  const cycleId = 'moc_10_abc123def4567890';
  const queries = [];
  const pool = {
    query: async (sql, params) => {
      queries.push({ sql, params });
      if (/max_outbound_control/.test(sql)) {
        return {
          rows: [{
            created_at: new Date('2026-12-07T10:00:00.000Z'),
            payload: {
              cycleId,
              cycleStartedAt: '2026-12-07T10:00:01.000Z',
              cycleCompletedAt: '2026-12-07T10:05:00.000Z',
            },
          }],
        };
      }
      if (/api_usage_events/.test(sql)) {
        if (params[1] === 'anchor_trigger_event_research') {
          return { rows: [] };
        }
        assert.equal(params[1], '2026-12-07T10:00:01.000Z');
        assert.equal(params[2], '2026-12-07T10:05:00.000Z');
        return { rows: [{ provider: 'google_places', operation: 'text_search', calls: 1, usd_sum: '0.04' }] };
      }
      if (/acquisition_outbound_programs/.test(sql)) return { rows: [] };
      if (/anchor_trigger_event_records/.test(sql)) return { rows: [{ n: 0 }] };
      if (/acquisition_outbound_envelopes/.test(sql)) {
        return { rows: [{ sent_items: 0, prepared_items: 0, open_envelopes: 0 }] };
      }
      return { rows: [] };
    },
  };
  const report = await buildAnchorTriggerEventReconciliationReport(pool, {
    tenantId: '10',
    missionId: 'm1',
    targetingHash: 'h1',
    cycleId,
  });
  assert.equal(report.providerUsageScope.mode, 'execution_window_fallback');
  assert.equal(report.providerUsage.length, 1);
  assert.ok(!queries.some(q => /interval '6 hours'/.test(q.sql)));
});