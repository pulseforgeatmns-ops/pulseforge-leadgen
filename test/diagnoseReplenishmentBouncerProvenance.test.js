'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const { parseArgs } = require('../scripts/diagnoseReplenishmentBouncerProvenance');

test('parseArgs defaults and email filter', () => {
  assert.deepEqual(parseArgs([]), { days: 3, email: null });
  assert.deepEqual(parseArgs(['--days=7', '--email=Owner@Example.com']), {
    days: 7,
    email: 'owner@example.com',
  });
});

test('diagnose builds a tenant-scoped bouncer query without unused parameters', async () => {
  const { diagnose } = require('../scripts/diagnoseReplenishmentBouncerProvenance');
  const queries = [];
  const mockPool = {
    query: async (sql, params) => {
      queries.push({ sql, params });
      if (/api_usage_events/.test(sql)) return { rows: [] };
      if (/agent_log/.test(sql)) return { rows: [] };
      return { rows: [] };
    },
    end: async () => {},
  };
  await diagnose({ days: 1, email: null, pool: mockPool });
  const bouncer = queries.find(q => /api_usage_events/.test(q.sql));
  assert.ok(bouncer, 'expected bouncer query');
  assert.deepEqual(bouncer.params, [1, 10]);
  assert.match(bouncer.sql, /\$2::int/);
  assert.doesNotMatch(bouncer.sql, /\$3/);
});