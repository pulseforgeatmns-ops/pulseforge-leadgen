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