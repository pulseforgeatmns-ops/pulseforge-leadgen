'use strict';

const { describe, it } = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');

describe('replacement canary expired envelope rollout', () => {
  it('skips supersede with envelope_expired_preserved when pinned envelope is expired', () => {
    const src = fs.readFileSync(
      path.join(__dirname, '../scripts/engineering/replacementCanaryReviewOrchestrator.cjs'),
      'utf8',
    );
    assert.match(src, /if \(env\.status === 'expired'\)/);
    assert.match(src, /reason: 'envelope_expired_preserved'/);
    assert.doesNotMatch(src, /env\.status === 'expired'[\s\S]{0,120}envelope_not_frozen/);
  });
});