'use strict';

const { describe, it } = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');

const orchestratorPath = path.join(__dirname, '../scripts/engineering/replacementCanaryReviewOrchestrator.cjs');

describe('replacement canary expired envelope rollout', () => {
  it('preserves expired pinned envelope instead of envelope_not_frozen', () => {
    const src = fs.readFileSync(orchestratorPath, 'utf8');
    const expiredIdx = src.indexOf("reason: 'envelope_expired_preserved'");
    const frozenDieIdx = src.indexOf("die('envelope_not_frozen'");
    assert.ok(expiredIdx > 0);
    assert.ok(frozenDieIdx > expiredIdx);
    assert.match(src, /env\.status === 'expired'/);
  });

  it('prepare-only mode skips DDL migration bootstrap', () => {
    const src = fs.readFileSync(orchestratorPath, 'utf8');
    assert.match(src, /--prepare-replacement-canary/);
    assert.match(src, /prepareOnly \? 'prepare_replacement_canary'/);
    assert.match(src, /skipped: true, reason: 'prepare_replacement_canary'/);
  });

  it('supersedePinnedEnvelope returns skip for expired status without mutating', async () => {
    const mod = require(orchestratorPath);
    const queries = [];
    const pool = {
      query: async (sql, params) => {
        queries.push({ sql, params });
        return {
          rows: [{
            id: 'daily_54ebcd884d30551f19cc0c8a',
            tenant_id: '10',
            program_id: 'outbound_9efe7a42b887124b7533c6d5',
            status: 'expired',
            local_day: '2026-12-02',
          }],
        };
      },
    };
    const result = await mod.supersedePinnedEnvelope(pool, { id: '33', role: 'admin' });
    assert.equal(result.skipped, true);
    assert.equal(result.reason, 'envelope_expired_preserved');
    assert.equal(result.status, 'expired');
    assert.equal(queries.length, 1);
    assert.match(queries[0].sql, /FOR SHARE/);
    assert.doesNotMatch(queries.join(' '), /UPDATE acquisition_outbound_envelopes/i);
  });
});