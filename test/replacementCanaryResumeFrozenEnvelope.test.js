'use strict';

const { describe, it } = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');

const {
  capsBlockNewPreparation,
  findResumableReplacementEnvelope,
  SUPERSEDE_ENVELOPE_ID,
  PROGRAM_ID,
  TENANT_ID,
} = require('../scripts/engineering/replacementCanaryReviewOrchestrator.cjs');

describe('replacement canary resume frozen envelope', () => {
  it('prepare-only path documents resume_existing_frozen_envelope', () => {
    const src = fs.readFileSync(
      path.join(__dirname, '../scripts/engineering/replacementCanaryReviewOrchestrator.cjs'),
      'utf8',
    );
    assert.match(src, /resume_existing_frozen_envelope/);
    assert.match(src, /findResumableReplacementEnvelope/);
    assert.match(src, /if \(prepareOnly\)[\s\S]{0,400}findResumableReplacementEnvelope/);
  });

  it('capsBlockNewPreparation allows resume only when caps are exhausted, not policy window', () => {
    assert.equal(capsBlockNewPreparation({ eligible: true }), false);
    assert.equal(
      capsBlockNewPreparation({
        eligible: false,
        windowBlock: 'outside_policy_window',
        caps: { todayRemaining: 0, totalRemaining: 0 },
      }),
      false,
    );
    assert.equal(
      capsBlockNewPreparation({
        eligible: false,
        windowBlock: null,
        caps: { todayRemaining: 0, totalRemaining: 1 },
      }),
      true,
    );
  });

  it('findResumableReplacementEnvelope returns today frozen replacement with pending items', async () => {
    const envelopeId = 'daily_4a6824746dd3565aa8bc1ccc9f9aef4c';
    const queries = [];
    const pool = {
      query: async (sql, params) => {
        queries.push({ sql, params });
        if (sql.includes('acquisition_outbound_envelopes') && sql.includes('LIMIT 1')) {
          assert.equal(params[0], TENANT_ID);
          assert.equal(params[1], PROGRAM_ID);
          assert.equal(params[3], SUPERSEDE_ENVELOPE_ID);
          return {
            rows: [{
              id: envelopeId,
              status: 'frozen',
              local_day: '2026-12-03',
              program_id: PROGRAM_ID,
              approval_id: null,
            }],
          };
        }
        if (sql.includes('acquisition_outbound_items')) {
          return { rows: [{ n: 1 }] };
        }
        return { rows: [] };
      },
    };
    const row = await findResumableReplacementEnvelope(pool, {
      eligible: false,
      windowBlock: null,
      localDay: '2026-12-03',
      caps: { todayRemaining: 0, totalRemaining: 0 },
    });
    assert.equal(row.id, envelopeId);
    assert.equal(row.pendingItemCount, 1);
    assert.equal(queries.length, 2);
  });
});