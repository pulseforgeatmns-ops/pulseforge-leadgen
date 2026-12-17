'use strict';

const { test } = require('node:test');
const assert = require('node:assert/strict');
const { evaluateEmailVerificationFreshness } = require('../utils/emailVerificationFreshness');

const stamp = new Date('2026-01-01T00:00:00.823Z');
const boundary = +stamp + 30 * 86400000;
const crm = { email_status: 'valid', email_verified: true, email_verification_method: 'bouncer' };
const evaluate = (fields, now = boundary) => evaluateEmailVerificationFreshness({ ...crm, ...fields }, { now });

for (const field of ['verified_at', 'verifier_checked_at', 'email_verified_at', 'verification_checked_at', 'bouncer_verified_at']) {
  test(field + ' preserves the exact 30-day boundary', () => {
    const row = { [field]: stamp };
    assert.equal(evaluate(row).verifiedAt, stamp.toISOString());
    assert.equal(evaluate(row).eligible, true);
    assert.equal(evaluate(row, boundary + 1).code, 'verification_stale');
    assert.equal(evaluate(row, +stamp - 1).code, 'verification_timestamp_future');
  });
}

test('a newer check cannot renew a stale verification', () => {
  assert.equal(evaluate({ verified_at: stamp, verifier_checked_at: new Date(boundary) }, boundary + 1).code, 'verification_stale');
  assert.equal(evaluate({ email_verified_at: stamp, verified_at: new Date(boundary) }, boundary + 1).code, 'verification_stale');
});

test('a timestamp alone cannot establish provenance or override rejection', () => {
  assert.equal(evaluate({}).code, 'verification_timestamp_missing');
  assert.equal(evaluate({ verified_at: stamp, email_verification_method: 'mx' }).code, 'bouncer_provenance_missing');
  assert.equal(evaluate({ verified_at: stamp, email_verified: false }).code, 'verification_rejected');
});

test('refresh writes production columns only for a valid Bouncer result', async () => {
  const source = require('node:fs').readFileSync(require.resolve('../services/emailVerificationRefresh'), 'utf8');
  const mod = { exports: {} };
  const writes = [];
  let vendor = 'mx';
  const mocks = {
    '../utils/emailVerificationFreshness': { evaluateEmailVerificationFreshness },
    '../utils/anchorResearchProviderPause': { withResearchProviderScope: (_, fn) => fn() },
    './acquisitionCandidateDecision': { latestDecision: async () => ({ disposition: 'pursue' }) },
    '../utils/emailVerifier': { verifyEmail: async () => ({ vendor, valid: true, status: 'valid' }) },
  };
  require('node:vm').runInNewContext(source, { module: mod, require: key => mocks[key], Date });
  const pool = { query: async (sql, args) => { writes.push({ sql, args }); return { rowCount: 1 }; } };
  const row = { ...crm, id: 'example', client_id: 10, email: 'test@example.invalid', verified_at: new Date(1) };
  const refresh = () => mod.exports.refreshEmailVerificationIfStale(pool, row);
  assert.equal((await refresh()).accepted, false);
  assert.equal(writes.length, 0);
  vendor = 'bouncer';
  const result = await refresh();
  assert.equal(result.freshness.eligible, true);
  assert.equal(writes.length, 1);
  assert.match(writes[0].sql, /\bverified_at = \$4::timestamptz, verifier_checked_at = \$4::timestamptz/);
  assert.equal(writes[0].args[3], result.freshness.verifiedAt);
});

test('mission-bound CRM lookup projects both physical timestamps', async () => {
  const source = require('node:fs').readFileSync(require.resolve('../packages/max/workspace/MissionBoundCrmResolver'), 'utf8');
  const mod = { exports: {} };
  require('node:vm').runInNewContext(source, { module: mod, require: () => ({}) });
  let query;
  const pool = { query: async sql => { query = sql; return { rows: [] }; } };
  await mod.exports.loadBestCrmProspectForMissionBoundKey({ clientId: 10, missionBoundKey: 'example', pool });
  assert.match(query, /to_jsonb\(p\)->>'verified_at' AS verified_at/);
  assert.match(query, /to_jsonb\(p\)->>'verifier_checked_at' AS verifier_checked_at/);
});
