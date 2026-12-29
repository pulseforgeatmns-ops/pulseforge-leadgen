'use strict';

/** MAX-P0-002 — release gate decision and test-ratchet parser. Hermetic; no network. */

const test = require('node:test');
const assert = require('node:assert/strict');
const {
  decide, DEFAULT_REQUIRED, FIX_FORWARD_ROLLOUT_AUTH, runOnDeployBranch,
} = require('../scripts/ci/verifyReleaseCandidate');
const { failingTests } = require('../scripts/ci/testRatchet');

const SHA = 'a'.repeat(40);
const ok = (name, extra = {}) => ({ name, status: 'completed', conclusion: 'success', event: 'push', run_number: 1, ...extra });

test('allows the branch tip when every required workflow succeeded', () => {
  const v = decide({ sha: SHA, branchTip: SHA, runs: [ok(DEFAULT_REQUIRED[0]), ok('Identity workflow safety')] });
  assert.equal(v.allowed, true, v.reasons.join(','));
});

test('refuses a commit that is not the branch tip', () => {
  const v = decide({ sha: SHA, branchTip: 'b'.repeat(40), runs: [ok(DEFAULT_REQUIRED[0])] });
  assert.equal(v.allowed, false);
  assert.ok(v.reasons.some(r => r.startsWith('not_branch_tip')));
});

test('refuses when any workflow for the commit failed, even a non-required one', () => {
  const v = decide({ sha: SHA, branchTip: SHA, runs: [ok(DEFAULT_REQUIRED[0]), ok('PR CI (SPEC-CI-LEAN-001)', { conclusion: 'failure' })] });
  assert.equal(v.allowed, false);
  assert.ok(v.reasons.includes('failed:PR CI (SPEC-CI-LEAN-001):failure'));
});

test('refuses when the required workflow is missing, running or cancelled', () => {
  assert.ok(decide({ sha: SHA, branchTip: SHA, runs: [] }).reasons.some(r => r.startsWith('required_missing')));
  assert.ok(decide({ sha: SHA, branchTip: SHA, runs: [ok(DEFAULT_REQUIRED[0], { status: 'in_progress', conclusion: null })] })
    .reasons.some(r => r.startsWith('still_running')));
  assert.equal(decide({ sha: SHA, branchTip: SHA, runs: [ok(DEFAULT_REQUIRED[0], { conclusion: 'cancelled' })] }).allowed, false);
});

test('a later successful re-run of the same workflow supersedes an earlier failure', () => {
  const v = decide({ sha: SHA, branchTip: SHA, runs: [
    ok(DEFAULT_REQUIRED[0], { conclusion: 'failure', run_number: 1 }),
    ok(DEFAULT_REQUIRED[0], { run_number: 2 }),
  ] });
  assert.equal(v.allowed, true, v.reasons.join(','));
});

test('refuses a short or malformed SHA', () => {
  assert.equal(decide({ sha: 'abc123', branchTip: 'abc123', runs: [ok(DEFAULT_REQUIRED[0])] }).allowed, false);
});

test('runOnDeployBranch accepts matching branch and legacy rows without head_branch', () => {
  assert.equal(runOnDeployBranch({ head_branch: 'migration/render-current-main' }, 'migration/render-current-main'), true);
  assert.equal(runOnDeployBranch({ head_branch: 'main' }, 'migration/render-current-main'), false);
  assert.equal(runOnDeployBranch({}, 'migration/render-current-main'), true);
});

test('fix-forward requires a complete regression and keeps branch tip and failure guards', () => {
  const runningRegression = ok(DEFAULT_REQUIRED[0], { status: 'in_progress', conclusion: null });
  const v = decide({
    sha: SHA,
    branchTip: SHA,
    runs: [runningRegression, ok('PR CI (SPEC-CI-LEAN-001)')],
    rolloutAuthorization: FIX_FORWARD_ROLLOUT_AUTH,
  });
  assert.equal(v.allowed, false);
  assert.ok(v.reasons.some(r=>r.startsWith('still_running:Full platform')));
  assert.equal(v.rolloutAuthorization, FIX_FORWARD_ROLLOUT_AUTH);
});

test('fix-forward still refuses failed full regression and other still_running workflows', () => {
  const failedRegression = ok(DEFAULT_REQUIRED[0], { conclusion: 'failure' });
  assert.equal(
    decide({
      sha: SHA, branchTip: SHA, runs: [failedRegression], rolloutAuthorization: FIX_FORWARD_ROLLOUT_AUTH,
    }).allowed,
    false,
  );
  const v = decide({
    sha: SHA,
    branchTip: SHA,
    runs: [
      ok(DEFAULT_REQUIRED[0], { status: 'in_progress', conclusion: null }),
      ok('PR CI (SPEC-CI-LEAN-001)', { status: 'in_progress', conclusion: null }),
    ],
    rolloutAuthorization: FIX_FORWARD_ROLLOUT_AUTH,
  });
  assert.ok(v.reasons.some((r) => r.startsWith('still_running:PR CI')));
});

test('standard mode still requires completed successful full regression', () => {
  const v = decide({
    sha: SHA,
    branchTip: SHA,
    runs: [ok(DEFAULT_REQUIRED[0], { status: 'in_progress', conclusion: null })],
  });
  assert.equal(v.allowed, false);
  assert.ok(v.reasons.some((r) => r.startsWith('still_running')));
});

test('ratchet parser keys nested failures and ignores TODO', () => {
  const tap = [
    '# Subtest: suite A',
    '    # Subtest: inner case',
    '    not ok 1 - inner case',
    'not ok 1 - suite A',
    '# Subtest: pending',
    'not ok 2 - pending # TODO later',
    '# Subtest: passes',
    'ok 3 - passes',
  ].join('\n');
  assert.deepEqual(failingTests(tap), ['suite A > inner case', 'suite A']);
});
