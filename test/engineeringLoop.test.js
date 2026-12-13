'use strict';
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const crypto = require('node:crypto');
const cp = require('node:child_process');
const core = require('../scripts/engineering-loop/core');
const { runTask, reconcileTask } = require('../scripts/engineering-loop/run');

function signedTask(overrides = {}) {
  const { publicKey, privateKey } = crypto.generateKeyPairSync('ed25519');
  const task = { contract: 'ENG-LOOP-001/v1', id: 'sample_001',
    repository: 'pulseforgeatmns-ops/pulseforge-leadgen', baseBranch: 'migration/render-current-main',
    baseRevision: 'a'.repeat(40), specification: 'Update the isolated example module to return the approved value.',
    acceptanceCriteria: ['The module returns the approved value'], allowedFiles: ['example.js'],
    checks: [['node', 'example.test.js']],
    approval: { actor: 'operator', approvedAt: '2026-12-13T00:00:00Z' }, ...overrides };
  task.approval.signature = crypto.sign(null, Buffer.from(core.canonical(task)), privateKey).toString('base64');
  return { task, publicKey, privateKey };
}
function recoveryDecision(task, state, privateKey, overrides = {}) {
  const decision = { action: 'resume', taskId: task.id, taskDigest: state.digest,
    actor: 'operator', decidedAt: new Date().toISOString(), resolution: 'resume_checkpoint', ...overrides };
  decision.signature = crypto.sign(null, Buffer.from(core.canonical(decision)), privateKey).toString('base64');
  return decision;
}
function passModel(prompt) {
  if (prompt.includes('independent verifier'))
    return { text: JSON.stringify({ pass: true, failures: [] }), usage: { id: 'mock-verifier' } };
  return { text: 'diff --git a/example.js b/example.js\n--- a/example.js\n+++ b/example.js\n@@ -1 +1 @@\n-module.exports = 1;\n+module.exports = 2;\n', usage: { id: 'mock-builder' } };
}
function exampleCheck(cwd) {
  const result = cp.spawnSync('node', ['example.test.js'], { cwd, encoding: 'utf8' });
  return { ok: result.status === 0, output: result.stdout + result.stderr };
}
function shell(cwd, ...args) {
  const r = cp.spawnSync(args[0], args.slice(1), { cwd, encoding: 'utf8' });
  assert.equal(r.status, 0, r.stderr);
  return r.stdout.trim();
}
function fixtureRepo() {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), 'eng-loop-test-'));
  const remote = path.join(root, 'remote.git'), repo = path.join(root, 'repo');
  shell(root, 'git', 'init', '--bare', remote);
  shell(root, 'git', 'clone', remote, repo);
  shell(repo, 'git', 'switch', '-c', 'migration/render-current-main');
  fs.writeFileSync(path.join(repo, 'example.js'), 'module.exports = 1;\n');
  fs.writeFileSync(path.join(repo, 'example.test.js'), "require('node:assert/strict').equal(require('./example'), 2);\n");
  shell(repo, 'git', 'add', '.');
  shell(repo, 'git', '-c', 'user.name=Test', '-c', 'user.email=test@example.com', 'commit', '-m', 'base');
  shell(repo, 'git', 'push', '-u', 'origin', 'migration/render-current-main');
  return { root, repo, revision: shell(repo, 'git', 'rev-parse', 'HEAD') };
}

test('admission requires signed complete scope and rejects forbidden files', () => {
  const { task, publicKey } = signedTask();
  assert.ok(core.validateTask(task, publicKey));
  assert.throws(() => core.validateTask({ ...task, specification: task.specification + ' changed' }, publicKey), { code: 'approval_invalid' });
  assert.throws(() => core.validateTask({ ...task, approval: undefined }, publicKey), { code: 'approval_missing' });
  const bad = signedTask({ allowedFiles: ['.github/workflows/render-release-gate.yml'] });
  assert.throws(() => core.validateTask(bad.task, bad.publicKey), { code: 'incomplete_scope' });
});

test('terminal outcomes differ from recoverable pauses', () => {
  for (const status of ['completed', 'rejected', 'failed']) assert.equal(core.TERMINAL.has(status), true);
  for (const status of ['blocked', 'budget_exhausted']) assert.equal(core.TERMINAL.has(status), false);
});

test('daily and weekly budget reservations fail closed and uncertain spend blocks reuse', () => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'eng-loop-budget-'));
  try {
    const file = path.join(dir, 'budget.json');
    const first = core.reserve(file, 'task', 'short', new Date('2026-12-13T12:00:00Z'));
    assert.throws(() => core.reserve(file, 'task', 'short'), { code: 'unsettled_spend' });
    core.settle(file, first.id, { input_tokens: 5, output_tokens: 5 });
    const ledger = core.read(file, {});
    ledger.reservations.push({ id: 'old', day: '2026-12-13', week: '2026-12-07', reservedUsd: 5,
      status: 'settled' });
    core.save(file, ledger);
    assert.throws(() => core.reserve(file, 'task', 'short', new Date('2026-12-13T12:01:00Z')), { code: 'budget_exhausted' });
  } finally { fs.rmSync(dir, { recursive: true, force: true }); }
});

test('uncertain provider HTTP result keeps its durable reservation pending', async () => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'eng-loop-provider-'));
  try {
    const ledgerFile = path.join(dir, 'budget.json');
    let requests = 0;
    await assert.rejects(core.modelCall('synthetic prompt', ledgerFile, 'sample_001', 'synthetic-key', async () => {
      requests++; return { ok: false, status: 429 };
    }), { code: 'spend_reconciliation_required' });
    assert.equal(requests, 1);
    const pending = core.read(ledgerFile, {}).reservations;
    assert.equal(pending.length, 1);
    assert.equal(pending[0].status, 'pending');
    assert.throws(() => core.reserve(ledgerFile, 'sample_001', 'another request'), { code: 'unsettled_spend' });
  } finally { fs.rmSync(dir, { recursive: true, force: true }); }
});

test('approved task completes shadow, isolated build, correction and independent verification', async () => {
  const { root, repo, revision } = fixtureRepo();
  try {
    const stateDir = path.join(root, 'state');
    const { task, publicKey } = signedTask({ baseRevision: revision });
    const seen = [];
    const model = async prompt => {
      seen.push(prompt);
      if (prompt.includes('independent verifier')) return { text: JSON.stringify({ pass: true, failures: [] }), usage: { id: 'verify' } };
      const value = seen.filter(x => !x.includes('independent verifier')).length === 1 ? 3 : 2;
      return { text: `diff --git a/example.js b/example.js\n--- a/example.js\n+++ b/example.js\n@@ -1 +1 @@\n-module.exports = ${value === 3 ? 1 : 3};\n+module.exports = ${value};\n`, usage: { id: `build-${value}` } };
    };
    const check = cwd => {
      const result = cp.spawnSync('node', ['example.test.js'], { cwd, encoding: 'utf8' });
      return { ok: result.status === 0, output: result.stdout + result.stderr };
    };
    const shadow = await runTask({ task, repo, stateDir, publicKey, shadow: true });
    assert.equal(shadow.status, 'admitted');
    const done = await runTask({ task, repo, stateDir, publicKey, model, check, publish: false });
    assert.equal(done.status, 'verified', JSON.stringify({failures:done.failures,events:done.events,seen:seen.length}));
    assert.equal(done.attempts, 2);
    assert.equal(done.corrections, 1);
    assert.equal(done.checks[0].ok, true);
    assert.ok(done.events.some(x => x.event === 'verification_failed'));
    assert.deepEqual(core.changedFiles(done.worktree, revision), ['example.js']);
    const again = await runTask({ task, repo, stateDir, publicKey, model, check, publish: false });
    assert.equal(again.commit, done.commit);
    assert.equal(again.attempts, 2);
  } finally { fs.rmSync(root, { recursive: true, force: true }); }
});

test('out of scope patch is rejected without a file write', () => {
  const { task } = signedTask();
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'eng-loop-patch-'));
  try {
    assert.throws(() => core.applyPatch(dir, '--- a/server.js\n+++ b/server.js\n', task), { code: 'unauthorized_change' });
    assert.deepEqual(fs.readdirSync(dir), []);
  } finally { fs.rmSync(dir, { recursive: true, force: true }); }
});

test('three failed builds stop without a PR or deployment', async () => {
  const { root, repo, revision } = fixtureRepo();
  try {
    const stateDir = path.join(root, 'state');
    const { task, publicKey } = signedTask({ baseRevision: revision });
    const patch = 'diff --git a/example.js b/example.js\n--- a/example.js\n+++ b/example.js\n@@ -1 +1 @@\n-module.exports = 1;\n+module.exports = 3;\n';
    const model = async () => ({ text: patch, usage: { id: 'mock' } });
    const check = cwd => {
      const result = cp.spawnSync('node', ['example.test.js'], { cwd, encoding: 'utf8' });
      return { ok: result.status === 0, output: result.stderr };
    };
    await runTask({ task, repo, stateDir, publicKey, shadow: true });
    const state = await runTask({ task, repo, stateDir, publicKey, model, check, publish: false });
    assert.equal(state.status, 'failed');
    assert.equal(state.attempts, 3);
    assert.equal(state.prUrl, undefined);
    assert.equal(state.events.filter(x => x.event === 'verification_failed').length, 1);
    assert.equal(state.events.filter(x => x.event === 'builder_rejected').length, 2);
  } finally { fs.rmSync(root, { recursive: true, force: true }); }
});

test('resume verifies a committed patch without another builder write', async () => {
  const { root, repo, revision } = fixtureRepo();
  try {
    const stateDir = path.join(root, 'state');
    const { task, publicKey } = signedTask({ baseRevision: revision });
    await runTask({ task, repo, stateDir, publicKey, shadow: true });
    const worktree = path.join(stateDir, 'worktrees', task.id);
    fs.mkdirSync(path.dirname(worktree), { recursive: true });
    shell(repo, 'git', 'worktree', 'add', '-b', `eng-loop/${task.id}`, worktree, revision);
    const stateFile = path.join(stateDir, 'tasks', `${task.id}.json`);
    const state = core.read(stateFile, null);
    Object.assign(state, { status: 'building', worktree, branch: `eng-loop/${task.id}`, commit: revision, attempts: 1 });
    core.save(stateFile, state);
    const patch = 'diff --git a/example.js b/example.js\n--- a/example.js\n+++ b/example.js\n@@ -1 +1 @@\n-module.exports = 1;\n+module.exports = 2;\n';
    const commit = core.applyPatch(worktree, patch, task);
    let builderCalls = 0;
    const model = async prompt => {
      if (!prompt.includes('independent verifier')) builderCalls++;
      return { text: JSON.stringify({ pass: true, failures: [] }), usage: { id: 'mock' } };
    };
    const check = cwd => ({ ok: cp.spawnSync('node', ['example.test.js'], { cwd }).status === 0, output: '' });
    const done = await runTask({ task, repo, stateDir, publicKey, model, check, publish: false });
    assert.equal(done.status, 'verified');
    assert.equal(done.commit, commit);
    assert.equal(builderCalls, 0);
    assert.ok(done.events.some(x => x.event === 'recovered_committed_patch'));
  } finally { fs.rmSync(root, { recursive: true, force: true }); }
});

test('a saved builder response cannot apply to a different prompt checkpoint', async () => {
  const { root, repo, revision } = fixtureRepo();
  try {
    const stateDir = path.join(root, 'state');
    const { task, publicKey } = signedTask({ baseRevision: revision });
    await runTask({ task, repo, stateDir, publicKey, shadow: true });
    const worktree = path.join(stateDir, 'worktrees', task.id);
    fs.mkdirSync(path.dirname(worktree), { recursive: true });
    shell(repo, 'git', 'worktree', 'add', '-b', `eng-loop/${task.id}`, worktree, revision);
    const stateFile = path.join(stateDir, 'tasks', `${task.id}.json`);
    const state = core.read(stateFile, null);
    Object.assign(state, { status: 'building', worktree, branch: `eng-loop/${task.id}`, commit: revision,
      attempts: 1, pendingResponse: { phase: 'builder', promptHash: 'wrong',
        text: passModel('builder').text, usage: { id: 'already-paid' } } });
    core.save(stateFile, state);
    let requests = 0;
    await assert.rejects(runTask({ task, repo, stateDir, publicKey,
      model: async () => { requests++; return passModel('builder'); },
      check: exampleCheck, publish: false }), { code: 'recovery_checkpoint_conflict' });
    assert.equal(requests, 0);
    assert.equal(core.read(stateFile, null).status, 'blocked');
    assert.equal(core.git(worktree, ['rev-parse', 'HEAD']), revision);
  } finally { fs.rmSync(root, { recursive: true, force: true }); }
});

test('uncertain spending blocks continuation until signed charge reconciliation', async () => {
  const { root, repo, revision } = fixtureRepo();
  try {
    const stateDir = path.join(root, 'state');
    const { task, publicKey, privateKey } = signedTask({ baseRevision: revision });
    await runTask({ task, repo, stateDir, publicKey, shadow: true });
    let calls = 0;
    const uncertain = async (prompt, ledgerFile, taskId) => {
      calls++;
      core.reserve(ledgerFile, taskId, prompt);
      throw Object.assign(new Error('response unknown'), { code: 'spend_reconciliation_required' });
    };
    await assert.rejects(runTask({ task, repo, stateDir, publicKey, model: uncertain,
      check: exampleCheck, publish: false }), { code: 'spend_reconciliation_required' });
    const stateFile = path.join(stateDir, 'tasks', `${task.id}.json`);
    const blocked = core.read(stateFile, null);
    assert.equal(blocked.status, 'blocked');
    assert.equal(blocked.attempts, 1);
    const reservation = core.read(path.join(stateDir, 'budget.json'), {}).reservations[0];
    assert.equal(reservation.status, 'pending');
    const unchanged = await runTask({ task, repo, stateDir, publicKey, model: uncertain,
      check: exampleCheck, publish: false });
    assert.equal(unchanged.status, 'blocked');
    assert.equal(calls, 1);
    const decision = recoveryDecision(task, blocked, privateKey, { resolution: 'authorize_new_request',
      reservationId: reservation.id, chargeEvidence: { receipt: 'provider-receipt-001', chargedUsd: 0.17 } });
    assert.throws(() => reconcileTask({ task, repo, stateDir, publicKey,
      decision: { ...decision, signature: 'invalid' } }), { code: 'reconciliation_approval_invalid' });
    assert.throws(() => reconcileTask({ task: { ...task, specification: task.specification + ' changed' },
      repo, stateDir, publicKey, decision }), { code: 'approval_invalid' });
    assert.throws(() => reconcileTask({ task, repo, stateDir, publicKey,
      decision: { ...decision, taskDigest: 'forged' } }), { code: 'reconciliation_approval_missing' });
    assert.equal(core.read(path.join(stateDir, 'budget.json'), {}).reservations[0].status, 'pending');
    const originalEvents = blocked.events.length;
    const recovered = reconcileTask({ task, repo, stateDir, publicKey, decision });
    assert.equal(recovered.status, 'building');
    assert.deepEqual(recovered.manifest, task);
    assert.equal(recovered.digest, blocked.digest);
    assert.equal(recovered.events.length, originalEvents + 1);
    assert.equal(recovered.reconciliations[0].actor, 'operator');
    const reconciled = core.read(path.join(stateDir, 'budget.json'), {}).reservations[0];
    assert.equal(reconciled.status, 'reconciled');
    assert.equal(reconciled.reservedUsd, reservation.reservedUsd);
    assert.equal(reconciled.providerReceipt, 'provider-receipt-001');
    assert.throws(() => reconcileTask({ task, repo, stateDir, publicKey, decision }), { code: 'task_not_blocked' });
    const done = await runTask({ task, repo, stateDir, publicKey, model: async prompt => passModel(prompt),
      check: exampleCheck, publish: false });
    assert.equal(done.status, 'verified');
    assert.equal(done.attempts, 2);
    assert.equal(calls, 1);
    assert.equal(core.read(path.join(stateDir, 'budget.json'), {}).reservations[0].status, 'reconciled');
  } finally { fs.rmSync(root, { recursive: true, force: true }); }
});

test('saved provider response resumes without replaying completed builder model call', async () => {
  const { root, repo, revision } = fixtureRepo();
  try {
    const stateDir = path.join(root, 'state');
    const { task, publicKey, privateKey } = signedTask({ baseRevision: revision });
    await runTask({ task, repo, stateDir, publicKey, shadow: true });
    let builderCalls = 0;
    const interrupted = async (prompt, ledgerFile, taskId) => {
      builderCalls++;
      await core.modelCall(prompt, ledgerFile, taskId, 'synthetic', async () => ({ ok: true,
        json: async () => ({ usage: { input_tokens: 100, output_tokens: 100 },
          content: [{ type: 'text', text: passModel(prompt).text }] }) }));
      throw Object.assign(new Error('interrupted after durable response'), { code: 'spend_reconciliation_required' });
    };
    await assert.rejects(runTask({ task, repo, stateDir, publicKey, model: interrupted,
      check: exampleCheck, publish: false }), { code: 'spend_reconciliation_required' });
    const blocked = core.read(path.join(stateDir, 'tasks', `${task.id}.json`), null);
    const originalLedger = core.read(path.join(stateDir, 'budget.json'), {});
    assert.equal(originalLedger.reservations[0].status, 'settled');
    const decision = recoveryDecision(task, blocked, privateKey, { resolution: 'use_saved_response' });
    const recovered = reconcileTask({ task, repo, stateDir, publicKey, decision });
    assert.equal(recovered.pendingResponse.phase, 'builder');
    const done = await runTask({ task, repo, stateDir, publicKey, model: async prompt => {
      if (!prompt.includes('independent verifier')) builderCalls++;
      return passModel(prompt);
    }, check: exampleCheck, publish: false });
    assert.equal(done.status, 'verified');
    assert.equal(done.attempts, 1);
    assert.equal(builderCalls, 1);
    assert.equal(core.read(path.join(stateDir, 'budget.json'), {}).reservations[0].id,
      originalLedger.reservations[0].id);
  } finally { fs.rmSync(root, { recursive: true, force: true }); }
});

test('dirty and changed worktrees cannot be reconciled', async () => {
  const { root, repo, revision } = fixtureRepo();
  try {
    const stateDir = path.join(root, 'state');
    const { task, publicKey, privateKey } = signedTask({ baseRevision: revision });
    await runTask({ task, repo, stateDir, publicKey, shadow: true });
    const blocked = await runTask({ task, repo, stateDir, publicKey,
      model: async () => { throw Object.assign(new Error('unknown'), { code: 'spend_reconciliation_required' }); },
      check: exampleCheck, publish: false }).catch(() => core.read(path.join(stateDir, 'tasks', `${task.id}.json`), null));
    const decision = recoveryDecision(task, blocked, privateKey, { resolution: 'resume_checkpoint' });
    fs.writeFileSync(path.join(blocked.worktree, 'example.js'), 'module.exports = 99;\n');
    assert.throws(() => reconcileTask({ task, repo, stateDir, publicKey, decision }), { code: 'interrupted_dirty_worktree' });
    shell(blocked.worktree, 'git', 'restore', 'example.js');
    fs.writeFileSync(path.join(blocked.worktree, 'example.js'), 'module.exports = 99;\n');
    shell(blocked.worktree, 'git', 'add', 'example.js');
    shell(blocked.worktree, 'git', '-c', 'user.name=Test', '-c', 'user.email=test@example.com', 'commit', '-m', 'unexpected');
    assert.throws(() => reconcileTask({ task, repo, stateDir, publicKey, decision }), { code: 'unexpected_worktree_commit' });
    assert.equal(core.read(path.join(stateDir, 'tasks', `${task.id}.json`), null).status, 'blocked');
  } finally { fs.rmSync(root, { recursive: true, force: true }); }
});

test('daily rollover resumes a paused task only with weekly capacity', async () => {
  const { root, repo, revision } = fixtureRepo();
  try {
    const stateDir = path.join(root, 'state');
    const { task, publicKey } = signedTask({ baseRevision: revision });
    await runTask({ task, repo, stateDir, publicKey, shadow: true });
    const ledgerFile = path.join(stateDir, 'budget.json');
    core.save(ledgerFile, { reservations: [{ id: 'prior', taskId: 'other', status: 'settled',
      day: '2026-12-15', week: '2026-12-14', reservedUsd: 5 }] });
    let calls = 0;
    const model = async prompt => { calls++; return passModel(prompt); };
    const at = iso => () => new Date(iso);
    await assert.rejects(runTask({ task, repo, stateDir, publicKey, model,
      check: exampleCheck, publish: false, now: at('2026-12-15T23:59:00Z') }), { code: 'budget_exhausted' });
    const paused = core.read(path.join(stateDir, 'tasks', `${task.id}.json`), null);
    assert.equal(paused.status, 'budget_exhausted');
    assert.equal(paused.attempts, 0);
    assert.equal(calls, 0);
    const sameDay = await runTask({ task, repo, stateDir, publicKey, model,
      check: exampleCheck, publish: false, now: at('2026-12-15T23:59:30Z') });
    assert.equal(sameDay.status, 'budget_exhausted');
    assert.equal(calls, 0);
    const nextDay = await runTask({ task, repo, stateDir, publicKey, model,
      check: exampleCheck, publish: false, now: at('2026-12-16T00:00:01Z') });
    assert.equal(nextDay.status, 'verified');
    assert.equal(nextDay.attempts, 1);
    assert.ok(nextDay.events.some(x => x.event === 'budget_resumed'));
    assert.equal(core.read(ledgerFile, {}).reservations[0].reservedUsd, 5);
  } finally { fs.rmSync(root, { recursive: true, force: true }); }
});

test('weekly exhaustion survives daily rollover and clears only in the new week', () => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'eng-loop-week-'));
  try {
    const ledgerFile = path.join(dir, 'budget.json');
    core.save(ledgerFile, { reservations: [{ id: 'prior', status: 'settled', day: '2026-12-15',
      week: '2026-12-14', reservedUsd: 25 }] });
    assert.equal(core.budgetCapacity(ledgerFile, 5, new Date('2026-12-16T00:00:01Z')).available, false);
    assert.throws(() => core.reserve(ledgerFile, 'task', 'short', new Date('2026-12-16T00:00:01Z')),
      { code: 'budget_exhausted' });
    assert.equal(core.budgetCapacity(ledgerFile, 5, new Date('2026-12-21T00:00:01Z')).available, true);
    assert.equal(core.read(ledgerFile, {}).reservations.length, 1);
  } finally { fs.rmSync(dir, { recursive: true, force: true }); }
});

test('a paused task stays paused after daily rollover when the weekly ceiling is spent', async () => {
  const { root, repo, revision } = fixtureRepo();
  try {
    const stateDir = path.join(root, 'state');
    const { task, publicKey } = signedTask({ baseRevision: revision });
    await runTask({ task, repo, stateDir, publicKey, shadow: true });
    core.save(path.join(stateDir, 'budget.json'), { reservations: [{ id: 'week-spent', taskId: 'other',
      status: 'settled', day: '2026-12-15', week: '2026-12-14', reservedUsd: 25 }] });
    const at = iso => () => new Date(iso);
    let calls = 0;
    const model = async prompt => { calls++; return passModel(prompt); };
    await assert.rejects(runTask({ task, repo, stateDir, publicKey, model,
      check: exampleCheck, publish: false, now: at('2026-12-15T23:59:00Z') }), { code: 'budget_exhausted' });
    const stillPaused = await runTask({ task, repo, stateDir, publicKey, model,
      check: exampleCheck, publish: false, now: at('2026-12-16T00:01:00Z') });
    assert.equal(stillPaused.status, 'budget_exhausted');
    assert.equal(stillPaused.attempts, 0);
    assert.equal(calls, 0);
    const nextWeek = await runTask({ task, repo, stateDir, publicKey, model,
      check: exampleCheck, publish: false, now: at('2026-12-21T00:01:00Z') });
    assert.equal(nextWeek.status, 'verified');
    assert.equal(calls, 2); // one builder call, one independent verifier call
    assert.equal(core.read(path.join(stateDir, 'budget.json'), {}).reservations.length, 1);
  } finally { fs.rmSync(root, { recursive: true, force: true }); }
});

test('operator reconciliation cannot reset the correction limit', () => {
  const { root, repo, revision } = fixtureRepo();
  try {
    const stateDir = path.join(root, 'state');
    const { task, publicKey, privateKey } = signedTask({ baseRevision: revision });
    const worktree = path.join(stateDir, 'worktrees', task.id);
    fs.mkdirSync(path.dirname(worktree), { recursive: true });
    shell(repo, 'git', 'worktree', 'add', '-b', `eng-loop/${task.id}`, worktree, revision);
    const digest = core.validateTask(task, publicKey);
    const state = { id: task.id, digest, manifest: task, status: 'blocked', resumeStatus: 'building',
      branch: `eng-loop/${task.id}`, worktree, commit: revision, baseRevision: revision,
      attempts: 3, corrections: 2, blockedAt: new Date().toISOString(),
      inFlight: { phase: 'builder', startedAt: '2026-12-13T12:00:00Z' },
      events: [{ event: 'shadow_validated' }], checks: [], failures: [] };
    core.save(path.join(stateDir, 'tasks', `${task.id}.json`), state);
    core.save(path.join(stateDir, 'budget.json'), { reservations: [{ id: 'uncertain-3', taskId: task.id,
      status: 'pending', day: '2026-12-13', week: '2026-12-07', startedAt: '2026-12-13T12:01:00Z',
      reservedUsd: 0.5 }] });
    const decision = recoveryDecision(task, state, privateKey, { resolution: 'authorize_new_request',
      reservationId: 'uncertain-3', chargeEvidence: { receipt: 'provider-receipt-003', chargedUsd: 0.3 } });
    assert.throws(() => reconcileTask({ task, repo, stateDir, publicKey, decision }), { code: 'correction_limit' });
    assert.equal(core.read(path.join(stateDir, 'budget.json'), {}).reservations[0].status, 'pending');
    assert.equal(core.read(path.join(stateDir, 'tasks', `${task.id}.json`), null).attempts, 3);
  } finally { fs.rmSync(root, { recursive: true, force: true }); }
});

test('reconciliation refuses an invalidated base and never invokes release commands', () => {
  const { root, repo, revision } = fixtureRepo();
  try {
    const stateDir = path.join(root, 'state');
    const { task, publicKey, privateKey } = signedTask({ baseRevision: revision });
    const worktree = path.join(stateDir, 'worktrees', task.id);
    fs.mkdirSync(path.dirname(worktree), { recursive: true });
    shell(repo, 'git', 'worktree', 'add', '-b', `eng-loop/${task.id}`, worktree, revision);
    const state = { id: task.id, digest: core.validateTask(task, publicKey), manifest: task,
      status: 'blocked', resumeStatus: 'building', branch: `eng-loop/${task.id}`, worktree,
      commit: revision, baseRevision: revision, attempts: 0, corrections: 0,
      blockedAt: new Date().toISOString(),
      events: [{ event: 'shadow_validated' }], checks: [], failures: [] };
    core.save(path.join(stateDir, 'tasks', `${task.id}.json`), state);
    const decision = recoveryDecision(task, state, privateKey);
    const calls = [];
    const originalSpawn = cp.spawnSync;
    cp.spawnSync = function (command, args, options) {
      calls.push([command, ...args]);
      return originalSpawn(command, args, options);
    };
    try {
      const recovered = reconcileTask({ task, repo, stateDir, publicKey, decision });
      assert.equal(recovered.status, 'building');
      assert.equal(recovered.prUrl, undefined);
    } finally { cp.spawnSync = originalSpawn; }
    assert.equal(calls.some(args => args[0] === 'gh' ||
      (args[0] === 'git' && ['push', 'merge'].includes(args[1])) ||
      args.some(arg => /deploy|render-release-gate/.test(arg))), false);
    assert.throws(() => reconcileTask({ task, repo, stateDir, publicKey, decision }), { code: 'task_not_blocked' });
    // A later base change is rejected before any recovery state transition.
    state.status = 'blocked'; core.save(path.join(stateDir, 'tasks', `${task.id}.json`), state);
    fs.writeFileSync(path.join(repo, 'example.js'), 'module.exports = 5;\n');
    shell(repo, 'git', 'add', 'example.js');
    shell(repo, 'git', '-c', 'user.name=Test', '-c', 'user.email=test@example.com', 'commit', '-m', 'base moved');
    shell(repo, 'git', 'push', 'origin', 'migration/render-current-main');
    assert.throws(() => reconcileTask({ task, repo, stateDir, publicKey, decision }), { code: 'base_revision_changed' });
  } finally { fs.rmSync(root, { recursive: true, force: true }); }
});

test('interrupted reconciliation completes once without refunding or duplicating the charge', () => {
  const { root, repo, revision } = fixtureRepo();
  try {
    const stateDir = path.join(root, 'state');
    const { task, publicKey, privateKey } = signedTask({ baseRevision: revision });
    const worktree = path.join(stateDir, 'worktrees', task.id);
    fs.mkdirSync(path.dirname(worktree), { recursive: true });
    shell(repo, 'git', 'worktree', 'add', '-b', `eng-loop/${task.id}`, worktree, revision);
    const stateFile = path.join(stateDir, 'tasks', `${task.id}.json`);
    const state = { id: task.id, digest: core.validateTask(task, publicKey), manifest: task,
      status: 'blocked', resumeStatus: 'building', branch: `eng-loop/${task.id}`, worktree,
      commit: revision, baseRevision: revision, attempts: 1, corrections: 0,
      blockedAt: new Date().toISOString(), inFlight: { phase: 'builder', startedAt: '2026-12-13T12:00:00Z',
        reservationId: 'uncertain-reservation' }, events: [{ event: 'shadow_validated' }],
      checks: [], failures: [] };
    core.save(stateFile, state);
    const ledgerFile = path.join(stateDir, 'budget.json');
    core.save(ledgerFile, { reservations: [{ id: 'uncertain-reservation', taskId: task.id,
      status: 'pending', day: '2026-12-13', week: '2026-12-07', startedAt: '2026-12-13T12:01:00Z',
      reservedUsd: 0.5 }] });
    const decision = recoveryDecision(task, state, privateKey, { resolution: 'authorize_new_request',
      reservationId: 'uncertain-reservation',
      chargeEvidence: { receipt: 'provider-receipt-004', chargedUsd: 0.2 } });
    const decisionDigest = crypto.createHash('sha256').update(core.canonical(decision)).digest('hex');
    // Simulate a crash after the ledger commit but before the task journal commit.
    core.reconcileReservation(ledgerFile, task.id, decision.reservationId,
      decision.chargeEvidence, decisionDigest);
    const recovered = reconcileTask({ task, repo, stateDir, publicKey, decision });
    assert.equal(recovered.status, 'building');
    assert.equal(recovered.attempts, 1);
    assert.equal(recovered.events.filter(x => x.event === 'operator_reconciled').length, 1);
    const ledger = core.read(ledgerFile, {});
    assert.equal(ledger.reservations.length, 1);
    assert.equal(ledger.reservations[0].reservedUsd, 0.5);
    assert.equal(ledger.reservations[0].chargedUsd, 0.2);
    assert.equal(ledger.reservations[0].status, 'reconciled');
    assert.throws(() => reconcileTask({ task, repo, stateDir, publicKey, decision }), { code: 'task_not_blocked' });
    recovered.status = 'blocked'; recovered.blockedAt = new Date().toISOString(); core.save(stateFile, recovered);
    assert.throws(() => reconcileTask({ task, repo, stateDir, publicKey, decision }),
      { code: 'reconciliation_already_used' });
  } finally { fs.rmSync(root, { recursive: true, force: true }); }
});

test('legacy blocked journal can preserve its original signed manifest during reconciliation', () => {
  const { root, repo, revision } = fixtureRepo();
  try {
    const stateDir = path.join(root, 'state');
    const { task, publicKey, privateKey } = signedTask({ baseRevision: revision });
    const worktree = path.join(stateDir, 'worktrees', task.id);
    fs.mkdirSync(path.dirname(worktree), { recursive: true });
    shell(repo, 'git', 'worktree', 'add', '-b', `eng-loop/${task.id}`, worktree, revision);
    const oldEvent = { at: new Date(Date.now() - 1000).toISOString(), event: 'execution_error',
      code: 'interrupted_dirty_worktree' };
    const state = { id: task.id, digest: core.validateTask(task, publicKey), status: 'blocked',
      branch: `eng-loop/${task.id}`, worktree, commit: revision, baseRevision: revision,
      attempts: 0, corrections: 0, events: [{ event: 'shadow_validated' }, oldEvent],
      checks: [], failures: [] };
    const stateFile = path.join(stateDir, 'tasks', `${task.id}.json`);
    core.save(stateFile, state);
    const decision = recoveryDecision(task, state, privateKey, { resumeStatus: 'building' });
    const recovered = reconcileTask({ task, repo, stateDir, publicKey, decision });
    assert.equal(recovered.status, 'building');
    assert.deepEqual(recovered.manifest, task);
    assert.deepEqual(recovered.events.slice(0, 2), state.events);
    assert.equal(recovered.events[2].event, 'operator_reconciled');
  } finally { fs.rmSync(root, { recursive: true, force: true }); }
});
