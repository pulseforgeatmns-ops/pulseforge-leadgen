'use strict';
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const crypto = require('node:crypto');
const cp = require('node:child_process');
const core = require('../scripts/engineering-loop/core');
const { runTask, reconcileTask, promptFor } = require('../scripts/engineering-loop/run');

function signedTask(overrides = {}) {
  const { publicKey, privateKey } = crypto.generateKeyPairSync('ed25519');
  const task = { contract: 'ENG-LOOP-001/v1', id: 'sample_001',
    repository: 'pulseforgeatmns-ops/pulseforge-leadgen', baseBranch: 'migration/render-current-main',
    baseRevision: 'a'.repeat(40), specification: 'Update the isolated example module to return the approved value.',
    acceptanceCriteria: ['The module returns the approved value'], allowedFiles: ['example.js'],
    checks: [['node', 'example.test.js']],
    approval: { actor: 'operator', approvedAt: '2026-12-13T00:00:00Z' }, ...overrides };
  task.approval.signature = crypto.sign(null, Buffer.from(core.canonical(task)), privateKey).toString('base64');
  return { task, publicKey };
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

test('terminal success and rejection differ from recoverable pauses', () => {
  for (const state of ['completed', 'rejected', 'failed']) assert.equal(core.TERMINAL.has(state), true);
  for (const state of ['blocked', 'budget_exhausted']) assert.equal(core.TERMINAL.has(state), false);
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

test('uncertain model spend requires operator evidence, preserves reservation, and never auto-replays', async () => {
  const { root, repo, revision } = fixtureRepo();
  try {
    const stateDir = path.join(root, 'state'), ledgerFile = path.join(stateDir, 'budget.json');
    const { task, publicKey } = signedTask({ baseRevision: revision });
    const patch = 'diff --git a/example.js b/example.js\n--- a/example.js\n+++ b/example.js\n@@ -1 +1 @@\n-module.exports = 1;\n+module.exports = 2;\n';
    let providerCalls = 0;
    const model = async prompt => {
      if (prompt.includes('independent verifier')) return { text: JSON.stringify({ pass: true, failures: [] }), usage: { id: 'verifier' } };
      providerCalls++;
      if (providerCalls === 1) {
        core.reserve(ledgerFile, task.id, prompt, new Date('2026-12-13T12:00:00Z'));
        core.fail('spend_reconciliation_required', 'uncertain response');
      }
      return { text: patch, usage: { id: 'second-builder' } };
    };
    const check = cwd => ({ ok: cp.spawnSync('node', ['example.test.js'], { cwd }).status === 0, output: '' });
    await runTask({ task, repo, stateDir, publicKey, shadow: true });
    await assert.rejects(runTask({ task, repo, stateDir, publicKey, model, check, publish: false }),
      { code: 'spend_reconciliation_required' });
    const stateFile = path.join(stateDir, 'tasks', `${task.id}.json`);
    const blocked = core.read(stateFile, null);
    assert.equal(blocked.status, 'blocked'); assert.equal(blocked.attempts, 1);
    const originalEvents = blocked.events.length;
    const reservation = core.read(ledgerFile, {}).reservations[0];
    assert.equal(reservation.status, 'pending');
    assert.equal((await runTask({ task, repo, stateDir, publicKey, model, check, publish: false })).status, 'blocked');
    assert.equal(providerCalls, 1);
    assert.throws(() => reconcileTask({ task, repo, stateDir, publicKey, decision: {
      operator: 'operator', evidenceRef: 'provider-record', modelResponseDisposition: 'unavailable', reservations: []
    }}), { code: 'reconciliation_evidence_missing' });
    assert.equal(core.read(ledgerFile, {}).reservations[0].status, 'pending');
    const decision = { operator: 'operator', evidenceRef: 'provider-record', modelResponseDisposition: 'unavailable',
      reservations: [{ id: reservation.id, chargeOutcome: 'charged', evidenceRef: 'provider-record', inputTokens: 100, outputTokens: 50 }] };
    const reconciled = reconcileTask({ task, repo, stateDir, publicKey, decision });
    assert.equal(reconciled.status, 'building');
    assert.equal(reconciled.events.length, originalEvents + 1);
    assert.equal(core.read(ledgerFile, {}).reservations[0].id, reservation.id);
    assert.equal(core.read(ledgerFile, {}).reservations[0].status, 'reconciled');
    assert.ok(core.read(ledgerFile, {}).reservations[0].reservedUsd >= reservation.reservedUsd);
    assert.throws(() => reconcileTask({ task, repo, stateDir, publicKey, decision }), { code: 'task_not_blocked' });
    const done = await runTask({ task, repo, stateDir, publicKey, model, check, publish: false });
    assert.equal(done.status, 'verified'); assert.equal(done.attempts, 2);
    assert.equal(providerCalls, 2); assert.equal(done.prUrl, undefined);
    assert.equal(done.events.filter(x => x.event === 'operator_reconciled').length, 1);
  } finally { fs.rmSync(root, { recursive: true, force: true }); }
});

test('dirty worktree, changed base and altered signed scope block reconciliation', async () => {
  const { root, repo, revision } = fixtureRepo();
  try {
    const stateDir = path.join(root, 'state');
    const { task, publicKey } = signedTask({ baseRevision: revision });
    await runTask({ task, repo, stateDir, publicKey, shadow: true });
    const stateFile = path.join(stateDir, 'tasks', `${task.id}.json`);
    const state = core.read(stateFile, null);
    const worktree = path.join(stateDir, 'worktrees', task.id);
    shell(repo, 'git', 'worktree', 'add', '-b', `eng-loop/${task.id}`, worktree, revision);
    Object.assign(state, { status: 'blocked', worktree, branch: `eng-loop/${task.id}`, commit: revision, recoveryPhase: 'building' });
    core.save(stateFile, state);
    const decision = { operator: 'operator', evidenceRef: 'inspection-1', modelResponseDisposition: 'unavailable', reservations: [] };
    fs.writeFileSync(path.join(worktree, 'example.js'), 'module.exports = 9;\n');
    assert.throws(() => reconcileTask({ task, repo, stateDir, publicKey, decision }), { code: 'worktree_reconciliation_required' });
    shell(worktree, 'git', 'checkout', '--', 'example.js');
    assert.throws(() => reconcileTask({ task: { ...task, specification: task.specification + ' changed' }, repo, stateDir, publicKey, decision }),
      { code: 'approval_invalid' });
    shell(worktree, 'git', '-c', 'user.name=Test', '-c', 'user.email=test@example.com',
      'commit', '--allow-empty', '-m', 'unexpected worktree head');
    assert.throws(() => reconcileTask({ task, repo, stateDir, publicKey, decision }),
      { code: 'worktree_reconciliation_required' });
    shell(worktree, 'git', 'reset', '--hard', revision);
    shell(repo, 'git', '-c', 'user.name=Test', '-c', 'user.email=test@example.com',
      'commit', '--allow-empty', '-m', 'base moved');
    shell(repo, 'git', 'push', 'origin', 'migration/render-current-main');
    assert.throws(() => reconcileTask({ task, repo, stateDir, publicKey, decision }), { code: 'base_revision_changed' });
    assert.equal(core.read(stateFile, null).status, 'blocked');
  } finally { fs.rmSync(root, { recursive: true, force: true }); }
});

test('budget exhaustion pauses without spending and resumes after day rollover under weekly ceiling', async () => {
  const { root, repo, revision } = fixtureRepo();
  try {
    const stateDir = path.join(root, 'state'), ledgerFile = path.join(stateDir, 'budget.json');
    const { task, publicKey } = signedTask({ baseRevision: revision });
    await runTask({ task, repo, stateDir, publicKey, shadow: true });
    core.save(ledgerFile, { reservations: [{ id: 'prior', taskId: 'other', model: core.MODEL,
      day: '2026-12-14', week: '2026-12-14', reservedUsd: 5, status: 'settled' }] });
    let current = new Date('2026-12-14T23:59:00Z'), providerCalls = 0;
    const model = async (prompt) => {
      const row = core.reserve(ledgerFile, task.id, prompt, current);
      providerCalls++;
      core.settle(ledgerFile, row.id, { input_tokens: 10, output_tokens: 10 });
      return prompt.includes('independent verifier') ?
        { text: JSON.stringify({ pass: true, failures: [] }), usage: row } :
        { text: 'diff --git a/example.js b/example.js\n--- a/example.js\n+++ b/example.js\n@@ -1 +1 @@\n-module.exports = 1;\n+module.exports = 2;\n', usage: row };
    };
    const opts = { task, repo, stateDir, publicKey, model, publish: false, now: () => current,
      check: cwd => ({ ok: cp.spawnSync('node', ['example.test.js'], { cwd }).status === 0, output: '' }) };
    await assert.rejects(runTask(opts), { code: 'budget_exhausted' });
    let paused = core.read(path.join(stateDir, 'tasks', `${task.id}.json`), null);
    assert.equal(paused.status, 'budget_exhausted'); assert.equal(paused.attempts, 0); assert.equal(providerCalls, 0);
    assert.equal((await runTask(opts)).status, 'budget_exhausted'); assert.equal(providerCalls, 0);
    current = new Date('2026-12-15T00:01:00Z');
    const done = await runTask(opts);
    assert.equal(done.status, 'verified'); assert.equal(done.attempts, 1); assert.equal(providerCalls, 2);
    assert.ok(done.events.some(x => x.event === 'budget_period_resumed'));
    const ledger = core.read(ledgerFile, {}).reservations;
    assert.equal(ledger[0].reservedUsd, 5); assert.equal(ledger.length, 3);
    assert.equal((await runTask(opts)).status, 'verified'); assert.equal(providerCalls, 2);
  } finally { fs.rmSync(root, { recursive: true, force: true }); }
});

test('weekly ceiling remains after daily rollover and reconciliation cannot reset correction count', async () => {
  const { root, repo, revision } = fixtureRepo();
  try {
    const stateDir = path.join(root, 'state'), ledgerFile = path.join(stateDir, 'budget.json');
    const { task, publicKey } = signedTask({ baseRevision: revision });
    await runTask({ task, repo, stateDir, publicKey, shadow: true });
    core.save(ledgerFile, { reservations: [{ id: 'week-full', taskId: 'other', day: '2026-12-14',
      week: '2026-12-14', reservedUsd: 25, status: 'settled' }] });
    let current = new Date('2026-12-14T23:59:00Z'), calls = 0;
    const model = async prompt => { core.reserve(ledgerFile, task.id, prompt, current); calls++; return { text: '', usage: {} }; };
    const opts = { task, repo, stateDir, publicKey, model, publish: false, now: () => current };
    await assert.rejects(runTask(opts), { code: 'budget_exhausted' });
    current = new Date('2026-12-15T00:01:00Z');
    assert.equal((await runTask(opts)).status, 'budget_exhausted'); assert.equal(calls, 0);
    assert.equal(core.budgetAvailability(ledgerFile, 'short', current).available, false);
    const stateFile = path.join(stateDir, 'tasks', `${task.id}.json`), state = core.read(stateFile, null);
    state.status = 'blocked'; state.recoveryPhase = 'builder'; state.attempts = 3;
    state.inflight = { kind: 'builder', promptChars: 100, startedAt: current.toISOString() };
    core.save(stateFile, state);
    assert.equal(reconcileTask({ task, repo, stateDir, publicKey, decision: {
      operator: 'operator', evidenceRef: 'verified-no-charge', modelResponseDisposition: 'unavailable', reservations: []
    }}).status, 'failed');
    assert.equal(core.read(stateFile, null).attempts, 3);
  } finally { fs.rmSync(root, { recursive: true, force: true }); }
});

test('checkpointed builder response resumes without repeating its model request', async () => {
  const { root, repo, revision } = fixtureRepo();
  try {
    const stateDir = path.join(root, 'state');
    const { task, publicKey } = signedTask({ baseRevision: revision });
    await runTask({ task, repo, stateDir, publicKey, shadow: true });
    const worktree = path.join(stateDir, 'worktrees', task.id);
    shell(repo, 'git', 'worktree', 'add', '-b', `eng-loop/${task.id}`, worktree, revision);
    const stateFile = path.join(stateDir, 'tasks', `${task.id}.json`), state = core.read(stateFile, null);
    const patch = 'diff --git a/example.js b/example.js\n--- a/example.js\n+++ b/example.js\n@@ -1 +1 @@\n-module.exports = 1;\n+module.exports = 2;\n';
    const promptHash = crypto.createHash('sha256').update(promptFor(task, worktree, '')).digest('hex');
    Object.assign(state, { status: 'building', worktree, branch: `eng-loop/${task.id}`, commit: revision,
      attempts: 1, pendingModelReply: { kind: 'builder', promptHash,
        reply: { text: patch, usage: { id: 'already-paid' } } },
      modelUsage: [{ id: 'already-paid' }] });
    core.save(stateFile, state);
    let builderCalls = 0, verifierCalls = 0;
    const model = async prompt => {
      if (prompt.includes('independent verifier')) {
        verifierCalls++; return { text: JSON.stringify({ pass: true, failures: [] }), usage: { id: 'verify' } };
      }
      builderCalls++; throw new Error('checkpoint was replayed');
    };
    const done = await runTask({ task, repo, stateDir, publicKey, model, publish: false,
      check: cwd => ({ ok: cp.spawnSync('node', ['example.test.js'], { cwd }).status === 0, output: '' }) });
    assert.equal(done.status, 'verified'); assert.equal(builderCalls, 0); assert.equal(verifierCalls, 1);
    assert.equal(done.modelUsage.filter(x => x.id === 'already-paid').length, 1);
  } finally { fs.rmSync(root, { recursive: true, force: true }); }
});

test('uncertain provider HTTP result keeps its durable reservation pending', async () => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'eng-loop-provider-'));
  try {
    const ledgerFile = path.join(dir, 'budget.json');
    let attempts = 0;
    await assert.rejects(core.modelCall('synthetic prompt', ledgerFile, 'sample_001', 'synthetic-key', async () => {
      attempts++; return { ok: false, status: 429 };
    }), { code: 'spend_reconciliation_required' });
    assert.equal(attempts, 1);
    const pending = core.read(ledgerFile, {}).reservations;
    assert.equal(pending.length, 1); assert.equal(pending[0].status, 'pending');
    assert.throws(() => core.reserve(ledgerFile, 'sample_001', 'another request'), { code: 'unsettled_spend' });
  } finally { fs.rmSync(dir, { recursive: true, force: true }); }
});
