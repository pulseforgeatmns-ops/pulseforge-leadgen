'use strict';

// ENG-LOOP-001 is an operator-side tool. Nothing here is loaded by the app or CI deploy path.
const fs = require('node:fs');
const path = require('node:path');
const crypto = require('node:crypto');
const cp = require('node:child_process');
const os = require('node:os');

const DAY_USD = 5;
const WEEK_USD = 25;
const MAX_CORRECTIONS = 2;
const MODEL = 'claude-haiku-4-5-20251001';
// Deliberately conservative upper bound, including room for provider price changes.
const INPUT_USD_PER_M = 10;
const OUTPUT_USD_PER_M = 50;
const MAX_OUTPUT_TOKENS = 4096;
const MAX_INPUT_CHARS = 60000;
const FORBIDDEN = /(^|\/)(\.git|\.github|\.env[^/]*|secrets?[^/]*|node_modules|deploy|migrations)(\/|$)|^(Dockerfile|railway\.json|render\.yaml|AGENTS\.md|AGENT_RULES\.md)$/i;
const TERMINAL = new Set(['rejected', 'completed', 'failed']);

function fail(code, detail = '') { const error = new Error(detail || code); error.code = code; throw error; }
function sha(value) { return crypto.createHash('sha256').update(value).digest('hex'); }
function canonical(value) {
  if (Array.isArray(value)) return '[' + value.map(canonical).join(',') + ']';
  if (value && typeof value === 'object') return '{' + Object.keys(value).sort().map(k => JSON.stringify(k) + ':' + canonical(value[k])).join(',') + '}';
  return JSON.stringify(value);
}
function allowedFile(file) {
  return typeof file === 'string' && /^[A-Za-z0-9._/-]+$/.test(file) && !path.isAbsolute(file) &&
    !file.split('/').includes('..') && !file.includes('\\') && !FORBIDDEN.test(file);
}
function validateTask(task, publicKey) {
  if (!task || task.contract !== 'ENG-LOOP-001/v1' || !/^[a-zA-Z0-9_-]{3,80}$/.test(task.id || '')) fail('invalid_task');
  if (task.repository !== 'pulseforgeatmns-ops/pulseforge-leadgen' || task.baseBranch !== 'migration/render-current-main' ||
      !/^[0-9a-f]{40}$/.test(task.baseRevision || '')) fail('invalid_target');
  if (typeof task.specification !== 'string' || task.specification.trim().length < 30 ||
      !Array.isArray(task.acceptanceCriteria) || !task.acceptanceCriteria.length ||
      task.acceptanceCriteria.some(x => typeof x !== 'string' || !x.trim()) ||
      !Array.isArray(task.allowedFiles) || !task.allowedFiles.length || !task.allowedFiles.every(allowedFile) ||
      new Set(task.allowedFiles).size !== task.allowedFiles.length) fail('incomplete_scope');
  if (!Array.isArray(task.checks) || !task.checks.length || task.checks.some(c => !Array.isArray(c) || !c.length ||
      c.some(arg => typeof arg !== 'string' || !arg || arg.length > 300) || !['node', 'npm'].includes(c[0]))) fail('invalid_checks');
  if (!publicKey || !task.approval || typeof task.approval.signature !== 'string' ||
      typeof task.approval.actor !== 'string' || !task.approval.actor.trim() ||
      !Number.isFinite(Date.parse(task.approval.approvedAt))) fail('approval_missing');
  const signed = { ...task, approval: { actor: task.approval.actor, approvedAt: task.approval.approvedAt } };
  let valid = false;
  try { valid = crypto.verify(null, Buffer.from(canonical(signed)), publicKey, Buffer.from(task.approval.signature, 'base64')); } catch {}
  if (!valid) fail('approval_invalid');
  return sha(canonical(task));
}
function networkEnv() {
  const names = ['PATH', 'HOME', 'GH_TOKEN', 'HTTPS_PROXY', 'HTTP_PROXY', 'ALL_PROXY', 'NO_PROXY',
    'https_proxy', 'http_proxy', 'all_proxy', 'no_proxy', 'SSL_CERT_FILE', 'GIT_SSL_CAINFO'];
  return Object.fromEntries(names.filter(name => process.env[name] !== undefined).map(name => [name, process.env[name]]));
}
function git(cwd, args) {
  const result = cp.spawnSync('git', args, { cwd, encoding: 'utf8', timeout: 30000,
    env: { ...networkEnv(), GIT_TERMINAL_PROMPT: '0' } });
  if (result.status !== 0) fail('git_failed', (result.stderr || '').trim());
  return result.stdout.trimEnd();
}
function save(file, value) {
  fs.mkdirSync(path.dirname(file), { recursive: true, mode: 0o700 });
  const temp = file + '.' + process.pid + '.tmp';
  fs.writeFileSync(temp, JSON.stringify(value, null, 2) + '\n', { mode: 0o600 });
  fs.renameSync(temp, file);
}
function read(file, fallback) { return fs.existsSync(file) ? JSON.parse(fs.readFileSync(file, 'utf8')) : fallback; }
function lock(dir) {
  const lockPath = path.join(dir, '.lock');
  fs.mkdirSync(dir, { recursive: true, mode: 0o700 });
  const bootId = fs.readFileSync('/proc/sys/kernel/random/boot_id', 'utf8').trim();
  const start = fs.readFileSync(`/proc/${process.pid}/stat`, 'utf8').split(' ')[21];
  try { fs.mkdirSync(lockPath); }
  catch {
    const owner = read(path.join(lockPath, 'owner.json'), null);
    let live = false;
    if (owner && owner.bootId === bootId) {
      try { live = fs.readFileSync(`/proc/${owner.pid}/stat`, 'utf8').split(' ')[21] === owner.start; } catch {}
    }
    if (live || !owner) fail('already_running', `Lock at ${lockPath} belongs to a live or unknown process`);
    fs.renameSync(lockPath, `${lockPath}.stale-${Date.now()}`);
    fs.mkdirSync(lockPath);
  }
  save(path.join(lockPath, 'owner.json'), { pid: process.pid, bootId, start });
  return () => fs.rmSync(lockPath, { recursive: true, force: true });
}
function dateKeys(now) {
  const date = new Date(now);
  const day = date.toISOString().slice(0, 10);
  const start = new Date(Date.UTC(date.getUTCFullYear(), date.getUTCMonth(), date.getUTCDate()));
  start.setUTCDate(start.getUTCDate() - ((start.getUTCDay() + 6) % 7));
  return { day, week: start.toISOString().slice(0, 10) };
}
function reservationUsd(inputLength) {
  if (inputLength > MAX_INPUT_CHARS) fail('prompt_too_large');
  return Math.ceil((inputLength * INPUT_USD_PER_M + MAX_OUTPUT_TOKENS * OUTPUT_USD_PER_M) / 1e6 * 1e6) / 1e6;
}
function budgetCapacity(ledgerFile, inputLength, now = new Date()) {
  const ledger = read(ledgerFile, { reservations: [] });
  if (ledger.reservations.some(x => x.status === 'pending')) fail('unsettled_spend');
  const keys = dateKeys(now);
  const daySpent = ledger.reservations.filter(x => x.day === keys.day).reduce((s, x) => s + x.reservedUsd, 0);
  const weekSpent = ledger.reservations.filter(x => x.week === keys.week).reduce((s, x) => s + x.reservedUsd, 0);
  const requiredUsd = reservationUsd(inputLength);
  return { ...keys, daySpent, weekSpent, requiredUsd, dayRemaining: DAY_USD - daySpent,
    weekRemaining: WEEK_USD - weekSpent, available: daySpent + requiredUsd <= DAY_USD &&
      weekSpent + requiredUsd <= WEEK_USD };
}
function reserve(ledgerFile, taskId, input, now = new Date()) {
  const capacity = budgetCapacity(ledgerFile, input.length, now);
  if (!capacity.available) fail('budget_exhausted');
  const ledger = read(ledgerFile, { reservations: [] });
  const entry = { id: crypto.randomUUID(), taskId, model: MODEL, day: capacity.day, week: capacity.week,
    reservedUsd: capacity.requiredUsd, status: 'pending', startedAt: now.toISOString() };
  ledger.reservations.push(entry); save(ledgerFile, ledger);
  return entry;
}
function reconcileReservation(ledgerFile, taskId, id, evidence, decisionDigest) {
  const ledger = read(ledgerFile, { reservations: [] });
  const existing = ledger.reservations.find(x => x.id === id && x.taskId === taskId);
  if (existing?.status === 'reconciled' && existing.reconciliationDigest === decisionDigest &&
      existing.providerReceipt === evidence?.receipt && existing.chargedUsd === evidence?.chargedUsd)
    return existing;
  const pending = ledger.reservations.filter(x => x.status === 'pending');
  if (pending.length !== 1 || pending[0].id !== id || pending[0].taskId !== taskId) fail('reservation_mismatch');
  if (!evidence || typeof evidence.receipt !== 'string' || evidence.receipt.trim().length < 8 ||
      !Number.isFinite(evidence.chargedUsd) || evidence.chargedUsd < 0) fail('charge_evidence_missing');
  const entry = pending[0];
  entry.status = 'reconciled'; entry.providerReceipt = evidence.receipt;
  entry.chargedUsd = evidence.chargedUsd;
  entry.reconciliationDigest = decisionDigest;
  entry.reservedUsd = Math.max(entry.reservedUsd, evidence.chargedUsd); // Never refund a reservation.
  entry.reconciledAt = new Date().toISOString();
  save(ledgerFile, ledger);
  return entry;
}
function settle(ledgerFile, id, usage, responseDigest = null) {
  const ledger = read(ledgerFile, { reservations: [] });
  const entry = ledger.reservations.find(x => x.id === id && x.status === 'pending');
  if (!entry) fail('reservation_missing');
  entry.status = 'settled'; entry.inputTokens = usage.input_tokens; entry.outputTokens = usage.output_tokens;
  entry.estimatedUsd = (usage.input_tokens * INPUT_USD_PER_M + usage.output_tokens * OUTPUT_USD_PER_M) / 1e6;
  entry.reservedUsd = Math.max(entry.reservedUsd, entry.estimatedUsd);
  if (responseDigest) entry.responseDigest = responseDigest;
  entry.finishedAt = new Date().toISOString(); save(ledgerFile, ledger);
  return entry;
}
async function modelCall(prompt, ledgerFile, taskId, apiKey, fetchFn = fetch, onReserved = null) {
  if (!apiKey) fail('model_key_missing');
  if (fetchFn === fetch && (process.env.HTTPS_PROXY || process.env.https_proxy) &&
      process.env.NODE_USE_ENV_PROXY !== '1' && !process.execArgv.includes('--use-env-proxy'))
    fail('proxy_configuration_missing', 'Start Node with NODE_USE_ENV_PROXY=1 before making model calls');
  const reservation = reserve(ledgerFile, taskId, prompt);
  if (onReserved) {
    try { onReserved(reservation); } catch { fail('spend_reconciliation_required', `Reservation checkpoint failed: ${reservation.id}`); }
  }
  let response;
  try {
    response = await fetchFn('https://api.anthropic.com/v1/messages', {
      method: 'POST', headers: { 'x-api-key': apiKey, 'anthropic-version': '2023-06-01', 'content-type': 'application/json' },
      body: JSON.stringify({ model: MODEL, max_tokens: MAX_OUTPUT_TOKENS, messages: [{ role: 'user', content: prompt }] }),
      signal: AbortSignal.timeout(120000)
    });
  } catch (error) { fail('spend_reconciliation_required', error.message); }
  if (!response.ok) fail('spend_reconciliation_required', `Provider HTTP ${response.status}; reservation ${reservation.id}`);
  let body;
  try { body = await response.json(); } catch { fail('spend_reconciliation_required', `Invalid provider response; reservation ${reservation.id}`); }
  if (!Number.isInteger(body.usage?.input_tokens) || !Number.isInteger(body.usage?.output_tokens)) fail('spend_reconciliation_required');
  const text = body.content?.filter(x => x.type === 'text').map(x => x.text).join('\n') || '';
  const artifact = { text, inputTokens: body.usage.input_tokens, outputTokens: body.usage.output_tokens };
  const responseDigest = sha(canonical(artifact));
  try { save(path.join(path.dirname(ledgerFile), 'responses', `${reservation.id}.json`), artifact); }
  catch { fail('spend_reconciliation_required', `Response could not be saved; reservation ${reservation.id}`); }
  const usage = settle(ledgerFile, reservation.id, body.usage, responseDigest);
  return { text, usage };
}
function changedFiles(cwd, base) {
  return git(cwd, ['diff', '--name-only', base, 'HEAD']).split('\n').filter(Boolean);
}
function verifyScope(cwd, task) {
  const changed = changedFiles(cwd, task.baseRevision);
  if (!changed.length || changed.some(f => !task.allowedFiles.includes(f))) fail('unauthorized_change', changed.join(', '));
  return changed;
}
function containerCheck(cwd, args) {
  const result = cp.spawnSync('docker', ['run', '--rm', '--network', 'none', '--read-only', '--cap-drop', 'ALL',
    '--security-opt', 'no-new-privileges', '--pids-limit', '128', '--memory', '1g', '--cpus', '2',
    '--user', `${process.getuid()}:${process.getgid()}`, '--tmpfs', '/tmp:rw,nosuid,size=64m,mode=1777',
    '-v', `${cwd}:/work:ro`, '-w', '/work', 'node:22-bookworm', ...args],
    { encoding: 'utf8', timeout: 600000, maxBuffer: 1024 * 1024, env: { PATH: process.env.PATH, HOME: process.env.HOME } });
  return { ok: result.status === 0, status: result.status, output: (result.stdout + result.stderr).slice(-12000) };
}
function prepareDependencies(cwd) {
  if (!fs.existsSync(path.join(cwd, 'package-lock.json')) || fs.existsSync(path.join(cwd, 'node_modules'))) return;
  const env = networkEnv();
  delete env.GH_TOKEN;
  env.HOME = os.tmpdir();
  env.NPM_CONFIG_CACHE = path.join(os.tmpdir(), 'eng-loop-npm-cache');
  const result = cp.spawnSync('npm', ['ci', '--ignore-scripts', '--no-audit', '--no-fund', '--loglevel=error'],
    { cwd, encoding: 'utf8', timeout: 600000, maxBuffer: 1024 * 1024, env });
  if (result.status !== 0) fail('dependency_setup_failed', (result.stdout + result.stderr).slice(-12000));
}
function safeSource(cwd, file) {
  if (!allowedFile(file)) fail('unauthorized_change', file);
  let current = cwd;
  for (const part of file.split('/')) {
    current = path.join(current, part);
    let stat;
    try { stat = fs.lstatSync(current); } catch (error) {
      if (error.code === 'ENOENT') return;
      throw error;
    }
    if (stat.isSymbolicLink()) fail('symlink_forbidden', file);
  }
  if (!fs.statSync(current).isFile()) fail('non_file_source', file);
}
function applyPatch(cwd, patch, task) {
  if (typeof patch !== 'string' || patch.length > 100000) fail('invalid_patch');
  if (/^(?:new file mode|old mode|new mode) (?:120000|160000)$/m.test(patch)) fail('symlink_forbidden');
  const files = [...patch.matchAll(/^(?:diff --git a\/([^ ]+) b\/([^\n]+)|--- a\/([^\n]+)|\+\+\+ b\/([^\n]+))$/gm)]
    .flatMap(x => x.slice(1).filter(Boolean));
  if (!files.length || files.some(f => !task.allowedFiles.includes(f))) fail('unauthorized_change');
  task.allowedFiles.forEach(file => safeSource(cwd, file));
  const check = cp.spawnSync('git', ['apply', '--check', '-'], { cwd, input: patch, encoding: 'utf8' });
  if (check.status !== 0) fail('patch_failed', check.stderr);
  const applied = cp.spawnSync('git', ['apply', '-'], { cwd, input: patch, encoding: 'utf8' });
  if (applied.status !== 0) fail('patch_failed', applied.stderr);
  task.allowedFiles.forEach(file => safeSource(cwd, file));
  const changed = git(cwd, ['status', '--porcelain']).split('\n').filter(Boolean).map(x => x.slice(3));
  if (changed.some(f => !task.allowedFiles.includes(f))) fail('unauthorized_change');
  git(cwd, ['add', '--', ...changed]);
  git(cwd, ['-c', 'user.name=Pulseforge Engineering Loop', '-c', 'user.email=engineering-loop@users.noreply.github.com',
    'commit', '-m', `ENG-LOOP task ${task.id}`]);
  return git(cwd, ['rev-parse', 'HEAD']);
}
module.exports = { DAY_USD, WEEK_USD, MAX_CORRECTIONS, MODEL, TERMINAL, fail, canonical, validateTask,
  git, networkEnv, save, read, lock, budgetCapacity, reserve, settle, reconcileReservation, modelCall,
  changedFiles, verifyScope, containerCheck,
  prepareDependencies, safeSource, applyPatch };
