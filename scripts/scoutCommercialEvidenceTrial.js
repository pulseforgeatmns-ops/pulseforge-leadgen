'use strict';

// Local, isolated trial harness. No production DB or provider client.
const fs = require('node:fs');
const path = require('node:path');
const crypto = require('node:crypto');
const { execFileSync } = require('node:child_process');
const { assertAuthority, createCommercialEvidenceCollector } =
  require('../services/scoutCommercialEvidenceCollection');
const sourceProvenance = require('../services/scoutCommercialSourceProvenance');

const CONSUMED_REFS = new Set(['SCOUT-P0-031', 'SCOUT-P0-031A-next-trial', 'SCOUT-P0-031B']);
const FOCUSED_SOURCES = Object.freeze({ 90: 'https://lampreyhealth.org/',
  93: 'https://fountainsofhealthprimarycare.com/', 103: 'https://www.wiseowl.academy/',
  110: 'https://www.chapelschool.org/' });

function atomicWriteJson(target, value) {
  const directory = path.dirname(target);
  fs.mkdirSync(directory, { recursive: true, mode: 0o700 });
  const temporary = `${target}.${process.pid}.${crypto.randomBytes(8).toString('hex')}.tmp`;
  let fd;
  try {
    fd = fs.openSync(temporary, 'wx', 0o600);
    fs.writeFileSync(fd, JSON.stringify(value, null, 2));
    fs.fsyncSync(fd);
    fs.closeSync(fd); fd = null;
    fs.renameSync(temporary, target);
    const dirFd = fs.openSync(directory, 'r');
    try { fs.fsyncSync(dirFd); } finally { fs.closeSync(dirFd); }
  } finally {
    if (fd != null) fs.closeSync(fd);
    try { fs.unlinkSync(temporary); } catch { /* Renamed or absent. */ }
  }
}

function inspectLocalTrial(statePath) {
  if (!fs.existsSync(statePath)) return { status: 'unknown', reason: 'receipt_missing' };
  try {
    const state = JSON.parse(fs.readFileSync(statePath, 'utf8'));
    if (!state?.receipt || !['running', 'completed', 'failed', 'interrupted'].includes(state.receipt.status))
      return { status: 'unknown', reason: 'receipt_invalid' };
    return { status: state.receipt.status === 'running' ? 'interrupted' : state.receipt.status, state };
  } catch { return { status: 'unknown', reason: 'receipt_unreadable' }; }
}

function createFileCheckpoint(statePath, authorityPath) {
  if (fs.existsSync(statePath)) throw Error('trial_receipt_already_exists');
  const consumedPath = `${authorityPath}.consumed`;
  let lock;
  try {
    lock = fs.openSync(consumedPath, 'wx', 0o600);
    fs.writeFileSync(lock, new Date().toISOString());
    fs.fsyncSync(lock);
  } finally { if (lock != null) fs.closeSync(lock); }
  return state => atomicWriteJson(statePath, state);
}

function readSnapshot(file) {
  const contents = fs.readFileSync(file, 'utf8');
  const line = contents.split('\n').find(value => value.startsWith('{"sha256"'));
  const parsed = JSON.parse(line || contents);
  if (!parsed.sha256 || !parsed.snapshot) throw Error('snapshot_shape_invalid');
  return parsed;
}

function assertFocusedSourceScope(authority, snapshot, sourcePlan) {
  if (authority.eligibleCandidateIds == null) return;
  if (!sourcePlan || JSON.stringify(authority.permittedSources) !== JSON.stringify(['company_website']))
    throw Error('focused_source_scope_invalid');
  for (const row of sourcePlan.candidates) {
    const candidate = snapshot.candidates.find(x => x.id === row.candidateId);
    const admitted = sourceProvenance.plannedSources(candidate, row.relationships,
      row.remainingCommercialEvidence || []);
    const expected = FOCUSED_SOURCES[row.candidateId];
    if (expected ? admitted.length !== 1 || admitted[0].sourceUrl !== expected
      || !['facility_website', 'facility_location'].includes(admitted[0].sourceType)
      : admitted.length !== 0) throw Error('focused_source_scope_invalid');
  }
}

async function runPreparedTrial({ authorityPath, snapshotPath, sourcePlanPath, statePath, repoPath }) {
  const authority = JSON.parse(fs.readFileSync(authorityPath, 'utf8'));
  if (CONSUMED_REFS.has(authority.authorizationRef)) throw Error('previous_authority_consumed');
  const { sha256, snapshot } = readSnapshot(snapshotPath);
  assertAuthority(authority, snapshot, sha256, Date.now());
  const sourcePlan = sourcePlanPath == null ? null : JSON.parse(fs.readFileSync(sourcePlanPath, 'utf8'));
  sourceProvenance.assertBoundSourcePlan(authority, snapshot, sourcePlan);
  assertFocusedSourceScope(authority, snapshot, sourcePlan);
  const revision = execFileSync('git', ['rev-parse', 'HEAD'], { cwd: repoPath, encoding: 'utf8' }).trim();
  if (!/^[a-f0-9]{40}$/.test(revision)) throw Error('implementation_revision_invalid');
  if (execFileSync('git', ['status', '--porcelain'], { cwd: repoPath, encoding: 'utf8' }).trim())
    throw Error('checkout_not_clean');
  const checkpoint = createFileCheckpoint(statePath, authorityPath);
  let latest = null;
  const durableCheckpoint = state => { latest = state; checkpoint(state); };
  const markInterrupted = signal => {
    if (latest?.receipt?.status === 'running') {
      latest.receipt.status = 'interrupted';
      latest.receipt.stage = 'interrupted';
      latest.receipt.failedAt = new Date().toISOString();
      latest.receipt.failureReason = signal;
      checkpoint(latest);
    }
    process.exit(signal === 'SIGINT' ? 130 : 143);
  };
  const onInt = () => markInterrupted('SIGINT'), onTerm = () => markInterrupted('SIGTERM');
  process.once('SIGINT', onInt); process.once('SIGTERM', onTerm);
  try {
    return await createCommercialEvidenceCollector({ checkpoint: durableCheckpoint,
      implementationRevision: revision }).run({ authority, snapshot,
        snapshotSha256: sha256, sourcePlan });
  } finally {
    process.removeListener('SIGINT', onInt); process.removeListener('SIGTERM', onTerm);
  }
}

if (require.main === module) {
  const args = process.argv.slice(2);
  const [authorityPath, snapshotPath, sourcePlanPath, statePath] = args.length === 4
    ? args : [args[0], args[1], null, args[2]];
  if (![3, 4].includes(args.length) || !authorityPath || !snapshotPath || !statePath) {
    process.stderr.write('usage: node scripts/scoutCommercialEvidenceTrial.js AUTHORITY.json SNAPSHOT.txt [SOURCE_PLAN.json] STATE.json\n');
    process.exitCode = 2;
  } else {
    runPreparedTrial({ authorityPath, snapshotPath, sourcePlanPath, statePath,
      repoPath: path.resolve(__dirname, '..') })
      .then(result => process.stdout.write(JSON.stringify({ receipt: result.receipt, counts: result.preview.counts }) + '\n'))
      .catch(error => { process.stderr.write(`${error.message}\n`); process.exitCode = 1; });
  }
}

module.exports = { atomicWriteJson, inspectLocalTrial, createFileCheckpoint, readSnapshot,
  assertFocusedSourceScope, runPreparedTrial };
