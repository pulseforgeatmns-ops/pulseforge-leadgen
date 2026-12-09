'use strict';

// Offline evaluation provenance. No provider client, database or production
// research authority is imported here.
const fs = require('node:fs');
const path = require('node:path');
const crypto = require('node:crypto');
const os = require('node:os');

const CLASSIFICATION = 'reconstructed_from_captured_terminal_transcript';
const sha = bytes => crypto.createHash('sha256').update(bytes).digest('hex');
const TRANSCRIPT_NAME = 'captured-terminal-transcript.txt';
const ARTIFACT_NAME = 'reconstructed-artifact.json';
const REPORT_NAME = 'recovery-report.json';
const CLAIM_NAME = 'continuation-claim.json';

function extractCapturedArtifact(transcriptBytes) {
  if (!Buffer.isBuffer(transcriptBytes) || transcriptBytes.length < 100 || transcriptBytes.length > 1024 * 1024)
    throw new Error('transcript_size_invalid');
  const text = transcriptBytes.toString('utf8');
  if (Buffer.from(text, 'utf8').length !== transcriptBytes.length) throw new Error('transcript_utf8_invalid');
  const candidates = [];
  for (let start = text.indexOf('{'); start >= 0; start = text.indexOf('{', start + 1)) {
    let depth = 0, quoted = false, escaped = false, end = -1;
    for (let i = start; i < text.length; i++) {
      const ch = text[i];
      if (quoted) {
        if (escaped) escaped = false;
        else if (ch === '\\') escaped = true;
        else if (ch === '"') quoted = false;
      } else if (ch === '"') quoted = true;
      else if (ch === '{' || ch === '[') depth++;
      else if (ch === '}' || ch === ']') { depth--; if (!depth) { end = i + 1; break; } }
    }
    if (end < 0) continue;
    const raw = text.slice(start, end);
    let parsed;
    try { parsed = JSON.parse(raw); } catch { continue; }
    if (parsed?.spec === 'SPEC-SCOUT-P0-FIELD-SCORING-002' && Array.isArray(parsed.rows)
      && parsed.rows.length === 1 && parsed.rows[0]?.id === 'p02') candidates.push({ raw, parsed });
  }
  if (!candidates.length) throw new Error('captured_artifact_missing');
  if (candidates.some(item => item.raw !== candidates[0].raw)) throw new Error('conflicting_artifact_captures');
  return { original: candidates[0].parsed, capturedJson: candidates[0].raw,
    occurrences: candidates.length, capturedJsonSha256: sha(Buffer.from(candidates[0].raw)) };
}

function within(dir, parent) {
  const relative = path.relative(parent, dir);
  return relative === '' || (relative !== '..' && !relative.startsWith(`..${path.sep}`) && !path.isAbsolute(relative));
}

// This evaluator runs only in explicit local mode. Termux's app-private home
// persists across process restarts without root or a separately mounted disk.
function requireLocalStorageRoot(root, { mode, homeDir = os.homedir(), tmpDir = os.tmpdir() } = {}) {
  if (mode !== 'local') throw new Error('local_storage_mode_required');
  if (!root || !path.isAbsolute(root)) throw new Error('storage_dir_absolute_required');
  const real = fs.realpathSync(root);
  const home = fs.realpathSync(homeDir);
  const ephemeral = ['/tmp', '/var/tmp', '/run', '/dev/shm', '/data/local/tmp', tmpDir,
    process.env.TMPDIR, process.env.PREFIX && path.join(process.env.PREFIX, 'tmp')]
    .filter(Boolean).map(item => path.resolve(item));
  if (ephemeral.some(item => within(real, item) || within(home, item))
    || real.split(path.sep).some(part => ['cache', '.cache', 'tmp', 'temp'].includes(part.toLowerCase())))
    throw new Error('ephemeral_storage_refused');
  if (real === home || !within(real, home)) throw new Error('storage_must_be_in_private_home');
  const stat = fs.statSync(real);
  if (!stat.isDirectory()) throw new Error('storage_dir_not_directory');
  if (typeof process.getuid === 'function' && stat.uid !== process.getuid())
    throw new Error('storage_dir_not_owned');
  if (stat.mode & 0o077) throw new Error('storage_dir_not_private');
  fs.accessSync(real, fs.constants.W_OK);
  return { root: real, mode: 'local' };
}

function writeExclusiveAtomic(file, bytes) {
  if (fs.existsSync(file)) throw Object.assign(new Error('artifact_already_exists'), { code: 'EEXIST' });
  const temp = `${file}.${crypto.randomUUID()}.tmp`;
  const fd = fs.openSync(temp, 'wx', 0o600);
  try { fs.writeFileSync(fd, bytes); fs.fsyncSync(fd); } finally { fs.closeSync(fd); }
  try {
    fs.linkSync(temp, file); // atomic no-replace publication
    fs.rmSync(temp);
    fs.chmodSync(file, 0o400);
    const dirFd = fs.openSync(path.dirname(file), 'r');
    try { fs.fsyncSync(dirFd); } finally { fs.closeSync(dirFd); }
  } catch (error) { fs.rmSync(temp, { force: true }); throw error; }
}

function writeCheckpointAtomic(file, bytes) {
  const temp = `${file}.${crypto.randomUUID()}.tmp`;
  const fd = fs.openSync(temp, 'wx', 0o600);
  try { fs.writeFileSync(fd, bytes); fs.fsyncSync(fd); } finally { fs.closeSync(fd); }
  try {
    fs.renameSync(temp, file);
    const dirFd = fs.openSync(path.dirname(file), 'r');
    try { fs.fsyncSync(dirFd); } finally { fs.closeSync(dirFd); }
  } catch (error) { fs.rmSync(temp, { force: true }); throw error; }
}

function verifyReconstructedArtifact(artifactFile) {
  const bytes = fs.readFileSync(artifactFile);
  const artifact = JSON.parse(bytes);
  const provenance = artifact.reconstruction;
  if (path.basename(artifactFile) !== ARTIFACT_NAME || provenance?.classification !== CLASSIFICATION
    || provenance.transcriptFile !== TRANSCRIPT_NAME || provenance.reportFile !== REPORT_NAME)
    throw new Error('reconstruction_provenance_missing');
  const dir = path.dirname(artifactFile);
  const transcript = fs.readFileSync(path.join(dir, TRANSCRIPT_NAME));
  const report = JSON.parse(fs.readFileSync(path.join(dir, REPORT_NAME)));
  const captured = extractCapturedArtifact(transcript);
  const { reconstruction: _ignored, ...original } = artifact;
  if (sha(transcript) !== provenance.transcriptSha256
    || captured.capturedJsonSha256 !== provenance.capturedJsonSha256
    || JSON.stringify(captured.original) !== JSON.stringify(original)
    || report.reconstructedArtifactSha256 !== sha(bytes)
    || report.transcriptSha256 !== sha(transcript)
    || report.classification !== CLASSIFICATION || report.recoveryDecision !== 'importable_unvalidated')
    throw new Error('reconstruction_integrity_mismatch');
  return { artifactSha256: sha(bytes), transcriptSha256: sha(transcript), report };
}

function claimContinuation(artifactFile, outFile, artifactSha256) {
  const dir = path.dirname(artifactFile);
  if (path.dirname(outFile) !== dir || path.basename(outFile) === ARTIFACT_NAME)
    throw new Error('continuation_output_must_share_run_directory');
  const claim = { classification: CLASSIFICATION, sourceArtifactSha256: artifactSha256,
    outFile: path.basename(outFile), claimedAt: new Date().toISOString() };
  const file = path.join(dir, CLAIM_NAME);
  const fd = fs.openSync(file, 'wx', 0o600);
  try { fs.writeFileSync(fd, `${JSON.stringify(claim, null, 2)}\n`); fs.fsyncSync(fd); }
  finally { fs.closeSync(fd); }
  const dirFd = fs.openSync(dir, 'r');
  try { fs.fsyncSync(dirFd); } finally { fs.closeSync(dirFd); }
  return claim;
}

function reconstructTranscript({ corpus, transcriptBytes, storageDir, storageMode, runId, inspectOriginal, storageOptions }) {
  const storage = requireLocalStorageRoot(storageDir, { ...storageOptions, mode: storageMode });
  if (!/^[a-z0-9][a-z0-9-]{7,63}$/.test(runId || '')) throw new Error('recovery_run_id_invalid');
  const captured = extractCapturedArtifact(transcriptBytes);
  const originalBytes = Buffer.from(captured.capturedJson);
  // The existing recovery inspector proves source identity and settled spend.
  const inspection = inspectOriginal(corpus, originalBytes);
  if (inspection.row.label?.eventStatus !== 'supported'
    || inspection.row.label.expectedDisposition !== 'hold'
    || inspection.row.label.sourceSufficient !== false
    || inspection.row.label.events?.length !== 1
    || inspection.row.label.events?.[0]?.eventDate !== null
    || inspection.row.label.events[0].purchasingResponsibility !== 'unresolved'
    || inspection.row.label.purchasingDecisionMaker?.certainty !== 'unresolved'
    || inspection.row.validationStatus !== 'needs_adjudication'
    || inspection.row.evidenceIssues.length !== 1
    || inspection.row.evidenceIssues[0] !== 'events[0].event_date_not_cited')
    throw new Error('p02_uncertainty_not_preserved');
  const runDir = path.join(storage.root, runId);
  fs.mkdirSync(runDir, { mode: 0o700 }); // exclusive: never replace a prior reconstruction
  const timestamp = new Date().toISOString();
  const provenance = { classification: CLASSIFICATION, reconstructedAt: timestamp,
    transcriptFile: TRANSCRIPT_NAME, reportFile: REPORT_NAME,
    transcriptSha256: sha(transcriptBytes), capturedJsonSha256: captured.capturedJsonSha256,
    capturedOccurrences: captured.occurrences,
    originalRenderFileSha256: null,
    unverifiableOriginalMetadata: ['original_render_file_sha256', 'original_file_mtime', 'byte_for_byte_file_identity'] };
  const reconstructed = { ...captured.original, reconstruction: provenance };
  const artifactBytes = Buffer.from(`${JSON.stringify(reconstructed, null, 2)}\n`);
  const report = { classification: CLASSIFICATION, recoveryDecision: 'importable_unvalidated',
    rationale: 'One settled first call and the complete saved response reconcile; p02 still requires source adjudication.',
    reconstructedAt: timestamp, runId, manifestSha256: corpus.manifestSha256,
    sourceId: inspection.row.id, sourceSha256: inspection.row.sourceSha256,
    requestedModel: captured.original.modelId, servedModel: inspection.row.servedModel,
    promptVersion: captured.original.promptVersion, responseSha256: sha(Buffer.from(inspection.row.response)),
    usage: inspection.row.usage, reservationId: inspection.row.reservationId,
    settledUsd: inspection.priorSettledUsd, remainingAuthorizationUsd: inspection.remainingCeilingUsd,
    remainingCalls: inspection.remainingCalls, evidenceIssues: inspection.row.evidenceIssues,
    adjudicationNotes: ['The model prose says "specific date" but eventDate is null; no date may be inferred.',
      'Opening evidence does not establish the cleaning purchaser or facility governance.'],
    validationStatus: inspection.row.validationStatus,
    transcriptSha256: sha(transcriptBytes), capturedJsonSha256: captured.capturedJsonSha256,
    reconstructedArtifactSha256: sha(artifactBytes), capturedOccurrences: captured.occurrences,
    unverifiableOriginalMetadata: provenance.unverifiableOriginalMetadata,
    evidenceChecks: ['manifest_hash', 'source_hash', 'model_family', 'prompt_version', 'single_settled_attempt',
      'usage_cost', 'response_json', 'quote_membership', 'event_date_uncertainty'] };
  writeExclusiveAtomic(path.join(runDir, TRANSCRIPT_NAME), transcriptBytes);
  writeExclusiveAtomic(path.join(runDir, ARTIFACT_NAME), artifactBytes);
  writeExclusiveAtomic(path.join(runDir, REPORT_NAME), Buffer.from(`${JSON.stringify(report, null, 2)}\n`));
  return { runDir, report, storage };
}

module.exports = { CLASSIFICATION, TRANSCRIPT_NAME, ARTIFACT_NAME, REPORT_NAME, CLAIM_NAME,
  extractCapturedArtifact, requireLocalStorageRoot, writeExclusiveAtomic, writeCheckpointAtomic,
  verifyReconstructedArtifact, claimContinuation, reconstructTranscript };
