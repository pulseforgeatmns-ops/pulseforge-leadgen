'use strict';

// Private, isolated source-verification harness. Do not invoke without a new
// SCOUT-P0-033A authority; this file does not create one.
const fs = require('node:fs');
const path = require('node:path');
const { execFileSync } = require('node:child_process');
const { createFileCheckpoint, readSnapshot } = require('./scoutCommercialEvidenceTrial');
const { assertVerificationAuthority, createSourceVerifier } =
  require('../services/scoutCommercialSourceVerification');

async function runPreparedSourceVerification({ authorityPath, snapshotPath, baselinePlanPath,
  statePath, repoPath = path.resolve(__dirname, '..') }) {
  if (fs.existsSync(statePath) || fs.existsSync(`${authorityPath}.consumed`))
    throw Error('source_verification_already_consumed');
  const authority = JSON.parse(fs.readFileSync(authorityPath, 'utf8'));
  const { snapshot } = readSnapshot(snapshotPath);
  const baselinePlan = JSON.parse(fs.readFileSync(baselinePlanPath, 'utf8'));
  assertVerificationAuthority(authority, snapshot, baselinePlan, Date.now());
  const revision = execFileSync('git', ['rev-parse', 'HEAD'], { cwd: repoPath, encoding: 'utf8' }).trim();
  if (!/^[a-f0-9]{40}$/.test(revision)
    || execFileSync('git', ['status', '--porcelain'], { cwd: repoPath, encoding: 'utf8' }).trim())
    throw Error('source_verification_checkout_not_clean');
  const checkpoint = createFileCheckpoint(statePath, authorityPath);
  return createSourceVerifier({ checkpoint, implementationRevision: revision })
    .run({ authority, snapshot, baselinePlan });
}

if (require.main === module) {
  const [authorityPath, snapshotPath, baselinePlanPath, statePath] = process.argv.slice(2);
  if (![authorityPath, snapshotPath, baselinePlanPath, statePath].every(Boolean)) {
    process.stderr.write('usage: node scripts/scoutCommercialSourceVerificationTrial.js AUTHORITY.json SNAPSHOT.txt BASELINE_PLAN.json STATE.json\n');
    process.exitCode = 2;
  } else {
    runPreparedSourceVerification({ authorityPath, snapshotPath, baselinePlanPath, statePath })
      .then(result => process.stdout.write(JSON.stringify({ receipt: result.receipt,
        sourcePlanSha256: result.receipt.sourcePlanSha256 }) + '\n'))
      .catch(error => { process.stderr.write(`${error.message}\n`); process.exitCode = 1; });
  }
}

module.exports = { runPreparedSourceVerification };
