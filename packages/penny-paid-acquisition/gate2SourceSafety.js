'use strict';

/**
 * SPEC-PENNY-GADS-005 — Node-native Gate 2 source safety checks (no rg/git grep).
 */

const fs = require('fs');
const path = require('path');

const DEFAULT_GATE2_MUTATE_SCAN_REL_PATHS = Object.freeze([
  'packages/penny-paid-acquisition/adapters/googleAdsGate2Evidence.js',
  'packages/penny-paid-acquisition/googleAdsGate2Audit.js',
  'scripts/verifySpecPennyGads005Gate2Production.js',
]);

const FORBIDDEN_MUTATE_PATTERNS = Object.freeze([
  /googleAds:mutate/,
  /mutateGoogleAds/,
]);

function isObfuscatedMutateGuardLine(line) {
  return /['"]googleAds['"]/.test(line)
    && /['"]:mutate['"]/.test(line)
    && /\.join\s*\(/.test(line);
}

/**
 * Scan source text for disallowed Google Ads mutate endpoint references.
 * @param {string} text
 * @returns {object[]}
 */
function scanSourceTextForMutateReferences(text) {
  const hits = [];
  const lines = String(text || '').split('\n');
  for (let i = 0; i < lines.length; i++) {
    const line = lines[i];
    if (isObfuscatedMutateGuardLine(line)) continue;
    for (const pattern of FORBIDDEN_MUTATE_PATTERNS) {
      if (pattern.test(line)) {
        hits.push({
          lineNumber: i + 1,
          line: line.trim(),
          pattern: pattern.source,
        });
        break;
      }
    }
  }
  return hits;
}

/**
 * Fail closed if Gate 2 runtime sources reference googleAds:mutate.
 * @param {object} [options]
 * @param {string} [options.repoRoot]
 * @param {string[]} [options.relPaths]
 */
function assertGate2SourcesExcludeMutateEndpoints(options = {}) {
  const repoRoot = options.repoRoot || path.join(__dirname, '..', '..');
  const relPaths = options.relPaths || [...DEFAULT_GATE2_MUTATE_SCAN_REL_PATHS];
  const violations = [];

  for (const rel of relPaths) {
    const abs = path.join(repoRoot, rel);
    const content = fs.readFileSync(abs, 'utf8');
    const hits = scanSourceTextForMutateReferences(content);
    for (const hit of hits) {
      violations.push({ file: rel, ...hit });
    }
  }

  if (violations.length) {
    const detail = violations.map((v) => `${v.file}:${v.lineNumber}`).join(', ');
    throw new Error(`Gate 2 sources must not reference googleAds:mutate (${detail})`);
  }

  return { ok: true, scannedFiles: relPaths.length, method: 'node_fs_read' };
}

module.exports = {
  DEFAULT_GATE2_MUTATE_SCAN_REL_PATHS,
  FORBIDDEN_MUTATE_PATTERNS,
  scanSourceTextForMutateReferences,
  assertGate2SourcesExcludeMutateEndpoints,
};