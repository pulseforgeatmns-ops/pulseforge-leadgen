'use strict';

/**
 * SPEC-PENNY-GADS-005 — Production verifier portability (no rg on PATH).
 */

const { describe, it, beforeEach, afterEach } = require('node:test');
const assert = require('node:assert/strict');
const path = require('node:path');
const childProcess = require('node:child_process');

const REPO_ROOT = path.join(__dirname, '..', '..', '..');

const {
  assertGate2SourcesExcludeMutateEndpoints,
  scanSourceTextForMutateReferences,
} = require('../gate2SourceSafety');
const {
  assertNoMutateInGate2Code,
} = require('../../../scripts/verifySpecPennyGads005Gate2Production');

describe('SPEC-PENNY-GADS-005 — production portability', () => {
  let savedPath;

  beforeEach(() => {
    savedPath = process.env.PATH;
    process.env.PATH = '';
  });

  afterEach(() => {
    process.env.PATH = savedPath;
  });

  it('mutate guard uses fs reads only when PATH has no rg', () => {
    const result = assertGate2SourcesExcludeMutateEndpoints({ repoRoot: REPO_ROOT });
    assert.equal(result.scannedFiles, 3);
    assert.equal(result.method, 'node_fs_read');
  });

  it('production verifier preflight assertNoMutateInGate2Code does not spawn rg', () => {
    const original = childProcess.execFileSync;
    childProcess.execFileSync = (...args) => {
      const cmd = args[0];
      if (cmd === 'rg' || cmd === 'grep' || cmd === 'git') {
        throw new Error(`unexpected CLI spawn: ${cmd}`);
      }
      return original.apply(childProcess, args);
    };
    try {
      const result = assertNoMutateInGate2Code();
      assert.equal(result.ok, true);
    } finally {
      childProcess.execFileSync = original;
    }
  });

  it('detects forbidden mutate references in synthetic source', () => {
    const hits = scanSourceTextForMutateReferences(`
      const url = 'https://googleads.googleapis.com/v1/customers/1/googleAds:mutate';
    `);
    assert.equal(hits.length, 1);
    assert.equal(hits[0].lineNumber, 2);
  });

  it('allows split-string obfuscation used only for documentation guards', () => {
    const hits = scanSourceTextForMutateReferences(
      "const x = ['googleAds', ':mutate'].join('');\n"
    );
    assert.equal(hits.length, 0);
  });
});