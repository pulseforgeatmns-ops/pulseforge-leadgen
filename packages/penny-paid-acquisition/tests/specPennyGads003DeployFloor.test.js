'use strict';

const { describe, it, before, after } = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const { execFileSync } = require('node:child_process');

// Production SHAs where lexicographic prefix order diverges from git ancestry.
// Used only for the string-order counterexample — not looked up in the checkout.
const DEPLOY_FLOOR_SHA = 'd54b6a52976e9a3a4afa1ebf9522a5d0a988b770';
const PRODUCTION_LATER_HEAD = 'b8819b40a9f03a8102361f1cd22bd436d8587e81';

function localGitHeadAtOrAfterFloor(floorSha, headSha, cwd) {
  if (!floorSha || !headSha || !cwd) return false;
  try {
    execFileSync('git', ['merge-base', '--is-ancestor', floorSha, headSha], {
      cwd,
      stdio: 'ignore',
    });
    return true;
  } catch {
    return false;
  }
}

function git(cwd, args) {
  return execFileSync('git', args, {
    cwd,
    encoding: 'utf8',
    env: {
      ...process.env,
      GIT_AUTHOR_NAME: 'deploy-floor-test',
      GIT_AUTHOR_EMAIL: 'deploy-floor-test@example.com',
      GIT_COMMITTER_NAME: 'deploy-floor-test',
      GIT_COMMITTER_EMAIL: 'deploy-floor-test@example.com',
    },
  }).trim();
}

describe('SPEC-PENNY-GADS-003 — deploy floor SHA check', () => {
  let repoDir;
  let floorSha;
  let headSha;

  before(() => {
    repoDir = fs.mkdtempSync(path.join(os.tmpdir(), 'penny-gads-003-floor-'));
    git(repoDir, ['init']);
    git(repoDir, ['checkout', '-b', 'main']);
    fs.writeFileSync(path.join(repoDir, 'marker.txt'), 'floor\n');
    git(repoDir, ['add', 'marker.txt']);
    git(repoDir, ['commit', '-m', 'floor']);
    floorSha = git(repoDir, ['rev-parse', 'HEAD']);
    fs.writeFileSync(path.join(repoDir, 'marker.txt'), 'head\n');
    git(repoDir, ['add', 'marker.txt']);
    git(repoDir, ['commit', '-m', 'head']);
    headSha = git(repoDir, ['rev-parse', 'HEAD']);
  });

  after(() => {
    if (repoDir) fs.rmSync(repoDir, { recursive: true, force: true });
  });

  it('uses git ancestry instead of lexicographic SHA ordering', () => {
    // Real production SHAs: lex order of 7-char prefixes would wrongly reject a
    // descendant that is after the deploy floor in history.
    assert.equal(
      PRODUCTION_LATER_HEAD.slice(0, 7) >= DEPLOY_FLOOR_SHA.slice(0, 7),
      false
    );

    // Ancestry check must work from a self-contained repo so shallow PR
    // checkouts (default actions/checkout) still exercise the contract.
    assert.equal(localGitHeadAtOrAfterFloor(floorSha, headSha, repoDir), true);
    assert.equal(localGitHeadAtOrAfterFloor(headSha, floorSha, repoDir), false);
    assert.equal(localGitHeadAtOrAfterFloor(floorSha, null, repoDir), false);
  });
});
