'use strict';

const path = require('node:path');
const { execFileSync } = require('node:child_process');
const { describe, it } = require('node:test');
const assert = require('node:assert/strict');

const VERIFIER_PATH = path.join(__dirname, '../scripts/verifySpecPennyGads003ProductionWiring.js');

const {
  DEPLOY_FLOOR_SHA,
  RELEASE_BRANCH,
  DEFAULT_PRODUCTION_APP_URL,
  resolveProductionAppBase,
  productionLoginUrl,
  sameSha,
  compareStatusAtOrAfter,
  shaAtOrAfter,
  run,
} = require('../scripts/verifySpecPennyGads003ProductionWiring');

describe('SPEC-PENNY-GADS-003 production wiring verifier module', () => {
  it('parses and loads without duplicate bindings or missing exports', () => {
    execFileSync(process.execPath, ['--check', VERIFIER_PATH], { stdio: 'pipe' });
    assert.equal(typeof run, 'function');
    assert.equal(typeof shaAtOrAfter, 'function');
  });

  it('uses Render production URL and release branch rather than retired Railway defaults', () => {
    const prev = {
      PULSEFORGE_APP_URL: process.env.PULSEFORGE_APP_URL,
      APP_URL: process.env.APP_URL,
      DASHBOARD_URL: process.env.DASHBOARD_URL,
    };
    delete process.env.PULSEFORGE_APP_URL;
    delete process.env.APP_URL;
    delete process.env.DASHBOARD_URL;
    try {
      assert.equal(RELEASE_BRANCH, 'migration/render-current-main');
      assert.equal(resolveProductionAppBase(), DEFAULT_PRODUCTION_APP_URL);
      assert.equal(productionLoginUrl(), `${DEFAULT_PRODUCTION_APP_URL}/login`);
      assert.doesNotMatch(productionLoginUrl(), /railway\.app/);
    } finally {
      for (const [key, value] of Object.entries(prev)) {
        if (value == null) delete process.env[key];
        else process.env[key] = value;
      }
    }
  });
});

describe('SPEC-PENNY-GADS-003 deploy floor comparison', () => {
  it('treats identical and prefix SHAs as the same commit', () => {
    assert.equal(sameSha(DEPLOY_FLOOR_SHA, DEPLOY_FLOOR_SHA), true);
    assert.equal(sameSha(DEPLOY_FLOOR_SHA.slice(0, 7), DEPLOY_FLOOR_SHA), true);
    assert.equal(sameSha(null, DEPLOY_FLOOR_SHA), false);
  });

  it('uses GitHub compare ancestry, not lexicographic SHA order', () => {
    assert.equal(compareStatusAtOrAfter('ahead'), true);
    assert.equal(compareStatusAtOrAfter('identical'), true);
    assert.equal(compareStatusAtOrAfter('behind'), false);
    assert.equal(compareStatusAtOrAfter('diverged'), false);
    const laterMain = 'b8819b40a9f03a8102361f1cd22bd436d8587e81';
    assert.equal(laterMain.slice(0, 7) >= DEPLOY_FLOOR_SHA.slice(0, 7), false);
  });
});
