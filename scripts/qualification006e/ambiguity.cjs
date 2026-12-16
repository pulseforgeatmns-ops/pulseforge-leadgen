'use strict';
module.exports = async ({ owner, ops, ROLE, runtime, config, report, snapshot, read, before }) => {
  const assert = require('node:assert/strict');
  assert.equal(report.crm[2], 'missing_email_provenance');
  const actor = await owner.connect();
  try {
    await actor.query('BEGIN');
    await ops.installOperations(actor, ROLE, { quarantineOnly: true });
    // Inject a lost acknowledgement to the selector, after the server committed.
    await assert.rejects(
      actor.query('COMMIT').then(() => {
        throw Error('ACK_UNAVAILABLE');
      }),
      /ACK_UNAVAILABLE/,
    );
  } finally {
    actor.release(true);
  }
  const fresh = await runtime.connect();
  try {
    const result = await ops.inspectOperations(fresh, ROLE);
    assert.deepEqual(result.missing, []);
    report.choice = 'F';
    await require('./F/scripts/database/runtime-policy.cjs').verifyRuntime(runtime, config);
    await assert.rejects(
      require('./R/scripts/database/runtime-policy.cjs').verifyRuntime(runtime, config),
      /privileged/,
    );
  } finally {
    fresh.release();
  }
  const post = await snapshot('committed');
  assert.deepEqual(post.data, before.data);
  const root = __dirname + '/F',
    src = require('fs').readFileSync(root + '/test/databaseRuntimePostgres.test.js', 'utf8');
  const login = new Function(
    'root',
    'spawn',
    'once',
    'assert',
    'require',
    'fixturePassword',
    src.slice(src.indexOf('async function start('), src.indexOf('async function objectiveChecks(')) +
      ';return loginAcrossRestart',
  )(root, require('child_process').spawn, require('events').once, assert, require, config.SESSION_SECRET);
  await login(config);
  report.ambiguousRestart = true;
};
