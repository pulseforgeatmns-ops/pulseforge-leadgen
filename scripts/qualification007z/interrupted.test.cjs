'use strict';
const { test } = require('node:test');
const assert = require('node:assert/strict');
const { setup, open, history, initial, complete, attached, finish, baseline } = require('./probe.cjs');

test('Z-02 | rejected history cannot leave a reusable committed context', async t => {
  const { f, requests: [request], pre } = await setup(t, 1);
  // Only this fresh disposable owner fixture has the fault constraint.
  await f.db.query('ALTER TABLE operator_context_rebuild_events ADD CONSTRAINT z_reject_initial ' +
    "CHECK (tenant_id <> '10' OR client_id <> 10)");
  let failed, first;
  try {
    first = await open(request);
    failed = await history(f);
    f.save('first', { first, failed });
  } finally {
    await f.db.query('ALTER TABLE operator_context_rebuild_events DROP CONSTRAINT z_reject_initial');
  }
  const second = await open(request);
  const retry = await history(f);
  const stable = await f.snapshot('after-second-open');
  await f.verify('before-stop');
  await f.stop();
  await f.start();
  await f.verify('after-restart');
  const third = await open(request);
  const restarted = await history(f);
  f.save('recovery', { second, retry, third, restarted });
  const after = await f.snapshot('after-restart', stable);
  const errors = await finish(f, pre);
  assert.deepEqual(errors.filter(q => q.sqlstate === '23514').map(q => [q.route, q.targets]),
    [['POST /api/v1/max/workspace/open', ['operator_context_rebuild_events']]]);
  assert.deepEqual([first.hasContext, first.hasBrief, first.reviewed, first.openingReviewed],
    [false, false, false, false]);
  attached(second);
  attached(third);
  assert.deepEqual(restarted, retry);
  assert.deepEqual(after, stable);
  if (baseline) {
    initial(failed);
    assert.deepEqual(failed.events, []);
    assert.deepEqual(retry, failed);
    f.save('reproduced', { defect: 'Z-02', sqlstate: '23514', reusedAfterRestart: true });
  }
  assert.deepEqual(failed, { contexts: [], events: [] }, 'Z-02 expected atomic rollback on event refusal');
  complete(retry);
});
