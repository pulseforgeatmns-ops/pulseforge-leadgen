'use strict';
const { test } = require('node:test');
const assert = require('node:assert/strict');
const { setImmediate: yieldTurn } = require('node:timers/promises');
const { setup, open, history, initial, complete, attached, finish, baseline } = require('./probe.cjs');

async function contention(f, blocker) {
  const until = Date.now() + 15000;
  let waits = [];
  do {
    const { rows } = await f.runtime.query(
      "SELECT pid, pg_blocking_pids(pid) AS blockers, wait_event AS wait, " +
      "query ~* 'INSERT[[:space:]]+INTO[[:space:]]+operator_contexts[[:space:]]*[(]' AS inserting, " +
      "EXISTS (SELECT FROM pg_locks l WHERE l.pid=a.pid AND l.relation='operator_contexts'::regclass " +
      "AND NOT l.granted AND l.mode='RowExclusiveLock') AS context_lock " +
      "FROM pg_stat_activity a WHERE datname=current_database() AND usename=current_user " +
      "AND state='active' AND wait_event_type='Lock' ORDER BY pid");
    waits = rows;
    const writers = rows.filter(r => r.inserting && r.context_lock && r.blockers.includes(blocker));
    // Frozen Y must really have two independent INSERTs waiting. A repaired
    // implementation can instead make the second backend wait on the first.
    const second = !baseline && writers.length === 1 && rows.some(r =>
      r.pid !== writers[0].pid && r.blockers.includes(writers[0].pid));
    if (writers.length === 2 || second) {
      assert.equal(new Set(rows.map(r => r.pid)).size, 2);
      f.save('contention', { blocker, waits, writers: writers.length });
      return;
    }
    await yieldTurn();
  } while (Date.now() < until);
  f.save('contention-timeout', { blocker, waits });
  assert.fail('two PostgreSQL waiters were not established');
}

test('Z-01 | simultaneous authenticated first opens commit one initial build', async t => {
  const { f, requests, pre } = await setup(t, 2);
  const accounts = await f.db.query('SELECT count(DISTINCT sid)::int AS n FROM "session"');
  assert(accounts.rows[0].n >= 2);
  const gate = await f.db.connect();
  let calls, barrierFailure;
  try {
    await gate.query('BEGIN');
    await gate.query('LOCK TABLE operator_contexts IN SHARE MODE NOWAIT');
    const { rows: [{ pid }] } = await gate.query('SELECT pg_backend_pid() AS pid');
    calls = Promise.allSettled(requests.map(open));
    await contention(f, pid);
    assert.deepEqual(await history(f), { contexts: [], events: [] });
  } catch (err) {
    barrierFailure = err;
  } finally {
    try { await gate.query('ROLLBACK'); } finally { gate.release(); }
  }
  const results = await calls;
  if (barrierFailure) throw barrierFailure;
  const openings = results.map(r => {
    if (r.status === 'rejected') throw r.reason;
    return r.value;
  });
  const committed = await history(f);
  f.save('race', { openings, committed });
  const errors = await finish(f, pre);
  assert.deepEqual(errors.filter(q => [...q.tables, ...q.targets].some(table => table.startsWith('operator_context'))), []);
  openings.forEach(attached);
  initial(committed);
  if (baseline) {
    assert.equal(committed.events.length, 2, 'frozen Y signature changed');
    assert.equal(new Set(committed.events.map(e => e.id)).size, 2);
    f.save('reproduced', { defect: 'Z-01', duplicateInitialEvents: 2 });
  }
  complete(committed);
});
