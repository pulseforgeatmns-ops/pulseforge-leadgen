'use strict';
const assert = require('node:assert/strict');
const { setImmediate: yieldTurn } = require('node:timers/promises');

async function waitFor(f, label, predicate) {
  const until = Date.now() + 15000;
  let rows;
  do {
    ({ rows } = await f.runtime.query(
      "SELECT pid, pg_blocking_pids(pid) AS blockers, wait_event_type AS kind, wait_event AS wait, " +
      "backend_xid::text AS xid, state, query ~* 'INSERT[[:space:]]+INTO[[:space:]]+operator_context_rebuild_events' AS event_insert " +
      "FROM pg_stat_activity WHERE datname=current_database() AND usename=current_user AND pid<>pg_backend_pid() ORDER BY pid"));
    if (predicate(rows)) {
      f.save(label, rows);
      return rows;
    }
    await yieldTurn();
  } while (Date.now() < until);
  f.save(label + '-timeout', rows);
  assert.fail('no observed ' + label);
}

async function blocked(f, gate, n, label, check = () => true) {
  const { rows: [{ pid }] } = await gate.query('SELECT pg_backend_pid() AS pid');
  return waitFor(f, label, rows => {
    const group = rows.filter(r => r.kind === 'Lock' && r.blockers.includes(pid));
    const other = rows.filter(r => r.kind === 'Lock' && !group.includes(r) &&
      group.some(first => r.blockers.includes(first.pid)));
    return group.length > 0 && group.length + other.length === n && check(group[0]);
  });
}

module.exports = { waitFor, blocked };
