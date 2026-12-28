'use strict';
const assert = require('node:assert/strict');
const { fixture, target } = require(process.env.PF_Y_FIXTURE);
const { login, activePath, openPath, envelope } = target('./scripts/qualification007y/http.cjs');
const baseline = process.env.PF_Z_MODE === 'baseline';
const tables = ['operator_contexts', 'operator_context_rebuild_events'];

async function setup(t, sessions) {
  const f = await fixture(t);
  await f.start();
  await f.verify('before');
  const requests = [];
  for (let i = 0; i < sessions; i++) {
    const request = await login(f);
    const switched = await request(activePath, { client_id: 10 });
    assert.equal(Number(switched.active_client_id), 10);
    await request('/api/v1/command-deck');
    requests.push(request);
  }
  assert.deepEqual(await history(f), { contexts: [], events: [] });
  const pre = await f.snapshot('loaded');
  assert(tables.every(name => name in pre));
  return { f, requests, pre };
}

async function open(request) {
  const input = envelope(10);
  const result = await request(openPath, input);
  assert(result.sessionId && result.opening.fullText);
  assert.equal(result.context.tenantId, '10');
  assert.equal(result.context.spatialWorkspace.selected.id, input.livingWorkspaceSelection.selectedId);
  // A spatial opening names the selection. Only the attached brief, not
  // the spatial greeting, carries the SPEC-104 reviewed flag.
  return {
    http: 200, selected: result.context.spatialWorkspace.selected.id,
    version: result.operatorContext?.version ?? null,
    briefVersion: result.sessionBrief?.contextVersion ?? null,
    reviewed: result.sessionBrief?.reviewedBeforeArrival === true,
    hasContext: result.operatorContext != null, hasBrief: result.sessionBrief != null,
    openingReviewed: result.reviewedBeforeArrival === true,
  };
}

// Independent connection, committed state only. Compare actual xmin as well
// as version numbers so split transactions cannot pass by sharing a timestamp.
async function history(f) {
  const db = await f.runtime.connect();
  try {
    await db.query('BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY');
    const { rows: contexts } = await db.query(
      'SELECT tenant_id,client_id,id,version,last_rebuild_trigger AS trigger,created_at::text,' +
      'last_rebuild_at::text AS at,xmin::text AS xid,md5(context::text) AS digest,' +
      "context ?| ARRAY['sessionBrief','recommendations','reviewedBeforeArrival'] AS transient " +
      'FROM operator_contexts ORDER BY tenant_id,client_id');
    const { rows: events } = await db.query(
      'SELECT tenant_id,client_id,id,trigger,version,context_version_before AS prior,' +
      'rebuilt_at::text AS at,xmin::text AS xid FROM operator_context_rebuild_events ORDER BY tenant_id,client_id,version,id');
    return { contexts, events };
  } finally {
    try { await db.query('ROLLBACK'); } finally { db.release(); }
  }
}

function initial(state) {
  assert.equal(state.contexts.length, 1);
  const [row] = state.contexts;
  assert.deepEqual([row.tenant_id, row.client_id, row.version, row.trigger, row.transient],
    ['10', 10, 1, 'initial_build', false]);
  for (const event of state.events) {
    assert.deepEqual([event.tenant_id, event.client_id, event.version, event.prior, event.trigger],
      ['10', 10, 1, null, 'initial_build']);
  }
}

function complete(state) {
  initial(state);
  assert.equal(state.events.length, 1, 'Z-01 expected exactly one committed initial event');
  assert.equal(state.events[0].xid, state.contexts[0].xid);
  assert.equal(state.events[0].at, state.contexts[0].at);
}

function attached(response) {
  assert.deepEqual([response.version, response.briefVersion, response.reviewed], [1, 1, true]);
}

async function finish(f, pre, interruptedTable) {
  await f.verify('after');
  await f.stop();
  const post = await f.snapshot('stopped', pre);
  assert.deepEqual(Object.keys(post), Object.keys(pre));
  const changed = Object.keys(post).filter(k => JSON.stringify(post[k]) !== JSON.stringify(pre[k]));
  const trace = f.readTrace();
  const errors = trace.filter(q => q.sqlstate).map(error => {
    // Query numbers start over after application restart.
    const index = trace.indexOf(error);
    const sql = trace.slice(0, index).findLast(q => q.digest === error.hash && q.seq === error.seq);
    assert(sql, 'missing raw query for ' + error.sqlstate);
    return { ...error, targets: sql.writes };
  });
  const writes = trace.filter(q => q.command && ['INSERT','UPDATE','DELETE','MERGE','COPY'].includes(q.command));
  f.save('audit', { changed, errors, writes, statements: trace.filter(q => q.digest).length });
  assert(changed.every(name => tables.includes(name)), 'unrelated content or xmin changed: ' + changed.join(','));
  for (const [name, table] of Object.entries(post)) {
    if (/outbound|email_events|provider_events|touchpoints/.test(name)) assert.equal(table.rows, 0, name);
  }
  assert(trace.some(q => q.digest));
  const pending = new Set();
  let interruptions = 0;
  for (const row of trace) {
    if (row.digest) {
      if (row.seq === 1 && pending.size && interruptedTable) {
        assert.equal(pending.size, 1);
        const statement = trace.find(q => q.digest && pending.has(q.seq));
        assert.deepEqual(statement.writes, [interruptedTable]);
        assert.equal(statement.route, 'POST /api/v1/max/workspace/open');
        interruptions++;
        pending.clear();
      }
      assert(!pending.has(row.seq), 'unmatched SQL before restart');
      pending.add(row.seq);
    }
    if (row.command || row.sqlstate) pending.delete(row.seq);
  }
  assert.deepEqual([...pending], [], 'unmatched SQL');
  assert.equal(interruptions, interruptedTable ? 1 : 0);
  assert.deepEqual(trace.filter(q => q.ddl), []);
  return errors;
}

module.exports = { setup, open, history, initial, complete, attached, finish, baseline };
