'use strict';

const { test } = require('node:test');
const assert = require('node:assert/strict');
const { fixture, target } = require(process.env.PF_Y_FIXTURE);
const { resolveMaxPromptContext: resolve } = target('./packages/max/workspace/TenantContextResolver');
const { loadTenantKnowledge } = target('./services/tenantWorkspace');
const { login, add, seed, counts, readAll, envelope, openPath, askPath, activePath, contextPath } = require('./http.cjs');

test('invalid or unavailable summaries cannot claim either presence or confirmed emptiness', () => {
  for (const knowledge of [null, false, {}, 2, '2', Object.create({ count: 4 }),
    ...[NaN, Infinity, -Infinity, -1, 1.1, Number.MAX_SAFE_INTEGER + 1, '0', '3', null, undefined, true, []]
      .map(count => ({ count }))]) {
    const result = resolve({ tenantId: '10', knowledge });
    assert.equal(result.knowledge, null);
    assert.equal(result.reasoning.knowledgeCount, null);
  }
  assert.deepEqual(resolve({ tenantId: '10', knowledge: { count: 2, body: 'discard' } }).knowledge, { count: 2 });
  assert.equal(resolve({ knowledge: { count: 1 } }).error, 'no_active_client');
  assert.equal(resolve({ tenantId: '10', user: { role: 'client' }, knowledge: { count: 1 } }).error, 'no_workspace');
});

function compare(result, count) {
  const status = count === null ? 'Unavailable' : count ? 'Present' : 'Empty';
  for (const [path, value] of Object.entries(result.summaries)) assert.deepEqual(value, { status, count }, path);
  for (const [key, value] of Object.entries(result.reasoning)) assert.equal(value, count, key);
  for (const value of result.representations) assert.deepEqual(value, count === 0 ? [] : count === null ? null : { count });
}

async function unchanged(f, label, run) {
  const before = await f.snapshot(label + '-before');
  assert.equal(Object.keys(before).length, 220);
  assert(before.knowledge_nodes);
  const result = await run();
  assert.deepEqual(await f.snapshot(label + '-after', before), before, label + ' content/xmin');
  return result;
}

// Use two real, confined read-only transactions. The second role already
// exists in S and has no graph rights. Its connection never enters Express.
async function unavailable(f, code) {
  const { Client } = target('pg');
  const url = new URL(f.runtime.options.connectionString);
  assert.equal(url.hostname, '127.0.0.1');
  assert.equal(url.pathname, '/runtime_fixture');
  assert.equal(url.username, 'pulseforge_runtime');
  if (code === '42501') url.username = 'lw_challenge_runtime';
  const client = new Client({ connectionString: url.href });
  await client.connect();
  try {
    await client.query('BEGIN READ ONLY');
    const { rows: [row] } = await client.query("SELECT current_user AS role, has_table_privilege('knowledge_nodes','SELECT') AS allowed");
    assert.equal(row.role, url.username);
    assert.equal(row.allowed, code !== '42501');
    if (code === '42P01') await client.query('SET LOCAL search_path TO pg_catalog');
    const attempted = [];
    const reader = { query: async (sql, params) => {
      try { return await client.query(sql, params); }
      catch (error) { attempted.push([error.code, sql, params]); throw error; }
    } };
    const knowledge = await loadTenantKnowledge('10', reader);
    assert.deepEqual(attempted, [[code, 'SELECT COUNT(*)::int AS count FROM knowledge_nodes WHERE tenant_id = $1', ['10']]]);
    assert.deepEqual(knowledge, { status: 'Unavailable', count: null });
    assert.equal(resolve({ tenantId: '10', knowledge }).reasoning.knowledgeCount, null);
    return { ...row, sqlstate: code, knowledge };
  } finally {
    try { await client.query('ROLLBACK'); } finally { await client.end(); }
  }
}

test('authenticated tenant knowledge throughout the prepared application', async t => {
  const f = await fixture(t);
  await f.db.query(`INSERT INTO clients(id,name,slug,active,operator_switchable)
    VALUES (110,'Synthetic foreign','synthetic-foreign',true,false)`);
  await seed(f.db);
  await f.start();
  await f.verify('before');
  const request = await login(f);
  const limited = await login(f, true);
  const evidence = [];
  async function visit(actor, id, expected, label) {
    const sql = await counts(f.db);
    assert.deepEqual(sql, { 1: 0, 10: id === 10 ? expected : 2, 110: 1, 'tenant:10': 1 });
    assert.equal(sql[id], expected);
    const responses = await unchanged(f, label, () => readAll(actor, id));
    evidence.push({ label, id, sql, ...responses });
    f.save('visits', evidence);
    compare(responses, expected);
  }

  // Warm existing first-read initialization outside the physical read checks.
  await request('/api/v1/command-deck');
  await request(activePath, { client_id: 10 });
  await request('/api/v1/command-deck');
  const other = await login(f);
  await t.test('both visit orders, overlapping node IDs and browser overrides', async () => {
    for (const [actor, order] of [[request, [1, 10, 1]], [other, [10, 1, 10]]]) {
      for (const id of order) await visit(actor, id, id === 10 ? 2 : 0, 'visit-' + evidence.length);
    }
  });
  await t.test('foreign tenant inspection, activation and Max envelopes refused', async () => {
    await unchanged(f, 'scope', async () => {
      await limited('/api/clients/10/workspace', undefined, 403);
      await limited('/api/clients/110/workspace', undefined, 403);
      const foreign = await other('/api/clients/110/workspace');
      assert.deepEqual(foreign.status.knowledge, { status: 'Present', count: (await counts(f.db))[110] });
      assert.equal((await other(contextPath)).reasoning.knowledgeCount, 2);
      await limited(activePath, { client_id: 10 }, 403);
      await limited(contextPath, undefined, 403);
      await limited(openPath, envelope(10), 403);
      await limited(askPath, { question: 'Summarize the selected record.', context: envelope(10) }, 403);
      const prior = await other(openPath, envelope(10));
      await other(activePath, { client_id: 1 });
      await other(askPath, { sessionId: prior.sessionId, question: 'Summarize the selected record.', context: envelope(1) }, 403);
      assert.equal((await other(contextPath)).reasoning.knowledgeCount, 0);
      await other(activePath, { client_id: 10 });
    });
  });
  await t.test('owner add and remove update the same conversation and the next fresh resolution', async () => {
    const context = envelope(10);
    const { sessionId } = await other(openPath, context);
    assert(sessionId);
    await add(f.db, 10, 'third');
    await unchanged(f, 'third', async () => {
      const turn = await other(askPath, { sessionId, question: 'Switch to Focus.' });
      assert.equal(turn.sessionId, sessionId);
      assert.equal(turn.context.tenantWorkspace.knowledge.count, 3);
      assert(!turn.uiAction, 'session history does not authorize navigation');
    });
    await visit(other, 10, 3, 'added');
    const deleted = await f.db.query("DELETE FROM knowledge_nodes WHERE tenant_id='10' AND id='third'");
    assert.equal(deleted.rowCount, 1);
    await unchanged(f, 'removed-turn', async () => {
      const result = await other(askPath, { sessionId, context, question: 'Summarize the selected record.' });
      assert.equal(result.sessionId, sessionId);
      assert.equal(result.context.tenantWorkspace.knowledge.count, 2);
    });
    await visit(other, 10, 2, 'removed');
  });
  await t.test('missing relation and denied SELECT keep counts unavailable', async () => {
    const negative = [];
    for (const code of ['42P01', '42501']) negative.push(await unavailable(f, code));
    f.save('negative', negative);
  });

  await f.verify('before-restart');
  await f.stop();
  await f.start();
  await f.verify('after-restart');
  await t.test('restart retains authenticated scope and resolves counts afresh', async () => {
    assert.equal((await other(contextPath)).reasoning.knowledgeCount, 2);
    assert.equal((await request(contextPath)).reasoning.knowledgeCount, 0);
    await visit(other, 10, 2, 'restart-ten');
    await visit(request, 1, 0, 'restart-one');
  });

  // Only cancel our own role's exact graph SELECT while blocked on this
  // disposable owner transaction. No change to PGOPTIONS, timeouts or ACLs.
  await t.test('authenticated cancellation reports unavailable and recovers after rollback', async () => {
    const before = await f.snapshot('lock-before');
    const lock = await f.db.connect();
    let pending, cancelled = 0;
    try {
      await lock.query('BEGIN');
      await lock.query('LOCK TABLE knowledge_nodes IN ACCESS EXCLUSIVE MODE NOWAIT');
      const { rows: [{ pid }] } = await lock.query('SELECT pg_backend_pid() AS pid');
      let done = false;
      pending = readAll(other, 10).then(result => ({ result }), error => ({ error }))
        .finally(() => { done = true; });
      const until = Date.now() + 15000;
      while (!done && Date.now() < until && cancelled < 8) {
        const { rows } = await f.runtime.query(`SELECT pg_cancel_backend(pid) AS cancelled
          FROM pg_stat_activity WHERE datname=current_database() AND usename=current_user
          AND state='active' AND wait_event_type='Lock' AND $1=ANY(pg_blocking_pids(pid))
          AND query=$2`, [pid, 'SELECT COUNT(*)::int AS count FROM knowledge_nodes WHERE tenant_id = $1']);
        if (rows.length) {
          assert.deepEqual(rows, [{ cancelled: true }]);
          cancelled++;
        }
      }
    } finally {
      try { await lock.query('ROLLBACK'); } finally { lock.release(); }
    }
    const { result: blocked, error } = await pending;
    if (error) throw error;
    assert.equal(cancelled, 8);
    f.save('blocked', blocked);
    compare(blocked, null);
    assert.deepEqual(await f.snapshot('lock-after', before), before);
    await visit(other, 10, 2, 'restored');
  });
  await f.verify('final');
  await f.stop();
  const trace = f.readTrace();
  const failures = trace.filter(q => q.sqlstate);
  assert.equal(failures.filter(q => q.sqlstate === '57014' && q.tables[0] === 'knowledge_nodes').length, 8);
  const optional = ['content_outcomes', 'cie_business_blueprints', 'campaigns', 'operator_contexts',
    'content_recommendations', 'sketch_sites'];
  assert.deepEqual(failures.filter(q => !(q.sqlstate === '42P01' && optional.includes(q.tables[0]))
    && !(q.sqlstate === '42703' && q.tables[0] === 'pending_comments' && q.object === 'column "status"')
    && !(q.sqlstate === '57014' && q.tables[0] === 'knowledge_nodes')), []);
  assert.deepEqual(trace.filter(q => q.ddl), []);
  const writes = trace.filter(q => ['INSERT','UPDATE','DELETE'].includes(q.command) && q.affected && q.targets[0] !== 'session');
  f.save('writes', writes);
  const allowed = new Set(['startup clients', 'POST /login users', 'GET /api/v1/command-deck discovery_profiles',
    'GET /api/v1/command-deck command_deck_domain_priority']);
  assert.deepEqual(writes.filter(q => !allowed.has(q.route + ' ' + q.targets.join())), []);
});
