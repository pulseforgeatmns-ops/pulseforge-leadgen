'use strict';
const fs = require('fs'),
  assert = require('assert/strict'),
  { spawn } = require('child_process'),
  { once } = require('events');
module.exports = async (z) => {
  const { c, owner, runtime, config, report, mode, before, snapshot, read, ROLE, ops, admin } = z;
  report.cells = [];
  let cookie, at;
  const op = 'public.pf_runtime_lock_quarantine(text)';
  async function test(state, d, reason = null, auth = '') {
    const root = __dirname + '/' + d;
    const src = fs.readFileSync(root + '/test/databaseRuntimePostgres.test.js', 'utf8');
    const start = new Function(
      'root',
      'spawn',
      'once',
      'assert',
      'require',
      src.slice(src.indexOf('async function start('), src.indexOf('async function loginAcrossRestart(')) +
        ';return start',
    )(root, spawn, once, assert, require);
    const policy = require(root + '/scripts/database/runtime-policy.cjs');
    const why = await policy.verifyRuntime(runtime, config).then(
      () => null,
      (e) => e.message,
    );
    console.log(state, d, why || 'allowed');
    assert.equal(why, reason);
    const row = { state, d, why };
    report.cells.push(row);
    if (reason) {
      await assert.rejects(start(config), /database runtime policy failed/);
      row.refused = true;
      return;
    }
    const app = await start(config);
    try {
      assert.equal((await app.request('/healthz')).status, 200);
      row.healthy = true;
      if (at) {
        row.elapsedMs = Date.now() - at;
        at = null;
      }
      if (auth === 'login') {
        const r = await app.request(
          '/login',
          { 'content-type': 'application/x-www-form-urlencoded' },
          new URLSearchParams({
            email: 'runtime@example.test',
            password: config.SESSION_SECRET,
            remember: 'on',
          }).toString(),
        );
        assert.equal(r.status, 302);
        cookie = r.headers['set-cookie'][0].split(';')[0];
      }
      if (auth) {
        const me = await app.request('/api/me', { cookie });
        assert.equal(me.status, 200);
        assert.equal(JSON.parse(me.text).user.id, 73);
        row.session = true;
      }
    } finally {
      await app.stop();
    }
  }
  const missing = 'Missing required runtime operations',
    priv = 'Runtime login missing, mismatched or privileged',
    bad = 'Untrusted runtime operation: pf_runtime_lock_quarantine(text)';
  await test('before', 'R');
  at = Date.now();
  const db = await owner.connect();
  try {
    await db.query('BEGIN');
    await ops.installOperations(db, ROLE, { quarantineOnly: true });
    await assert.rejects(db.query('SELECT 1/0'), { code: '22012' });
    await db.query('ROLLBACK');
  } finally {
    db.release();
  }
  assert.deepEqual(await read("select to_regprocedure('" + op + "') as op"), [{ op: null }]);
  assert.deepEqual(await snapshot('failedLock'), before);
  await test('rolled-back', 'R');
  for (const d of ['X', 'F', 'C']) await test('before', d, missing);
  if (mode === 'fault') {
    for (const [label, sql] of [
      [
        'definition',
        'CREATE OR REPLACE FUNCTION ' +
          op +
          " RETURNS boolean LANGUAGE sql SECURITY DEFINER SET search_path=pg_catalog, pg_temp AS 'SELECT false'",
      ],
      ['owner', 'ALTER FUNCTION ' + op + ' OWNER TO postgres'],
      ['acl', 'GRANT EXECUTE ON FUNCTION ' + op + ' TO PUBLIC'],
      ['path', 'ALTER FUNCTION ' + op + ' SET search_path=pg_catalog'],
    ]) {
      const o = await owner.connect();
      try {
        await o.query('BEGIN');
        await ops.installOperations(o, ROLE, { quarantineOnly: true });
        await o.query('COMMIT');
      } finally {
        o.release();
      }
      await c.query(sql);
      for (const d of ['F', 'C']) await test(label, d, bad);
      await c.query('DROP FUNCTION ' + op);
    }
  }
  await test('drain', 'R');
  const pre = await snapshot('drained');
  at = Date.now();
  await require('./lock.cjs')({ ...z, before: pre });
  // discard ACK as a build-selection signal; independently inspect committed catalog
  const verified = await ops.inspectOperations(runtime, ROLE);
  assert.equal(verified.missing.length, 0);
  report.committed = (
    await runtime.query(
      'select prosrc,proconfig,proacl::text,pg_get_userbyid(proowner) actor from pg_proc where oid=$1::regprocedure',
      [op],
    )
  ).rows;
  await test('lock', 'F', null, 'login');
  await test('restart', 'F', null, 'check');
  await test('lock', 'C', null, 'check');
  await test('lock', 'X');
  await test('lock', 'R', priv);
  const preUpgrade = await snapshot('preUpgrade');
  require('./preserve.cjs')(pre, preUpgrade, false, ['session', 'users']);
  await require('./steps.cjs')({ ...z, before: preUpgrade });
  await test('protected', 'R', priv);
  for (const d of ['X', 'F', 'C']) await test('protected', d, null, 'check');
  await require('./ceremony.cjs').run(c, admin.href, report);
  const prior = await snapshot('prior');
  require('./preserve.cjs')(preUpgrade, prior, true, ['session']);
  if (mode === 'C') {
    const saved = config.PF_DB_RUNTIME_ROLE;
    delete config.PF_DB_RUNTIME_ROLE;
    at = Date.now();
    try {
      await test('bad-binding', 'C', 'Expected only the dedicated application database credential');
    } finally {
      config.PF_DB_RUNTIME_ROLE = saved;
    }
    assert.deepEqual(await report.recheck(), report.history);
  }
  if (mode === 'fault') {
    at = Date.now();
    await c.query(
      "CREATE FUNCTION public.fixture_extra() RETURNS boolean LANGUAGE sql SECURITY DEFINER AS 'SELECT false'; REVOKE ALL ON FUNCTION public.fixture_extra() FROM PUBLIC; GRANT EXECUTE ON FUNCTION public.fixture_extra() TO pulseforge_runtime",
    );
    for (const d of ['C', 'F']) await test('unexpected', d, priv);
    await c.query('DROP FUNCTION public.fixture_extra()');
  }
  for (const d of ['F', 'C']) {
    await test('return', d, null, 'check');
    assert.deepEqual(await report.recheck(), report.history);
    await assert.rejects(runtime.query('select * from living_workspace_email_drafts limit 0'), {
      code: '42501',
    });
    const r = await runtime.connect();
    try {
      await r.query('begin');
      const hash = require('./prepare.cjs').rows[0].decision_hash;
      assert.equal((await r.query('select pf_runtime_lock_quarantine($1) ok', [hash])).rows[0].ok, true);
      const check = () =>
        owner.query('select id from anchor_email_quarantines where decision_hash=$1 for update nowait', [
          hash,
        ]);
      await assert.rejects(check(), { code: '55P03' });
      await r.query('commit');
      assert.equal((await check()).rowCount, 1);
    } finally {
      r.release();
    }
    const s = await snapshot('return' + d);
    for (const k of Object.keys(prior))
      if (!['data', 'fingerprint'].includes(k)) assert.deepEqual(s[k], prior[k]);
    const changed = Object.keys(s.data).filter((t) => s.data[t].sha !== prior.data[t].sha);
    console.log('changed', d, changed);
    assert(changed.every((t) => ['session', 'users'].includes(t)));
  }
  for (const stage of ['before', 'lock', 'protected']) {
    const cells = report.cells.filter((v) => v.state === stage);
    assert.equal(cells.length, 4);
    for (const build of ['R', 'X', 'F', 'C']) {
      const actual = cells.find((v) => v.d === build);
      assert((stage === 'before') === (build === 'R') ? actual.healthy : actual.refused);
    }
  }
  console.log(
    'PASS',
    mode,
    JSON.stringify({
      cells: report.cells.map(({ state, d, why }) => [state, d, why]),
      interruption: report.injected?.state,
      tx: report.tx,
      matched: report.audit,
      rollback: report.refusals.map((r) => r[1]),
    }),
  );
};
