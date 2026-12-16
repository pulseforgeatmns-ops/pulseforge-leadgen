'use strict';
const fs = require('fs'),
  M = require('module'),
  path = require('path');
const source = path.resolve('test/databaseRuntimePostgres.test.js');
const fixture = fs.readFileSync(source, 'utf8'),
  m = new M(source);
m.filename = source;
m.paths = M._nodeModulePaths(path.dirname(source));
const mode = process.argv[2];
// Borrow only the pinned release fixture through its restricted startup checks.
// Extend it in memory, before it reaches unrelated owner maintenance tests.
const assert = require('node:assert/strict');
assert(['A', 'B', 'B199', 'C', 'fault', 'missing'].includes(mode));
assert(fixture.includes("  await t.test('owner maintenance reentry"));
let seedSource = fixture;
if (mode !== 'A') {
  const spec = require('./prepare.cjs');
  const old = fixture.match(
    /CREATE TABLE anchor_email_quarantines[^;]+;\s*INSERT INTO anchor_email_quarantines[^;]+;/,
  )[0];
  seedSource = fixture
    .replace(old, () => JSON.stringify(spec.ddl).slice(1, -1))
    .replace(
      "  for (const ddl of require('../services/anchorEmailRecoveryRetirement').DDL)",
      "  await require('../.." +
        "/prepare.cjs').seed(owner,'" +
        mode +
        "');\n  for (const ddl of require('../services/anchorEmailRecoveryRetirement').DDL)",
    );
}
if (mode !== 'A') assert(seedSource.includes('/prepare.cjs'));
const code =
  seedSource.slice(0, seedSource.indexOf("  await t.test('owner maintenance reentry")) +
  '  await (' +
  probe.toString() +
  ')({owner, runtime, ownerUrl, url, pg, config, loginAcrossRestart, F, ROLE, t},"' +
  mode +
  '");\n});';
m._compile(code, source);
async function probe({ owner, runtime, ownerUrl, url, pg, config, loginAcrossRestart, F, ROLE, t }, mode) {
  const fs = require('fs'),
    assert = require('assert/strict'),
    crypto = require('crypto'),
    { Pool } = require('pg'),
    base = process.cwd() + '/../',
    mx = base + 'C/',
    sha = (b) => crypto.createHash('sha256').update(b).digest('hex');
  const policy = require(mx + 'scripts/database/runtime-policy.cjs'),
    ops = require(mx + 'scripts/database/runtime-operations.cjs');
  const admin = new URL(pg.connectionString);
  assert.equal(admin.hostname, '127.0.0.1');
  admin.pathname = '/runtime_fixture';
  const pool = new Pool({ connectionString: admin.href, max: 2 });
  const c = await pool.connect(),
    report = { mode };
  const read = async (sql) => (await c.query(sql)).rows;
  const snapshot = async (label) => {
    const tables = await read(
      "select relname,relkind,pg_get_userbyid(relowner) owner,relacl::text acl from pg_class where relnamespace='public'::regnamespace order by 1",
    );
    const data = {};
    for (const { relname: n, relkind: k } of tables)
      if (k === 'r' && !n.startsWith('living_workspace_')) {
        data[n] = (
          await read(
            "select count(*)::int n, encode(sha256(convert_to(coalesce(string_agg(to_jsonb(t)::text, chr(10) order by to_jsonb(t)::text),''),'UTF8')),'hex') sha from public.\"" +
              n +
              '" t',
          )
        )[0];
      }
    const functions = await read(
      "select proname, proacl::text, pg_get_userbyid(proowner) owner, md5(prosrc) sig from pg_proc where pronamespace='public'::regnamespace order by 1,4",
    );
    const triggers = await read(
      'select tgname,tgenabled,tgrelid::regclass::text rel from pg_trigger where not tgisinternal order by 3,1',
    );
    const fields = await read(
      "select table_name,column_name,data_type,is_nullable,column_default from information_schema.columns where table_schema='public' order by 1,ordinal_position",
    );
    const grants = await read(
      "select table_name,column_name,grantee,privilege_type from information_schema.column_privileges where table_schema='public' order by 1,2,3,4",
    );
    const db = (
      await read(
        "select current_database() db,oid, current_setting('server_version_num') version from pg_database where datname=current_database()",
      )
    )[0];
    assert.equal(db.version, '180007');
    const keys = await read(
      "select conrelid::regclass::text rel,conname,pg_get_constraintdef(oid) def from pg_constraint where connamespace='public'::regnamespace order by 1,2",
    );
    const roles = await read("select rolname,rolcanlogin from pg_roles where rolname like 'lw_%' order by 1");
    report[label] = {
      keys,
      roles,
      db,
      tables,
      functions,
      triggers,
      fields,
      grants,
      data,
      fingerprint: sha(JSON.stringify(data)),
    };
    console.log(
      label,
      tables.filter((x) => x.relkind === 'r').length,
      report[label].fingerprint,
      Object.keys(data).filter((n) => /mission|audit/.test(n) && data[n].n),
    );
    return report[label];
  };
  try {
    if (mode !== 'A')
      await owner.query(
        "insert into companies(client_id,name) values(10,'Fiction ten'),(1,'Fiction one'); insert into max_reliability_audit(tenant_id,subject_kind,event) values ('10','fixture','baseline'),('1','fixture','baseline')",
      );
    if (['C', 'fault'].includes(mode))
      await owner.query(
        "insert into acquisition_missions(id,tenant_id,client_id,stage,status,objective) values('syntheticA','10',10,'research','paused','synthetic'),('syntheticB','1',1,'research','paused','synthetic')",
      );
    if (['C', 'fault', 'missing'].includes(mode)) await require(base + 'ceremony.cjs').seed(owner, report);
    const before = await snapshot('before');
    assert(!before.tables.some((x) => x.relname.startsWith('living_workspace_')));
    if (mode === 'A') {
      report.preflight = await policy.verifyRuntime(runtime, config).then(
        () => 'ok',
        (e) => e.message,
      );
      console.log('preflight', report.preflight);
      const o = await owner.connect();
      try {
        await o.query('BEGIN');
        await ops.installOperations(o, ROLE, { quarantineOnly: true });
        await o.query('COMMIT');
        report.owner = 'ok';
      } catch (e) {
        await o.query('ROLLBACK');
        report.owner = { code: e.code, message: e.message };
        console.log(report.owner);
      } finally {
        o.release();
      }
      const after = await snapshot('stopped');
      assert.deepEqual(after, before);
      assert.equal(report.owner.code, '42703');
      assert.match(report.owner.message, /decision_hash/);
      assert.deepEqual(
        (await read('select id from anchor_email_quarantines order by id')).map((r) => r.id),
        ['mailbox-hold', 'unknown-hold'],
      );
      return;
    }

    const ctx = {
      c,
      owner,
      runtime,
      policy,
      config,
      report,
      mode,
      before,
      snapshot,
      read,
      sha,
      mx,
      ROLE,
      ops,
      admin,
    };
    if (mode === 'missing') {
      await require(base + 'ambiguity.cjs')(ctx);
    } else if (mode === 'B' || mode === 'B199') {
      await require(base + 'lock.cjs')(ctx);
      await require(base + 'steps.cjs')(ctx);
    } else await require(base + 'matrix.cjs')(ctx);
  } finally {
    c.release();
    await pool.end();
    // The Max probe can also load the application singleton. The shortened
    // fixture may finish before pg's idle timer, so drain it before pg.stop().
    const cached = require.cache[require.resolve('../db')];
    if (cached && !cached.exports.ending) await cached.exports.end();
  }
}
