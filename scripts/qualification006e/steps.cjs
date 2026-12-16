'use strict';
module.exports = async ({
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
}) => {
  const fs = require('fs'),
    assert = require('node:assert/strict');
  const hashes = [
    '66f653662e21ecabafea0ded4cc9fe1d65486002519c5196b9fa42256e53fb6d',
    '5d76e9b4d3e5b984646316248f11755ec47a600d43f84fd11215fa5ea772af20',
    '2268cc71cde872e73963497ba55d76971106d3bf2127df9c2cfc21fffbe7eefb',
    '2377f042383f8b9bfacdf967e92b20f23c6f28f7743a027da3a2f759195751c0',
  ];
  const fixture = fs.readFileSync(mx + 'test/databaseRuntimePostgres.test.js', 'utf8');
  const setup = fixture.match(
    /CREATE ROLE lw_migration_owner NOLOGIN;[\s\S]*?ALTER TABLE living_workspace_email_audit OWNER TO lw_migration_owner;/,
  )[0];
  report.tx = [];
  const files = fs
    .readdirSync(mx + 'migrations')
    .filter((f) => f.includes('living-workspace-') && !f.includes('rollback'))
    .sort();
  assert.equal(files.length, 4);
  const sql = files.map((f, i) => {
    let b = fs.readFileSync(mx + 'migrations/' + f);
    assert.equal(sha(b), hashes[i]);
    return b.toString();
  });
  await policy.verifyRuntime(runtime, config);
  for (let i = 0; i < 4; i++) {
    if (i === 1 && mode === 'B') {
      assert(!before.data.acquisition_missions);
      await c.query('begin');
      await assert.rejects(c.query(setup), (e) => {
        report.prepError = [e.code, e.message];
        return e.code === '42P01' && e.message.includes('acquisition_missions');
      });
      await c.query('rollback');
      assert.deepEqual(await snapshot('ownerAbort'), report['196']);
      return;
    }
    if (i === 1 && mode === 'B199') {
      await c.query(setup.replace('prospects,acquisition_missions', 'prospects'));
      const checkpoint = await snapshot('pre199');
      await c.query('SET ROLE lw_migration_owner');
      await assert.rejects(c.query(sql[i]), (e) => {
        report.migrationError = [e.code, e.message];
        return e.code === '42P01' && e.message.includes('acquisition_missions');
      });
      await c.query('ROLLBACK');
      await c.query('RESET ROLE');
      assert.deepEqual(await snapshot('rollback199'), checkpoint);
      return;
    }
    if (i === 1) {
      await c.query(setup);
      await c.query('SET ROLE lw_migration_owner');
    }
    if (i === 3 && mode.startsWith('fault')) {
      // use separate disposable superuser pool for lock since table transferred
      const { Client } = require('pg');
      const lock = new Client(c.connectionParameters);
      await lock.connect();
      try {
        await lock.query('BEGIN; LOCK TABLE living_workspace_email_drafts IN ACCESS EXCLUSIVE MODE');
        await c.query("SET lock_timeout='300ms'");
        await assert.rejects(c.query(sql[i]), (e) => {
          report.injected = { state: e.code, reason: e.message };
          return e.code === '55P03';
        });
        await c.query('ROLLBACK');
        await c.query('RESET lock_timeout');
      } finally {
        await lock.query('ROLLBACK');
        await lock.end();
      }

      await c.query('RESET ROLE');
      const retry = await snapshot('afterAbort');
      assert.deepEqual(retry, report['200']);
      await c.query('SET ROLE lw_migration_owner');
    }
    const id = ['196', '199', '200', '201'][i];
    const who = (await read('select current_user as actor'))[0].actor;
    const res = await c.query(sql[i]);
    assert.equal(res[0].command, 'BEGIN');
    assert.equal(res.at(-1).command, 'COMMIT');
    if (i > 0) await c.query('RESET ROLE');
    assert.equal(who, i === 0 ? 'postgres' : 'lw_migration_owner');
    const post = await snapshot(id);
    require('./preserve.cjs')(before, post, i > 0);
    assert.equal(before.fingerprint, post.fingerprint);
    assert.deepEqual(post.db, before.db);
    const protectedTables = post.tables.filter(
      (t) => t.relname.startsWith('living_workspace_') && t.relkind === 'r',
    );
    assert.equal(protectedTables.length, [4, 9, 9, 10][i]);
    assert(protectedTables.every((r) => r.owner === (i === 0 ? 'postgres' : 'lw_migration_owner')));
    const guards = post.triggers.filter((t) => t.rel.startsWith('living_workspace_'));
    assert.equal(guards.length, [3, 8, 8, 9][i]);
    assert(guards.every((g) => g.tgenabled === 'O'));
    const grantReport = await read(
      "select relname from pg_class where relnamespace='public'::regnamespace and relkind='r' and relname like 'living_workspace_%' and has_any_column_privilege('pulseforge_runtime',oid,'SELECT,INSERT,UPDATE,REFERENCES')",
    );
    assert.deepEqual(grantReport, []);
    report.tx.push({
      id,
      actor: who,
      commit: true,
      protectedTables: protectedTables.length,
      triggers: guards.length,
      applicationGrants: 0,
    });

    if (i === 1 || i === 2) await c.query('SET ROLE lw_migration_owner');
  }
  await policy.verifyRuntime(runtime, config);
  const denied = await read(
    "select has_table_privilege('lw_challenge_runtime','living_workspace_email_drafts','SELECT') bad1, has_table_privilege('lw_gateway_runtime','living_workspace_review_challenges','SELECT') bad2,has_table_privilege('lw_app_runtime','living_workspace_email_drafts','SELECT') bad3,has_table_privilege('lw_gateway_runtime','living_workspace_email_revisions','UPDATE') bad4,has_table_privilege('lw_challenge_runtime','living_workspace_review_challenges','INSERT') good",
  );
  assert.deepEqual(denied, [{ bad1: false, bad2: false, bad3: false, bad4: false, good: true }]);
  await assert.rejects(runtime.query('SELECT * FROM living_workspace_email_drafts LIMIT 0'), {
    code: '42501',
  });
};
