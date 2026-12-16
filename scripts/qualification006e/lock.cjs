'use strict';
module.exports = async ({ owner, runtime, policy, config, ops, ROLE, snapshot, before, read, report }) => {
  const assert = require('node:assert/strict'),
    { q, rows } = require('./prepare.cjs');
  const release = require('./R/scripts/database/runtime-policy.cjs');
  await release.verifyRuntime(runtime, config);
  await assert.rejects(policy.verifyRuntime(runtime, config), /Missing required runtime operations/);
  const o = await owner.connect();
  try {
    await o.query('BEGIN');
    await ops.installOperations(o, ROLE, { quarantineOnly: true });
    await o.query('COMMIT');
  } catch (e) {
    await o.query('ROLLBACK');
    throw e;
  } finally {
    o.release();
  }
  await policy.verifyRuntime(runtime, config);
  report.releaseAfter = await release.verifyRuntime(runtime, config).then(
    () => 'pass',
    (e) => e.message,
  );
  console.log('releaseAfter', report.releaseAfter);
  assert.match(report.releaseAfter, /privileged/);
  const snap = await snapshot('lock');
  assert.deepEqual(snap.data, before.data);
  assert.deepEqual(snap.grants, before.grants);
  assert.deepEqual(
    snap.functions.filter((f) => f.proname !== 'pf_runtime_lock_quarantine'),
    before.functions,
  );
  const guard = await read(
    "select tgtype,tgenabled,prosrc from pg_trigger join pg_proc on pg_proc.oid=tgfoid where tgrelid='anchor_email_quarantines'::regclass and tgname='anchor_quarantine_permanent'",
  );
  assert.equal(guard[0].tgtype, 58);
  assert.equal(guard[0].tgenabled, 'O');
  assert.match(guard[0].prosrc, /anchor_recovery_permanent_record/);
  const lock = 'select pf_runtime_lock_quarantine($1) ok';
  for (const r of rows) assert.equal((await q.requireQuarantine(runtime, r.decision_hash)).id, r.id);
  const h = rows[0].decision_hash;
  for (const bad of ['unknown-hold', '0'.repeat(64), null]) {
    assert.equal((await runtime.query(lock, [bad])).rows[0].ok, false);
    await assert.rejects(q.requireQuarantine(runtime, bad), /anchor_quarantine_(hash_required|required)/);
  }
  for (const mod of [
    { expected_reason: 'changed' },
    { id: 'quarantine_' + 'f'.repeat(64) },
    { tenant_id: '13' },
  ]) {
    await assert.rejects(
      q.requireQuarantine({ query: async () => ({ rows: [{ ...rows[0], ...mod }] }) }, h),
      /anchor_quarantine_required/,
    );
  }
  const r = await runtime.connect();
  try {
    await r.query('begin');
    assert.equal((await r.query(lock, [h])).rows[0].ok, true);
    const compete = (x) =>
      owner.query('select id from anchor_email_quarantines where decision_hash=$1 for update nowait', [x]);
    await assert.rejects(compete(h), { code: '55P03' });
    assert.equal((await compete(rows[1].decision_hash)).rowCount, 1);
    await r.query('commit');
    assert.equal((await compete(h)).rowCount, 1);
  } finally {
    r.release();
  }
  for (const sql of [
    'update anchor_email_quarantines set id=id where false',
    'delete from anchor_email_quarantines where false',
    'truncate anchor_email_quarantines',
  ]) {
    await assert.rejects(runtime.query(sql), { code: '42501' });
    const test = await owner.connect();
    try {
      await test.query('BEGIN');
      await assert.rejects(test.query(sql), /anchor_recovery_permanent_record/);
    } finally {
      await test.query('ROLLBACK');
      test.release();
    }
  }
  await assert.rejects(runtime.query('insert into anchor_email_quarantines default values'), {
    code: '42501',
  });
  report.lockChecks = 'verified';
};
