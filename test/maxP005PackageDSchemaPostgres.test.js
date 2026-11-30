'use strict';
/** MAX-P0-005 Package D (D1): verification schema invariants -- damage is detected by BOTH inspection implementations and fails closed. */
const { test, before, after } = require('node:test');
const assert = require('node:assert/strict');
const path = require('node:path');
const { promisify } = require('node:util');
const exec = promisify(require('node:child_process').execFile);
const F = require('./helpers/maxObjectiveGraphFixtures');
const { inspectObjectiveVerificationInvariant, assertObjectiveVerificationInvariant, VERIFICATION_INVARIANT_VERSION } = require('../services/maxReliability/durableExecutionOwnership');

async function report(connectionString) {
  const { stdout } = await exec(process.execPath, [path.join(__dirname, '../scripts/max-reliability/schemaReport.cjs')], { env: { ...process.env, DATABASE_URL: connectionString, DATABASE_SSL: 'false' }, maxBuffer: 16 * 1024 * 1024 });
  return JSON.parse(stdout);
}
let fx;
before(async () => { fx = await F.setup('max-p005-d-schema-'); });
after(async () => { await fx.close(); });

test('DS-1 a correct schema is valid; the version is pinned', async () => {
  assert.equal(VERIFICATION_INVARIANT_VERSION, 'd1');
  assert.deepEqual((({ ok, problems }) => ({ ok, problems }))(await inspectObjectiveVerificationInvariant(fx.pool)), { ok: true, problems: [] });
  await assertObjectiveVerificationInvariant(fx.pool);
});

const DAMAGE = [
  ['missing attempt-key index', (p) => p.query('DROP INDEX max_p005_d_one_attempt_key'), /index_missing/],
  ['weakened attempt-key index (not unique)', async (p) => { await p.query('DROP INDEX max_p005_d_one_attempt_key'); await p.query('CREATE INDEX max_p005_d_one_attempt_key ON max_durable_execution_task_events (tenant_id, task_id)'); }, /index_invalid/],
  ['missing deadline-decision index', (p) => p.query('DROP INDEX max_p005_d_one_deadline_decision'), /index_missing/],
  ['missing exhaustion-decision index', (p) => p.query('DROP INDEX max_p005_d_one_exhaustion_decision'), /index_missing/],
  ['dropped deadline guard', (p) => p.query('DROP TRIGGER max_p005_objective_verification_guard ON max_durable_execution_tasks'), /trigger_missing/],
  ['disabled deadline guard', (p) => p.query('ALTER TABLE max_durable_execution_tasks DISABLE TRIGGER max_p005_objective_verification_guard'), /trigger_disabled/],
  ['C2 child guard older than r3 (readiness)', (p) => p.query("CREATE OR REPLACE FUNCTION max_p005_objective_child_guard() RETURNS trigger LANGUAGE plpgsql AS $f$ BEGIN /* guard-version: r2 */ RETURN NEW; END $f$"), /child_guard_not_r3/],
  ['stale deadline guard body', (p) => p.query('CREATE OR REPLACE FUNCTION max_p005_objective_verification_guard() RETURNS trigger LANGUAGE plpgsql AS $f$ BEGIN RETURN NEW; END $f$'), /trigger_stale/],
];
for (const [label, damage, expect] of DAMAGE) {
  test(`DS-2 ${label} is detected by the store inspector and verification is refused (fail closed)`, async () => {
    const db = await F.setup('max-p005-d-sd-');
    try {
      db.source('src', 'verified');
      const o = await db.admitted('ds2', F.contract()); await db.report(o.tenantId, o.observe);
      await damage(db.pool);
      const r = await inspectObjectiveVerificationInvariant(db.pool);
      assert.equal(r.ok, false); assert.ok(r.problems.some((p) => expect.test(p)), JSON.stringify(r.problems));
      await assert.rejects(assertObjectiveVerificationInvariant(db.pool), F.code('objective_verification_schema_invalid'));
      // fail closed: Package D's own inspector, or (for a Package C guard) the Package C graph inspector that runs first
      await assert.rejects(db.verdict(o, o.observe, 'src'), (e) => /^objective_(verification|graph)_schema_invalid$/.test(e.code));
      assert.equal(await db.state(o.observe), 'awaiting_verification');
    } finally { await db.close(); }
  });
}

test('DS-3 the schema report agrees (packageD) on a correct and on a damaged schema, and reports the migration preflight', async () => {
  const ok = await report(fx.instance.connectionString);
  assert.equal(ok.packageD.verificationInvariantsOk, true, JSON.stringify(ok.packageD.problems));
  assert.equal(ok.packageD.migrationPreflight.ready, true);
  const db = await F.setup('max-p005-d-sr-');
  try {
    await db.pool.query('DROP INDEX max_p005_d_one_attempt_key');
    const bad = await report(db.instance.connectionString);
    assert.equal(bad.packageD.verificationInvariantsOk, false); assert.ok(bad.packageD.problems.some((p) => /index_missing/.test(p)));
  } finally { await db.close(); }
});

test('DS-4 D1 is idempotent, and the preflight detects (and the migration refuses) pre-existing duplicate attempt keys', async () => {
  await fx.pool.query(F.MIG(F.D1)); await fx.pool.query(F.MIG(F.D1));
  assert.equal((await inspectObjectiveVerificationInvariant(fx.pool)).ok, true);
  const db = await F.setup('max-p005-d-dup-', { migrations: [...F.BASE, F.C1, F.C2] });
  try {
    db.source('src', 'verified');
    const o = await db.admitted('dsdup', F.contract());
    const ins = () => db.pool.query("INSERT INTO max_durable_execution_task_events(task_id,tenant_id,fence_epoch,event,from_state,to_state,detail) SELECT id,tenant_id,fence_epoch,'objective_verification_error',state,state,'{\"attemptKey\":\"dup\"}'::jsonb FROM max_durable_execution_tasks WHERE id=$1", [o.observe]);
    await ins(); await ins();
    const pre = await report(db.instance.connectionString);
    assert.equal(pre.packageD.migrationPreflight.duplicateAttemptKeys, 1); assert.equal(pre.packageD.migrationPreflight.ready, false);
    await assert.rejects(db.pool.query(F.MIG(F.D1)), /could not create unique index|duplicate key/);
  } finally { await db.close(); }
});

test('DS-5 the verification guard is additive: it never blocks a legitimate pre-deadline verdict, escalation, or non-objective task', async () => {
  const o = await fx.admitted('ds5', F.contract()); fx.source('src', 'verified'); await fx.report(o.tenantId, o.observe);
  assert.equal((await fx.verdict(o, o.observe, 'src')).applied, true);
  const t = (await fx.tasks.accept({ tenantId: o.tenantId, logicalKey: 'plain', specialist: 'scout', executionScope: { kind: 'standalone' }, immutableInput: { k: 1 } })).task;
  await fx.withReplica((c) => c.query("UPDATE max_durable_execution_tasks SET deadline_at = clock_timestamp() - interval '1 second' WHERE id=$1", [t.id]));
  await fx.pool.query("UPDATE max_durable_execution_tasks SET state='failed' WHERE id=$1", [t.id]);
});

test('DS-6 the D1 migration refuses to apply without the C2 r3 child guard, and the schema report flags it', async () => {
  const fs = require('node:fs'); const sql = fs.readFileSync(path.join(__dirname, '../migrations/2026-12-05-max-p0-005-package-d-verification.sql'), 'utf8');
  const db = await F.setup('max-p005-d-r3-');
  try {
    await db.pool.query("CREATE OR REPLACE FUNCTION max_p005_objective_child_guard() RETURNS trigger LANGUAGE plpgsql AS $f$ BEGIN /* guard-version: r2 */ RETURN NEW; END $f$");
    await assert.rejects(db.pool.query(sql), /Package C2 child guard \(guard-version r3\) must be applied first/);
    const bad = await report(db.instance.connectionString);
    assert.equal(bad.packageD.verificationInvariantsOk, false); assert.ok(bad.packageD.problems.some((x) => /child_guard_not_r3/.test(x)), JSON.stringify(bad.packageD.problems));
  } finally { await db.close(); }
});
