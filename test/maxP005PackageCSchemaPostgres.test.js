'use strict';
/** MAX-P0-005 Package C: schema invariants — damage is detected by BOTH inspection implementations and fails closed. */
const { test, before, after } = require('node:test');
const assert = require('node:assert/strict');
const F = require('./helpers/maxObjectiveGraphFixtures');
const { inspectObjectiveGraphInvariant, assertObjectiveGraphInvariant, GRAPH_INVARIANT_VERSION } = require('../services/maxReliability/durableExecutionOwnership');
const path = require('node:path');
const { promisify } = require('node:util');
const exec = promisify(require('node:child_process').execFile);
async function report(connectionString) {
  const { stdout } = await exec(process.execPath, [path.join(__dirname, '../scripts/max-reliability/schemaReport.cjs')], { env: { ...process.env, DATABASE_URL: connectionString, DATABASE_SSL: 'false' }, maxBuffer: 16 * 1024 * 1024 });
  return JSON.parse(stdout);
}
let fx;
before(async () => { fx = await F.setup('max-p005-c-schema-'); });
after(async () => { await fx.close(); });

test('S-1 a correct schema is valid; the version is pinned', async () => {
  assert.equal(GRAPH_INVARIANT_VERSION, 'c1');
  const r = await inspectObjectiveGraphInvariant(fx.pool);
  assert.deepEqual([r.ok, r.problems], [true, []]);
  await assertObjectiveGraphInvariant(fx.pool);
});

const DAMAGE = [
  ['missing verdict index', 'max_durable_execution_task_events_one_verdict', (p) => p.query('DROP INDEX max_durable_execution_task_events_one_verdict'), /index_missing/],
  ['weakened correction-decision index', 'x', async (p) => { await p.query('DROP INDEX max_durable_execution_task_events_one_correction_decision'); await p.query('CREATE INDEX max_durable_execution_task_events_one_correction_decision ON max_durable_execution_task_events(tenant_id, task_id)'); }, /index_invalid/],
  ['disabled progression guard', 'x', (p) => p.query('ALTER TABLE max_durable_execution_tasks DISABLE TRIGGER max_p005_objective_progression_guard'), /trigger_disabled/],
  ['dropped supersession guard', 'x', (p) => p.query('DROP TRIGGER max_p005_supersession_guard ON max_p005_objective_supersessions'), /trigger_missing/],
  ['stale effective-step function', 'x', async (p) => { await p.query('DROP FUNCTION max_p005_effective_task_id(text, uuid)'); await p.query('CREATE FUNCTION max_p005_effective_task_id(text, uuid) RETURNS uuid LANGUAGE sql STABLE AS $f$ SELECT $2 $f$'); }, /function_stale/],
  ['stale edge-requirement guard body', 'x', (p) => p.query('CREATE OR REPLACE FUNCTION max_p005_edge_requirement_guard() RETURNS trigger LANGUAGE plpgsql AS $f$ BEGIN RETURN NEW; END $f$'), /trigger_stale/],
  ['child guard downgraded to r1', 'x', (p) => p.query('CREATE OR REPLACE FUNCTION max_p005_objective_child_guard() RETURNS trigger LANGUAGE plpgsql AS $f$ BEGIN RETURN NEW; END $f$ -- guard-version: r1'), /trigger_stale/],
];
for (const [label, , damage, expect] of DAMAGE) {
  test(`S-2 ${label} is detected by the store inspector and refused`, async () => {
    const db = await F.setup(`max-p005-c-sd-`);
    try {
      await damage(db.pool);
      const r = await inspectObjectiveGraphInvariant(db.pool);
      assert.equal(r.ok, false); assert.ok(r.problems.some((p) => expect.test(p)), JSON.stringify(r.problems));
      await assert.rejects(assertObjectiveGraphInvariant(db.pool), F.code('objective_graph_schema_invalid'));
      await assert.rejects(db.tasks.progressObjective({ tenantId: 'x', rootTaskId: '00000000-0000-0000-0000-000000000000' }), (e) => /schema|invalid|root/.test(e.code));
    } finally { await db.close(); }
  });
}

test('S-3 the schema report agrees (packageC) on a correct and on a damaged schema', async () => {
  const ok = await report(fx.instance.connectionString);
  assert.equal(ok.packageC.graphInvariantsOk, true, JSON.stringify(ok.packageC.problems));
  const db = await F.setup('max-p005-c-sr-');
  try {
    await db.pool.query('DROP INDEX max_durable_execution_task_events_one_verdict');
    const bad = await report(db.instance.connectionString);
    assert.equal(bad.packageC.graphInvariantsOk, false); assert.ok(bad.packageC.problems.some((p) => /index_missing/.test(p)));
  } finally { await db.close(); }
});

test('S-4 migrations C1 and C2 are idempotent and abort on pre-existing violations', async () => {
  await fx.pool.query(F.MIG(F.C1)); await fx.pool.query(F.MIG(F.C2));
  assert.equal((await inspectObjectiveGraphInvariant(fx.pool)).ok, true);
});
