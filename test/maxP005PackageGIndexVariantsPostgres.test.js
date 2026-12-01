'use strict';

/**
 * MAX-P0-005 Package G -- N8 closure: malformed variants of the two Package A invariant indexes must never be accepted as the
 * invariant. The reviewer recovered the variant NAMES of the historical probes (P9: nonUnique, noPredicate, narrowPredicate,
 * wrongKeys, threeKeys; P12: broadPredicate, noPredicate, otherKey, orPredicate); the original probe bodies (adv4.test.js) are not
 * recoverable. Each named class is therefore implemented here explicitly against BOTH invariant indexes (the report cannot be
 * assumed to be about one of them), and is NOT claimed to reproduce the historical SQL.
 *
 * Existing permanent coverage that this file does not repeat: `N2 regression` (maxObjectiveContractPostgres), `N4 regression`
 * and `R1-07` (maxP005PackageAReviewRegressionPostgres) exercise ONE malformed shape (a unique plain 3-column index with no
 * predicate) at runtime, at migration preflight and in the schema report. This file adds the remaining classes: it asserts the
 * read-only schema report (the activation gate) rejects every class, and that wake registration fails closed for every wake class.
 */
const { test, before, after } = require('node:test');
const assert = require('node:assert/strict');
const path = require('node:path');
const { spawnSync } = require('node:child_process');
const F = require('./helpers/maxObjectiveGraphFixtures');

const REPORT = path.join(__dirname, '../scripts/max-reliability/schemaReport.cjs');
const report = (cs) => {
  const run = spawnSync(process.execPath, [REPORT], { env: { ...process.env, DATABASE_URL: cs }, encoding: 'utf8', timeout: 60000 });
  assert.equal(run.status, 0, run.stderr || run.stdout);
  return JSON.parse(run.stdout).packageA;
};

const WAKE = 'max_durable_execution_task_events_one_objective_wake';
const ROOT = 'max_durable_execution_tasks_one_objective_root';
const WAKE_PRED = `event='objective_wake' AND detail ? 'wakeIdentity'`;
const ROOT_PRED = `mission_id IS NULL AND objective_id IS NOT NULL AND (specialist='max_objective' OR execution_scope->>'role'='root')`;
const WAKE_CANON = `CREATE UNIQUE INDEX ${WAKE} ON max_durable_execution_task_events (tenant_id, task_id, (detail->>'wakeIdentity')) WHERE ${WAKE_PRED}`;
const ROOT_CANON = `CREATE UNIQUE INDEX ${ROOT} ON max_durable_execution_tasks (tenant_id, objective_id) WHERE ${ROOT_PRED}`;

const wakeVariant = (keys, { unique = true, pred = WAKE_PRED } = {}) => `CREATE ${unique ? 'UNIQUE ' : ''}INDEX ${WAKE} ON max_durable_execution_task_events (${keys})${pred ? ` WHERE ${pred}` : ''}`;
const rootVariant = (keys, { unique = true, pred = ROOT_PRED } = {}) => `CREATE ${unique ? 'UNIQUE ' : ''}INDEX ${ROOT} ON max_durable_execution_tasks (${keys})${pred ? ` WHERE ${pred}` : ''}`;
const WAKE_KEYS = `tenant_id, task_id, (detail->>'wakeIdentity')`;
const ROOT_KEYS = 'tenant_id, objective_id';

const WAKE_VARIANTS = {
  nonUnique: wakeVariant(WAKE_KEYS, { unique: false }),
  noPredicate: wakeVariant(WAKE_KEYS, { pred: null }),
  narrowPredicate: wakeVariant(WAKE_KEYS, { pred: `${WAKE_PRED} AND detail->>'wakeIdentity' <> ''` }),
  broadPredicate: wakeVariant(WAKE_KEYS, { pred: `event='objective_wake'` }),
  orPredicate: wakeVariant(WAKE_KEYS, { pred: `event='objective_wake' OR detail ? 'wakeIdentity'` }),
  wrongKeys: wakeVariant(`tenant_id, id, (detail->>'wakeIdentity')`),
  threeKeys: wakeVariant('tenant_id, task_id, id'),
  otherKey: wakeVariant(`tenant_id, task_id, (detail->>'otherIdentity')`),
};
const ROOT_VARIANTS = {
  nonUnique: rootVariant(ROOT_KEYS, { unique: false }),
  noPredicate: rootVariant(ROOT_KEYS, { pred: null }),
  narrowPredicate: rootVariant(ROOT_KEYS, { pred: `${ROOT_PRED} AND logical_key IS NOT NULL` }),
  broadPredicate: rootVariant(ROOT_KEYS, { pred: 'mission_id IS NULL AND objective_id IS NOT NULL' }),
  orPredicate: rootVariant(ROOT_KEYS, { pred: 'mission_id IS NULL OR objective_id IS NOT NULL' }),
  wrongKeys: rootVariant('tenant_id, logical_key'),
  threeKeys: rootVariant('tenant_id, objective_id, logical_key'),
  otherKey: rootVariant('tenant_id, specialist'),
};

let fx;
before(async () => { fx = await F.setup('g-index-variants-'); });
after(async () => { await fx.close(); });

async function swap(indexName, canonical, variantSql) {
  await fx.pool.query(`DROP INDEX ${indexName}`);
  await fx.pool.query(variantSql);
  return async () => { await fx.pool.query(`DROP INDEX ${indexName}`); await fx.pool.query(canonical); };
}

test('G-PG-7 the canonical indexes pass the schema report (control for the variants below)', () => {
  const ok = report(fx.instance.connectionString);
  assert.equal(ok.canonicalRootInvariant, true); assert.equal(ok.wakeDeduplicationInvariant, true);
});

test('G-PG-8 every named root-index variant is rejected by the schema report (run on empty tables: an over-broad unique index cannot even be built once roots and children exist); the canonical index is accepted again', async () => {
  for (const [name, sql] of Object.entries(ROOT_VARIANTS)) {
    const restore = await swap(ROOT, ROOT_CANON, sql);
    try {
      assert.equal(report(fx.instance.connectionString).canonicalRootInvariant, false, `${name}: the report must reject this root index`);
    } finally { await restore(); }
  }
  assert.equal(report(fx.instance.connectionString).canonicalRootInvariant, true);
});

test('G-PG-9 every named wake-index variant is rejected by the schema report AND fails wake registration closed; the canonical index is accepted again', async () => {
  const o = await fx.admitted('70', F.contract());
  const wakeTarget = { tenantId: '70', taskId: o.rootId, wakeIdentity: `objective-wake:${o.objective.id}:${o.rootId}:objective_accepted:v1`, reason: 'objective_accepted' };
  for (const [name, sql] of Object.entries(WAKE_VARIANTS)) {
    const restore = await swap(WAKE, WAKE_CANON, sql);
    try {
      assert.equal(report(fx.instance.connectionString).wakeDeduplicationInvariant, false, `${name}: the report must reject this wake index`);
      await assert.rejects(fx.tasks.registerObjectiveWake(wakeTarget), F.code('durable_objective_wake_schema_invalid'), `${name}: registration must fail closed`);
    } finally { await restore(); }
  }
  assert.equal(report(fx.instance.connectionString).wakeDeduplicationInvariant, true);
  assert.equal((await fx.tasks.registerObjectiveWake(wakeTarget)).registered, true, 'the restored canonical index is accepted');
});

