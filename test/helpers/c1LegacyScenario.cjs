'use strict';
/**
 * MAX-P0-005 Package C C-1: a deterministic LEGACY (non-objective) task lifecycle, run against any source tree, with
 * every SQL statement recorded (normalized text + parameter count; values are never logged).
 *   TREE=<repo root to exercise>  DATABASE_URL=<disposable pg>  node c1LegacyScenario.cjs  -> JSON on stdout
 * The same file is used to capture the golden log from the pre-Package-C baseline and to replay on the candidate.
 */
const path = require('node:path');
const TREE = path.resolve(process.env.TREE || path.join(__dirname, '..', '..'));
const pg = require(path.join(TREE, 'node_modules', 'pg'));
const log = [];
const original = pg.Client.prototype.query;
pg.Client.prototype.query = function patched(config, ...rest) {
  const text = typeof config === 'string' ? config : (config && config.text) || '';
  const values = typeof config === 'string' ? rest[0] : (config && config.values);
  log.push({ sql: String(text).replace(/\s+/g, ' ').trim(), params: Array.isArray(values) ? values.length : 0 });
  return original.call(this, config, ...rest);
};
const { createDurableExecutionOwnership } = require(path.join(TREE, 'services', 'maxReliability', 'durableExecutionOwnership'));

(async () => {
  const pool = new pg.Pool({ connectionString: process.env.DATABASE_URL, max: 4 });
  const t = createDurableExecutionOwnership(pool); const tenantId = 'c1-legacy';
  const accept = (k, extra = {}) => t.accept({ tenantId, logicalKey: k, specialist: 'scout', executionScope: { kind: 'standalone' }, immutableInput: { k }, ...extra });
  const A = (await accept('a')).task; const B = (await accept('b')).task; const C = (await accept('c')).task; const D = (await accept('d')).task;
  await accept('a'); // idempotent replay
  const ca = await t.claim({ tenantId, ownerToken: 'w1' });
  const owner = { tenantId, taskId: ca.id, ownershipToken: ca.ownershipToken, fenceEpoch: ca.fenceEpoch };
  await t.start(owner); await t.heartbeat(owner); await t.checkpoint({ ...owner, checkpoint: { step: 1 } });
  await t.reportCompletion({ ...owner, resultRef: { ok: true }, evidenceRefs: ['e1'] });
  await t.verify({ tenantId, taskId: ca.id, evidenceRefs: ['e2'] });
  const cb = await t.claimTask({ tenantId, taskId: B.id, ownerToken: 'w2' });
  const ob = { tenantId, taskId: B.id, ownershipToken: cb.ownershipToken, fenceEpoch: cb.fenceEpoch };
  await t.start(ob); await t.fail({ ...ob, reason: 'boom', retryable: false });
  await t.claimTask({ tenantId, taskId: C.id, ownerToken: 'w3' });
  await t.cancel({ tenantId, taskId: C.id, reason: 'operator' });
  await t.cancelIfQueued({ tenantId, taskId: D.id });
  await t.get({ tenantId, taskId: A.id }); await t.getByLogicalKey({ tenantId, logicalKey: 'a' }); await t.list({ tenantId }); await t.listEvents({ tenantId, taskId: A.id });
  const E = (await accept('e')).task;
  await t.claimTask({ tenantId, taskId: E.id, ownerToken: 'w4', leaseMs: 1000 });
  await new Promise((r) => setTimeout(r, 1200));
  await t.planRecovery({ tenantId }); await t.recoverExpired({ tenantId });
  const finalStates = (await pool.query('SELECT logical_key, state FROM max_durable_execution_tasks WHERE tenant_id=$1 ORDER BY logical_key', [tenantId])).rows;
  await pool.end();
  process.stdout.write(JSON.stringify({ finalStates, log: log.filter((l) => !/FROM max_durable_execution_tasks WHERE tenant_id=\$1 ORDER BY logical_key$/.test(l.sql)) }));
})().catch((e) => { process.stderr.write(`${e.stack}\n`); process.exit(1); });
