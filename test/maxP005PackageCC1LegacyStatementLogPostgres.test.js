'use strict';
/**
 * MAX-P0-005 Package C, criterion C-1 (default-off compatibility), REVISED in R1 (see docs/MAX-P0-005-PACKAGE-C-TRACEABILITY.md).
 *
 * "Statement-for-statement identical" is NOT achievable once the objective root is administered (approved ruling U1): the
 * claim query must exclude an administered root and anything beneath a terminal root, and Package C adds a schema probe and
 * an objective-family lookup. This test therefore proves the strongest TRUE statement and pins every deviation exactly:
 *
 *   a legacy (non-objective) task lifecycle, with the autonomous flags off, run on the candidate against
 *     (1) the pre-Package-C schema and (2) the Package C schema
 *   produces the SAME final states and, after removing exactly the enumerated approved additions below, the SAME
 *   statement log as the pre-Package-C baseline (cfe874a, captured to a golden file): every INSERT/UPDATE/DELETE,
 *   transaction boundary and read is identical and in the same order.
 */
const { test } = require('node:test');
const assert = require('node:assert/strict');
const path = require('node:path');
const golden = require('./fixtures/maxP005C1LegacyStatementLog.baseline.json');
const { capture } = require('./helpers/c1Capture.cjs');

const REPO = path.join(__dirname, '..');
const T = 'max_durable_execution_tasks';
// ---- approved additions (each pinned verbatim) ------------------------------------------------------------------------
const ADDED_STATEMENTS = [
  /^SELECT to_regclass\('max_p005_objective_supersessions'\) IS NOT NULL AND to_regclass\('max_p005_objective_edge_requirements'\) IS NOT NULL/, // Package C schema probe (cached per pool)
  /^SET LOCAL lock_timeout = '5000ms'$/,                                                                                                    // bounded wait inside a family transaction
  /^SELECT id, parent_task_id, execution_scope FROM max_durable_execution_tasks WHERE id=\$1 AND tenant_id=\$2$/,                           // objective-family membership lookup (read only)
  /^SELECT execution_scope FROM max_durable_execution_tasks WHERE id=\$1 AND tenant_id=\$2$/,                                               // verify(): objective tasks are verified only by a verdict
  /^SELECT id FROM max_durable_execution_tasks WHERE tenant_id=\$1 AND execution_scope->>'kind'='objective_orchestration' AND deadline_at IS NOT NULL AND deadline_at<=clock_timestamp\(\) AND state = ANY\(\$2::text\[\]\) ORDER BY updated_at, id LIMIT \$3$/, // recovery: objective roots past their deadline
  /^SELECT id FROM max_durable_execution_tasks WHERE tenant_id=\$1 AND execution_scope->>'kind'='objective_orchestration' AND state=ANY\(\$2::text\[\]\) AND lease_expires_at<=clock_timestamp\(\) ORDER BY updated_at, id LIMIT \$3$/,                  // recovery: objective roots with an expired lease
];
// Approved text additions inside otherwise-unchanged statements (recovery scans exclude / separately handle objective-scoped tasks).
const REWRITES = [
  " OR (t.state='awaiting_verification' AND t.execution_scope->>'kind'='objective_orchestration' AND t.deadline_at IS NOT NULL AND t.deadline_at<=clock_timestamp())", // planRecovery: objective verification deadline
  " AND execution_scope->>'kind' IS DISTINCT FROM 'objective_orchestration'",                                                                                       // recoverExpired: objective tasks are recovered by the family path
];
const NOT_ROOT = ` AND NOT (${T}.mission_id IS NULL AND ${T}.objective_id IS NOT NULL AND (${T}.specialist='max_objective' OR coalesce(${T}.execution_scope->>'role','')='root'))`;
const NOT_UNDER_TERMINAL_ROOT = ` AND NOT (coalesce(${T}.execution_scope->>'kind','')='objective_orchestration' AND EXISTS (SELECT 1 FROM ${T} r WHERE r.tenant_id=${T}.tenant_id AND r.id=${T}.parent_task_id AND r.state IN ('completed','failed','cancelled','escalated')))`;
const READY_LEGACY = `NOT EXISTS (SELECT 1 FROM max_durable_execution_task_dependencies d JOIN ${T} dep ON dep.id=d.depends_on_task_id AND dep.tenant_id=d.tenant_id WHERE d.tenant_id=${T}.tenant_id AND d.task_id=${T}.id AND dep.state <> 'completed')`;
const READY_C = `NOT EXISTS (SELECT 1 FROM max_durable_execution_task_dependencies d JOIN ${T} dep ON dep.tenant_id=d.tenant_id AND dep.id=max_p005_effective_task_id(d.tenant_id, d.depends_on_task_id) LEFT JOIN max_p005_objective_edge_requirements q ON q.tenant_id=d.tenant_id AND q.task_id=d.task_id AND q.depends_on_task_id=d.depends_on_task_id WHERE d.tenant_id=${T}.tenant_id AND d.task_id=${T}.id AND (dep.state='completed' OR (dep.state='awaiting_verification' AND coalesce(q.requirement,'required')='required' AND (coalesce(${T}.execution_scope->>'kind','')='objective_orchestration' AND coalesce(${T}.execution_scope->>'role','')='verifier' AND ${T}.specialist='max_objective_verifier' AND ${T}.parent_task_id IS NOT NULL AND ${T}.immutable_input->>'planFingerprint' IS NOT NULL AND ${T}.immutable_input->>'planFingerprint' = (SELECT ev.detail->>'planFingerprint' FROM max_durable_execution_task_events ev WHERE ev.tenant_id=${T}.tenant_id AND ev.task_id=${T}.parent_task_id AND ev.event='objective_plan_admitted' ORDER BY ev.id LIMIT 1)) AND dep.parent_task_id=${T}.parent_task_id AND coalesce(dep.execution_scope->>'kind','')='objective_orchestration' AND coalesce(dep.execution_scope->>'role','')='step') OR (coalesce(q.requirement,'required')='optional' AND dep.state IN ('failed','cancelled','escalated'))) IS NOT TRUE)`;

function reduce(log, schema) {
  const removed = []; const out = [];
  for (const e of log) {
    if (ADDED_STATEMENTS.some((re) => re.test(e.sql))) { removed.push(e.sql.slice(0, 60)); continue; }
    if (e.sql.startsWith('WITH candidate AS')) {
      let sql = e.sql;
      const must = (frag) => { assert.ok(sql.includes(frag), `claim statement lacks the approved fragment: ${frag.slice(0, 80)}`); sql = sql.replace(frag, ''); };
      must(NOT_ROOT); must(NOT_UNDER_TERMINAL_ROOT);
      if (schema === 'c') { assert.ok(sql.includes(READY_C), 'claim readiness is not the pinned Package C form'); sql = sql.replace(READY_C, READY_LEGACY); }
      out.push({ ...e, sql }); removed.push('claim predicates'); continue;
    }
    let sql = e.sql;
    for (const frag of REWRITES) if (sql.includes(frag)) { sql = sql.replace(frag, ''); removed.push('rewrite'); }
    out.push({ ...e, sql });
  }
  return { out, removed };
}

for (const schema of ['base', 'c']) {
  test(`C-1 (revised) flags off, ${schema === 'base' ? 'pre-Package-C schema' : 'Package C schema'}: legacy lifecycle = baseline statement log minus the enumerated approved additions`, { timeout: 180_000 }, async () => {
    const r = await capture({ tree: REPO, schema });
    assert.deepEqual(r.finalStates, golden.finalStates, 'legacy task outcomes changed');
    const { out, removed } = reduce(r.log, schema);
    const isRecoveryScan = ({ sql }) => sql.includes('AS deadline_passed') && sql.includes('FOR UPDATE SKIP LOCKED');
    const recoveryBaseline = golden.log.filter(isRecoveryScan);
    assert.ok(recoveryBaseline.length > 0, 'baseline must include an ordinary recovery scan');
    assert.deepEqual(r.log.filter(isRecoveryScan), recoveryBaseline.map(({ sql, ...entry }) => ({
      ...entry, sql: sql.replace('WHERE tenant_id=$1 AND', `WHERE tenant_id=$1${REWRITES[1]} AND`),
    })), 'ordinary recovery must preserve its SQL and four bindings without a task filter');

    assert.ok(r.log.length > golden.log.length, 'expected the approved additions to be present (the comparison would otherwise be vacuous)');
    assert.equal(out.length, golden.log.length, `statement count differs after removing approved additions (${r.log.length} -> ${out.length} vs baseline ${golden.log.length})`);
    for (let i = 0; i < out.length; i += 1) assert.deepEqual(out[i], golden.log[i], `statement ${i} differs from the baseline`);
    const claims = golden.log.filter((e) => e.sql.startsWith('WITH candidate AS')).length;
    assert.ok(claims >= 3);
    console.log(`C1_SUMMARY ${JSON.stringify({ schema, candidateStatements: r.log.length, baselineStatements: golden.log.length, approvedAdditionsRemoved: removed.length, claimStatementsRewritten: claims })}`);
  });
}
