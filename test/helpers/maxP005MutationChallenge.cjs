#!/usr/bin/env node
'use strict';

/**
 * MAX-P0-005 PR-B2-R1 guard-removal mutation challenge (developer tool, NOT part of
 * any CI lane: it rewrites production files temporarily and takes minutes).
 *
 *   node test/helpers/maxP005MutationChallenge.cjs [--only M01,M07] [--json out.json]
 *
 * Each mutant weakens exactly ONE guard (an exact, single-occurrence text
 * replacement). The suites named for the mutant run first; a mutant that
 * survives them is re-run against the whole Package B suite set before it is
 * declared a survivor. A mutant is KILLED when any suite fails (non-zero exit).
 * Every file is restored from an in-memory copy in a finally block and again on
 * SIGINT/SIGTERM. Run it as a non-root user (the suites start disposable
 * PostgreSQL instances).
 */
const fs = require('node:fs');
const path = require('node:path');
const { spawnSync } = require('node:child_process');

const ROOT = path.join(__dirname, '..', '..');
const T = (f) => `test/${f}`;
const SUITES = {
  admission: T('maxP005PackageBAdmissionPostgres.test.js'),
  plan: T('maxP005PackageBObjectivePlanPostgres.test.js'),
  structure: T('maxP005PackageBStructure.test.js'),
  evidence: T('maxP005PackageBR1EvidencePostgres.test.js'),
  r1: T('maxP005PackageBR1AdmissionPostgres.test.js'),
  schema: T('maxP005PackageBR1SchemaPostgres.test.js'),
  conc: T('maxP005PackageBR1ConcurrencyPostgres.test.js'),
  pkgA: T('maxP005PackageAReviewRegressionPostgres.test.js'),
};
const ALL = Object.values(SUITES);

const STORE = 'services/maxReliability/durableExecutionOwnership.js';
const LEDGER = 'services/maxReliability/externalActionLedger.js';
const MIGRATION = 'migrations/2026-11-29-max-p0-005-package-b-durable-admission.sql';
const READONLY = 'services/maxReliability/objectiveReadOnly.js';
const DELEGATION = 'packages/max/specialistDelegation/index.js';
const ADAPTER = 'packages/max/objectiveOrchestration/ObjectiveTaskAdmission.js';
const READER = 'services/maxReliability/objectiveEvidenceReader.js';

// [id, file, find, replace, suites, guard]
const MUTANTS = [
  ['M01', STORE, "if (!C.enabled(process.env)) throw error('objective_admission_disabled'", "if (false) throw error('objective_admission_disabled'", ['r1', 'admission'], 'store flag check'],
  ['M02', STORE, "decision.authorized !== true || typeof decision.policy", "false || typeof decision.policy", ['r1'], 'denied decision with a policy string'],
  ['M03', STORE, "if (!actor || !actor.id || !actor.authorizedTenantId || String(actor.authorizedTenantId) !== tenantId) {\n    throw error('objective_admission_unauthorized', 'A tenant-bound actor is required.');", "if (!actor || !actor.id || !actor.authorizedTenantId) {\n    throw error('objective_admission_unauthorized', 'A tenant-bound actor is required.');", ['r1'], 'trustedAuthorization actor-tenant binding'],
  ['M04', STORE, "if (decision.tenantId !== undefined && String(decision.tenantId) !== tenantId) throw", "if (false) throw", ['r1'], 'decision tenant binding'],
  ['M05', STORE, "if (objectiveRow.status !== 'active') throw", "if (false) throw", ['r1'], 'objective active check'],
  ['M06', STORE, "if (!budget.allowed) throw error('planning_attempts_exhausted'", "if (false) throw error('planning_attempts_exhausted'", ['r1', 'conc'], 'admission budget check'],
  ['M07', STORE, "if (C.canonical(offeredEvidence) !== C.canonical(", "if (false && C.canonical(offeredEvidence) !== C.canonical(", ['evidence', 'admission'], 'offered-plan evidence must equal the store-derived evidence'],
  ['M08', STORE, "await db.query(\"SELECT set_config('max_p005.objective_admission', $1, true)\", [rootTaskId]);", "await db.query('SELECT 1');", ['admission', 'r1'], 'admission GUC for the marker guard'],
  ['M09', STORE, "if (root.state !== STATES.QUEUED || root.ownership_token !== null) {", "if (false) {", ['r1'], 'queued unowned root check'],
  ['M10', STORE, "          await verifyAdmittedPlan(db, tenantId, root, contract, detail);\n          let offered;", "          let offered;", ['r1'], 'replay verification inside admission'],
  ['M11', STORE, "    await verifyAdmittedPlan(pool, tenantId, root, contract, r.rows[0].detail);\n    return { ...r.rows[0].detail", "    return { ...r.rows[0].detail", ['r1'], 'getObjectivePlan verification'],
  ['M12', STORE, "if (typeof key !== 'string' || !allowed.includes(key)) {", "if (false) {", ['admission', 'r1'], 'unknown/caller-asserted key rejection'],
  ['M13', STORE, "  if (isInfrastructureFailure(err)) {\n    return error('objective_admission_infrastructure_failure'", "  if (false) {\n    return error('objective_admission_infrastructure_failure'", ['conc'], 'infrastructure failure classification'],
  ['M14', STORE, "        await assertObjectivePlanInvariant(db);\n        const authorization = await trustedAuthorization(db, actor, tenantId);", "        const authorization = await trustedAuthorization(db, actor, tenantId);", ['schema'], 'schema invariant check before admission'],
  ['M15', STORE, "    client.on('error', onClientError);\n    try {\n      await client.query('BEGIN');", "    try {\n      await client.query('BEGIN');", ['conc'], 'client error listener (process crash on terminated backend)'],
  ['M16', LEDGER, "|| (owner.rows[0].parent_objective_root === true && !owner.rows[0].task_mission_id);", "|| false;", ['schema'], 'ledger parentage classification'],
  ['M17', LEDGER, "(owner.rows[0].task_parent_id != null && !owner.rows[0].task_mission_id && owner.rows[0].bound_delegation === true)", "false", ['schema'], 'ledger bound-delegation classification'],
  ['M18', LEDGER, "(owner.rows[0].task_objective_id != null && !owner.rows[0].task_mission_id)", "false", ['schema', 'admission'], 'ledger objective-binding classification'],
  ['M19', MIGRATION, "'provider_acknowledged','verified')", "'provider_acknowledged')", ['schema'], 'dispatch guard: verified state'],
  ['M20', MIGRATION, "OR (p.id IS NOT NULL AND t.mission_id IS NULL AND p.mission_id IS NULL AND p.objective_id IS NOT NULL", "OR (false AND t.mission_id IS NULL AND p.mission_id IS NULL AND p.objective_id IS NOT NULL", ['schema'], 'dispatch guard: parentage clause'],
  ['M21', MIGRATION, "OR (t.parent_task_id IS NOT NULL AND t.mission_id IS NULL AND t.immutable_input ? 'delegationId')", "OR false", ['schema'], 'dispatch guard: bound-delegation clause'],
  ['M22', MIGRATION, "OR (t.objective_id IS NOT NULL AND t.mission_id IS NULL)", "OR false", ['schema', 'admission'], 'dispatch guard: objective-binding clause'],
  ['M23', MIGRATION, "    RAISE EXCEPTION 'MAX-P0-005 B2: only objective children may hang off an objective root';", "    NULL;", ['r1', 'schema'], 'child guard: rogue child rejection'],
  ['M24', MIGRATION, "AND current_setting('max_p005.objective_admission', true) IS DISTINCT FROM (NEW.business_context->'objectiveStep'->>'rootTaskId') THEN", "AND false THEN", ['schema', 'r1'], 'marker guard: GUC binding'],
  ['M25', MIGRATION, "  IF NOT (OLD.business_context ? 'objectiveStep') AND NEW.business_context ? 'objectiveStep' THEN", "  IF false THEN", ['schema'], 'marker guard: no late marker'],
  ['M26', MIGRATION, "-- guard-version: r1\nBEGIN\n  IF NEW.task_id IS NOT NULL", "BEGIN\n  IF NEW.task_id IS NOT NULL", ['schema'], 'stale dispatch-guard body detection (guard-version marker)'],
  ['M27', MIGRATION, "'dispatch_attempted','outcome_unknown','provider_acknowledged','verified')\n     AND (TG_OP='INSERT' OR OLD.state IS DISTINCT FROM NEW.state)", "'dispatch_attempted','outcome_unknown','provider_acknowledged','verified')\n     AND false AND (TG_OP='INSERT' OR OLD.state IS DISTINCT FROM NEW.state)", ['schema'], 'dispatch guard: whole predicate'],
  ['M28', READONLY, "await client.query('BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY');", "await client.query('BEGIN ISOLATION LEVEL REPEATABLE READ');", ['admission', 'evidence'], 'genuine READ ONLY transaction (pool path)'],
  ['M29', READONLY, "await db.query('SET LOCAL transaction_read_only = on');", "await db.query('SELECT 1');", ['admission', 'r1'], 'genuine READ ONLY (transaction-client path)'],
  ['M30', DELEGATION, "if (opts.objectiveAdmission !== OBJECTIVE_ADMISSION) {", "if (false) {", ['r1'], 'delegation id/marker capability'],
  ['M31', ADAPTER, "if (!C.enabled(env)) return { enabled: false", "if (false) return { enabled: false", ['admission'], 'adapter flag check'],
  ['M32', READER, "if (!DOMAINS.includes(domain)) return { status: 'unavailable' };\n    return runReadOnly", "return runReadOnly", ['evidence'], 'evidence reader closed domains'],
 ['M33', STORE, "WHERE id::text=$1 AND tenant_id=$2 FOR SHARE", "WHERE id::text=$1 AND tenant_id=$2", ['conc'], 'objective row lock held for the admission transaction'],
  ['M34', STORE, "const root = await lockTask(db, tenantId, rootTaskId);\n        if (!root) throw error('durable_task_not_found', 'Objective root not found.');\n        const scope = root.execution_scope || {};", "const root = (await db.query('SELECT * FROM max_durable_execution_tasks WHERE id=$1 AND tenant_id=$2', [rootTaskId, tenantId])).rows[0] || null;\n        if (!root) throw error('durable_task_not_found', 'Objective root not found.');\n        const scope = root.execution_scope || {};", ['conc'], 'root row lock held for the admission transaction'],
  ['M35', STORE, "if (!actor || !actor.id || String(actor.authorizedTenantId) !== tenantId) {\n      throw error('objective_admission_unauthorized', 'A tenant-bound actor is required to admit an objective plan.');", "if (false) {\n      throw error('objective_admission_unauthorized', 'A tenant-bound actor is required to admit an objective plan.');", ['r1'], 'admit: fast-fail actor binding before any connection'],
  ['M36', STORE, "if (!input.actor || !input.actor.id || String(input.actor.authorizedTenantId) !== tenantId) {", "if (false) {", ['r1'], 'intervention: fast-fail actor binding before any connection'],
];

const args = process.argv.slice(2);
const only = (args.includes('--only') ? args[args.indexOf('--only') + 1].split(',') : null);
const jsonOut = args.includes('--json') ? args[args.indexOf('--json') + 1] : null;

const originals = new Map();
function restoreAll() { for (const [file, text] of originals) fs.writeFileSync(path.join(ROOT, file), text); originals.clear(); }
process.on('SIGINT', () => { restoreAll(); process.exit(130); });
process.on('SIGTERM', () => { restoreAll(); process.exit(143); });

function run(files) {
  const r = spawnSync(process.execPath, ['--test', ...files], { cwd: ROOT, encoding: 'utf8', timeout: 540_000, maxBuffer: 256 * 1024 * 1024, env: { ...process.env, MAX_P005_MUTATION_RUN: '1' } });
  const failed = (r.stdout.match(/^not ok .*/gm) || []).slice(0, 3).map((l) => l.slice(0, 140));
  return { status: r.status, signal: r.signal, failed };
}

const results = [];
try {
  const base = run(ALL);
  if (base.status !== 0) { console.error('BASELINE IS NOT GREEN; aborting', base.failed); process.exit(2); }
  console.log('baseline green across', ALL.length, 'suites');
  for (const [id, file, find, replace, suiteKeys, guard] of MUTANTS) {
    if (only && !only.includes(id)) continue;
    const abs = path.join(ROOT, file);
    const text = fs.readFileSync(abs, 'utf8');
    const count = text.split(find).length - 1;
    if (count !== 1) { results.push({ id, guard, outcome: 'INVALID', detail: `anchor occurs ${count} times` }); console.log(id, 'INVALID anchor count', count); continue; }
    originals.set(file, text);
    fs.writeFileSync(abs, text.replace(find, () => replace));
    let outcome; let detail; let phase = 'targeted';
    try {
      let r = run(suiteKeys.map((k) => SUITES[k]));
      if (r.status === 0) { phase = 'full'; r = run(ALL); }
      outcome = r.status === 0 ? 'SURVIVED' : 'KILLED';
      detail = r.failed;
    } finally { restoreAll(); }
    results.push({ id, guard, outcome, phase, detail });
    console.log(id, outcome, `(${phase})`, guard, detail && detail[0] ? `<- ${detail[0]}` : '');
  }
} finally { restoreAll(); }
const survivors = results.filter((r) => r.outcome !== 'KILLED');
console.log(`\n${results.length - survivors.length}/${results.length} killed; survivors/invalid: ${survivors.map((s) => `${s.id}:${s.outcome}`).join(', ') || 'none'}`);
if (jsonOut) fs.writeFileSync(jsonOut, JSON.stringify(results, null, 2));
process.exit(survivors.length ? 1 : 0);
