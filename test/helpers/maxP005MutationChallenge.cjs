#!/usr/bin/env node
'use strict';

/**
 * MAX-P0-005 PR-B2-R1 guard-removal mutation challenge (R2: 41 applicable mutants M01-M02, M04-M42; M03 retired as equivalent) (developer tool, NOT part of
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
  cProg: T('maxP005PackageCProgressionPostgres.test.js'),
  cCorr: T('maxP005PackageCCorrectionPostgres.test.js'),
  cConc: T('maxP005PackageCConcurrencyPostgres.test.js'),
  cSchema: T('maxP005PackageCSchemaPostgres.test.js'),
  cLimits: T('maxP005PackageCR1LimitsPostgres.test.js'),
  cAcc: T('maxP005PackageCR1AcceptancePostgres.test.js'),
  cSeeded: T('maxP005PackageCR1SeededConcurrencyPostgres.test.js'),
  cCrash: T('maxP005PackageCR1CrashPostgres.test.js'),
  cC1: T('maxP005PackageCC1LegacyStatementLogPostgres.test.js'),
  cR2: T('maxP005PackageCR2ReviewRegressionPostgres.test.js'),
  cSurv: T('maxP005PackageCR2SurvivorsPostgres.test.js'),
  dVer: T('maxP005PackageDVerificationPostgres.test.js'),
  dSchema: T('maxP005PackageDSchemaPostgres.test.js'),
  dStruct: T('maxP005PackageDStructure.test.js'),
  unit: 'packages/max/tests/objectiveProgression.test.js',
  vUnit: 'packages/max/tests/objectiveVerification.test.js',
  dRem: T('maxP005PackageDRemediationPostgres.test.js'),
};
const ALL = Object.values(SUITES);

const STORE = 'services/maxReliability/durableExecutionOwnership.js';
const LEDGER = 'services/maxReliability/externalActionLedger.js';
const MIGRATION = 'migrations/2026-11-29-max-p0-005-package-b-durable-admission.sql';
const READONLY = 'services/maxReliability/objectiveReadOnly.js';
const C1M = 'migrations/2026-12-02-max-p0-005-package-c-graph-progression.sql';
const C2M = 'migrations/2026-12-03-max-p0-005-package-c-corrections.sql';
const PROG = 'packages/max/objectiveOrchestration/ObjectiveProgression.js';
const CORR = 'packages/max/objectiveOrchestration/ObjectiveCorrection.js';
const VERIF = 'packages/max/objectiveOrchestration/ObjectiveVerification.js';
const RDR = 'services/maxReliability/objectiveVerificationReader.js';
const D1M = 'migrations/2026-12-05-max-p0-005-package-d-verification.sql';
const DELEGATION = 'packages/max/specialistDelegation/index.js';
const ADAPTER = 'packages/max/objectiveOrchestration/ObjectiveTaskAdmission.js';
const READER = 'services/maxReliability/objectiveEvidenceReader.js';

// [id, file, find, replace, suites, guard]
const MUTANTS = [
  ['M01', STORE, "if (!C.enabled(process.env)) throw error('objective_admission_disabled'", "if (false) throw error('objective_admission_disabled'", ['r1', 'admission'], 'store flag check'],
  ['M02', STORE, "decision.authorized !== true || typeof decision.policy", "false || typeof decision.policy", ['r1'], 'denied decision with a policy string'],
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
  ["M37", MIGRATION, "    IF NEW.execution_scope->>'kind' = 'objective_orchestration' AND NEW.execution_scope->>'role' IN ('step','verifier') THEN", "    IF false THEN", ["schema"], "R2 reviewer mutant N04: child trigger: orphan objective child"],
  ["M38", STORE, "scope.role !== 'root' || scope.missionOwnership !== 'none'\n          || !root.immutable_input || String(root.immutable_input.objectiveId) !== String(root.objective_id) || !root.immutable_input.contract) {\n          throw error('objective_plan_root_invalid', 'Plans are admitted", "scope.role !== 'root'\n          || !root.immutable_input || String(root.immutable_input.objectiveId) !== String(root.objective_id) || !root.immutable_input.contract) {\n          throw error('objective_plan_root_invalid', 'Plans are admitted", ["r1"], "R2 reviewer mutant N11: root missionOwnership none"],
  ["M39", STORE, "        if (root.state !== STATES.QUEUED || root.mission_id !== null || !root.objective_id\n          || root.specialist !== 'max_objective' || !root.execution_scope || root.execution_scope.role !== 'root') {", "        if (false) {", ["r1"], "R2 reviewer mutant N12: intervention: canonical queued root"],
  ["M40", STORE, "      if (isVerifier) { if (selection.internal !== true) bad('child_selection'); }", "      if (isVerifier) { }", ["r1"], "R2 reviewer mutant N18: verify: verifier internal selection"],
  ["M41", STORE, "      try { X.verifyContextResult({ status: 'sufficient', admissible: true, snapshot: input.contextSnapshot }, { tenantId, objectiveId, rootTaskId, contract }); } catch (_) { bad('child_context_integrity'); }", "", ["r1"], "R2 reviewer mutant N20: verify: context snapshot integrity"],
  ["M42", STORE, "      if (C.canonical(row.execution_scope) !== C.canonical(child.executionScope)) bad('child_scope');", "", ["r1"], "R2 reviewer mutant N23: verify: child scope"],
  // ---- Package C (graph progression) ----
  ["M43", C1M, "IF current_setting('max_p005.objective_verdict', true) IS DISTINCT FROM NEW.id::text OR OLD.state <> 'awaiting_verification' THEN", "IF false THEN", ["cProg"], "C: reported is not verified (completion needs the verdict capability)"],
  ["M44", STORE, "if (!source || source.trusted !== true || String(source.id) !== sourceId || typeof source.verify !== 'function') {", "if (!source) {", ["cProg"], "C: verdict source must be a registered, trusted source"],
  ["M45", STORE, "        try { PV.assertBinding(verdict, expected); }", "        try { void expected; }", ["cProg"], "C: verdict binding to tenant/objective/root/task/result/source"],
  ["M46", CORR, "if (!plain(budget) || budget.allowed !== true) return", "if (false) return", ["cCorr"], "C: correction budget gate is default-deny"],
  ["M47", CORR, "if (!c.trusted) return { eligible: false, decision: 'ineligible_untrusted'", "if (false) return { eligible: false, decision: 'ineligible_untrusted'", ["cProg", "cCorr"], "C: untrusted failure classification escalates"],
  ["M48", C1M, "IF current_setting('max_p005.objective_root_aggregation', true) IS DISTINCT FROM NEW.id::text THEN", "IF false THEN", ["cProg"], "C: root completes only through verified aggregation"],
  ["M49", C1M, "IF NEW.ownership_token IS NOT NULL OR NEW.lease_expires_at IS NOT NULL OR NEW.state IN ('claimed','running','awaiting_verification') THEN", "IF false THEN", ["cProg"], "C: objective root is administered, never leased (U1)"],
  ["M50", C1M, "IF live_children > 0 THEN RAISE EXCEPTION 'MAX-P0-005 C: a terminal objective root requires terminal children'; END IF;", "", ["cProg"], "C: terminal root requires terminal children"],
  ["M51", C1M, "IF sup.state <> 'failed' THEN RAISE EXCEPTION", "IF false THEN RAISE EXCEPTION", ["cProg"], "C: only a failed step can be superseded"],
  ["M52", STORE, "if (rep.specialist !== head.specialist || rep.mission_id !== null", "if (rep.mission_id !== null", ["cCorr"], "C: replay validation of correction specialist binding"],
  // ---- Package C-R1 (R1-A attempts/replay, R1-B limits, R1-C atomicity, R1-D legacy statement log)
  ["M53", STORE, "if (attempt >= maxAttempts) return exhaust(attempt);", "if (false) return exhaust(attempt);", ["cLimits", "cSeeded"], "C-R1: the Nth failed verification attempt escalates (verification.maxAttempts)"],
  ["M54", STORE, "if (attemptKey && attemptRows.some((r) => r.detail && r.detail.attemptKey === attemptKey)) {", "if (false) {", ["cLimits"], "C-R1: an identical attemptKey never consumes a second attempt"],
  ["M55", STORE, "if (task.state !== expectTo) throw inconsistent('task_state_mismatch');", "", ["cLimits"], "C-R1: verdict replay validates the persisted task state"],
  ["M56", STORE, "if (d.rootTaskId !== rootTaskId) throw inconsistent('root_mismatch');", "", ["cLimits"], "C-R1: verdict replay validates the root binding"],
  ["M57", STORE, "if (prior.from_state !== STATES.AWAITING_VERIFICATION || prior.to_state !== expectTo) throw inconsistent('transition_mismatch');", "", ["cLimits"], "C-R1: verdict replay validates the recorded transition"],
  ["M58", STORE, "if (JSON.stringify(task.evidence_refs) !== JSON.stringify(d.evidenceRefs)) throw inconsistent('evidence_mismatch');", "", ["cLimits"], "C-R1: verdict replay validates the recorded evidence"],
  ["M59", STORE, "} else if (d.resultFingerprint !== PV.resultFingerprint(task.result_ref, task.evidence_refs)) throw inconsistent('result_mismatch');", "}", ["cLimits"], "C-R1: verdict replay validates the result fingerprint"],
  ["M60", STORE, "if (!src || src.trusted !== true || String(src.id) !== sourceId) throw error('objective_verdict_source_untrusted'", "if (false) throw error('objective_verdict_source_untrusted'", ["cLimits"], "C-R1: verdict replay re-checks the source is still trusted"],
  ["M61", CORR, "|| family.replansUsed >= family.maxReplans) return { eligible: false, decision: 'ineligible', reason: 'replan_limit_reached'", ") return { eligible: false, decision: 'ineligible', reason: 'replan_limit_reached'", ["cLimits", "unit"], "C-R1: maxReplans is enforced (including zero)"],
  ["M62", CORR, "family.lifetimeChildren >= family.maxSteps + family.maxReplans) return", "false) return", ["unit"], "C-R1: lifetime tasks <= maxSteps + maxReplans (defence in depth; unreachable through the store while the replan bound holds)"],
  ["M63", CORR, "if (!Number.isSafeInteger(family.maxReplans) || ", "if (", ["unit"], "C-R1: a missing maxReplans fails closed"],
  ["M64", STORE, "maxReplans: Number(contract.plan.maxReplans), replansUsed: family.next.size };", "maxReplans: Number(contract.plan.maxReplans), replansUsed: 0 };", ["cLimits"], "C-R1: replans are counted from durable supersession rows under the root lock (requestCorrection)"],
  ["M65", STORE, "AND dep.state <> 'completed')`;", "AND dep.state NOT IN ('completed','failed'))`;", ["cC1"], "C-R1/C-1: legacy readiness SQL is statement-identical to the baseline"],
  ["M66", STORE, "await db.query(\"SELECT set_config('max_p005.objective_verdict', '', true)\");", "await db.query(\"SELECT set_config('max_p005.objective_verdict', '', true)\"); await db.query('COMMIT'); await db.query('BEGIN');", ["cCrash"], "C-R1: verdict application is one atomic transaction (an interior COMMIT leaves a partial state)"],
  ["M67", STORE, "if (attemptRows.length >= maxAttempts) {", "if (false) {", ["cLimits"], "C-R1: recorded attempts at the bound escalate without consulting the source"],
  // ---- Package C-R2 (F-1 active child limit, F-2 canonical verifier, V1 deadline, survivor assertions) ----
  ["M68", CORR, "family.activeChildren + 1 > family.maxChildren", "family.lifetimeChildren + 1 > family.maxChildren", ["cR2", "unit"], "C-R2 F-1: maxChildren counts ACTIVE children (pure eligibility)"],
  ["M69", C2M, "    IF active_count >= max_children THEN", "    IF child_count >= max_children THEN", ["cR2"], "C-R2 F-1: DB guard active limit counts non-terminal children only"],
  ["M70", C2M, "    IF child_count >= max_steps + max_replans THEN", "    IF false THEN", ["cR2"], "C-R2 F-1: DB guard lifetime bound maxSteps + maxReplans"],
  ["M71", STORE, "      AND ${t}.specialist='max_objective_verifier' AND ${t}.parent_task_id IS NOT NULL", "      AND ${t}.parent_task_id IS NOT NULL", ["cR2"], "C-R2 F-2: canonical verifier specialist (SQL claim)"],
  ["M72", STORE, "      AND ${t}.immutable_input->>'planFingerprint' IS NOT NULL\n      AND ${t}.immutable_input->>'planFingerprint' = (SELECT ev.detail->>'planFingerprint' FROM max_durable_execution_task_events ev\n          WHERE ev.tenant_id=${t}.tenant_id AND ev.task_id=${t}.parent_task_id AND ev.event='objective_plan_admitted' ORDER BY ev.id LIMIT 1))`;", "      AND ${t}.immutable_input->>'planFingerprint' IS NOT NULL)`;", ["cR2"], "C-R2 F-2: verifier plan binding (SQL claim)"],
  ["M73", STORE, "          AND dep.parent_task_id=${t}.parent_task_id AND coalesce(dep.execution_scope->>'kind','')='objective_orchestration' AND coalesce(dep.execution_scope->>'role','')='step')", "          )", ["cR2"], "C-R2 F-2: verifier waits only on an objective STEP of its own root (SQL claim)"],
  ["M74", STORE, "OR (dep.state='awaiting_verification' AND coalesce(q.requirement,'required')='required' AND ${CANONICAL_VERIFIER_SQL(t)}", "OR (dep.state='awaiting_verification' AND ${CANONICAL_VERIFIER_SQL(t)}", ["cR2"], "C-R2 F-2: verifier exception requires a REQUIRED edge (SQL claim)"],
  ["M75", PROG, "const verifier = isCanonicalVerifier(family, task);", "const verifier = isVerifier(task);", ["unit"], "C-R2 F-2: pure dependency evaluation uses the canonical verifier, not the role"],
  ["M76", STORE, "        const ordering = await verifierOrdering(db, fam, task);\n        if (ordering) throw", "        const ordering = null;\n        if (ordering) throw", ["cR2"], "C-R2 F-2: verifier verdict requires verified required predecessors"],
  ["M77", STORE, "if ((await last(id)) > mine) return", "if (false) return", ["cR2"], "C-R2 F-2: a verifier report older than its predecessor's is stale"],
  ["M78", STORE, "            if (ord && ord.code === 'objective_verifier_predecessor_unverified') throw inconsistent(ord.reason);", "", ["cR2"], "C-R2 F-2: replay of a verifier verdict re-checks its predecessors"],
  ["M79", STORE, "if (late && late.late === true) {", "if (false) {", ["cR2"], "C-R2 V1: a verdict after the task deadline escalates, never completes"],
  ["M81", STORE, "const finalState = afterDispatch ? STATES.ESCALATED : to;", "const finalState = to;", ["cSurv"], "C-R2 X05: a possibly dispatched task is escalated, never cancelled"],
  ["M82", STORE, "if (TERMINAL.includes(fam.root.state)) throw error('durable_task_state_conflict', 'The objective is terminal.');", "", ["cSurv"], "C-R2 X07: no verdict under a terminal root"],
  ["M83", STORE, "        if (anyIn(actions, UNRESOLVED_ACTION_STATES)) throw error('durable_task_external_action_unresolved', 'Task has an external action requiring reconciliation.', { actionStates: actions });\n        // C-R2 V1", "        // C-R2 V1", ["cSurv"], "C-R2 X08: an unresolved external action blocks the verification attempt"],
  ["M84", CORR, "chain.ordinal >= MAX_CORRECTIONS_PER_STEP || chain.ordinal >= family.maxRetries", "chain.ordinal >= MAX_CORRECTIONS_PER_STEP", ["cSurv"], "C-R2 X10: per-step correction bound is min(3, maxRetries)"],
  ["M85", STORE, "if (n > Math.min(PC.MAX_CORRECTIONS_PER_STEP, Number(contract.plan.maxRetries))) bad('correction_limit');", "", ["cSurv"], "C-R2 X12: replay per-step correction limit"],
  ["M86", STORE, "if (family.decided.has(taskId)) throw error('objective_correction_ineligible', 'An irreversible ineligible decision exists for this step.', { reason: family.decided.get(taskId) });", "", ["cSurv"], "C-R2 X13: a persisted ineligible decision blocks later correction"],
  ["M87", STORE, "if (overdue) {\n          await terminateObjective", "if (false) {\n          await terminateObjective", ["cSurv"], "C-R2 X14: objective deadline escalation"],
  ["M88", C1M, "IF max_retries IS NULL OR NEW.ordinal > LEAST(3, max_retries) THEN", "IF false THEN", ["cSurv"], "C-R2 X15: DB supersession per-step limit"],
  ["M89", C1M, "IF rep.accepted_at < sup.accepted_at THEN RAISE EXCEPTION 'MAX-P0-005 C: a replacement cannot predate the task it supersedes'; END IF;", "", ["cSurv"], "C-R2 X17: DB replacement cannot predate the superseded task"],
  ["M90", STORE, "else if (task.state === STATES.AWAITING_VERIFICATION) { decision = 'escalated'; reason = 'verification_deadline_exceeded'; }", "", ["cSurv"], "C-R2 X20: recovery verification-deadline decision"],
  ["M91", STORE, "const root = (await db.query(`SELECT * FROM max_durable_execution_tasks WHERE id=$1 AND tenant_id=$2 FOR UPDATE ${skipLocked ? 'SKIP LOCKED' : ''}`, [rootId, tenantId])).rows[0];", "const root = (await db.query(`SELECT * FROM max_durable_execution_tasks WHERE id=$1 AND tenant_id=$2 FOR UPDATE`, [rootId, tenantId])).rows[0];", ["cSurv"], "C-R2 X22: recovery skips (never waits on) a busy family"],
  ["M92", STORE, "const CLAIMABLE = [STATES.QUEUED];", "const CLAIMABLE = [STATES.QUEUED, STATES.RECOVERY_REQUIRED];", ["cSurv"], "C-R2 V01: legacy claim eligibility (param value the statement log cannot see)"],
  ["M93", STORE, "const MAX_RETRY_BUDGET = 100;", "const MAX_RETRY_BUDGET = 7;", ["cSurv"], "C-R2 V03: legacy retry ceiling"],
  ["M94", STORE, "await propagateDependencyFailure(db, o.tenantId, o.taskId, escalationReason || 'dependency_failed');", "await propagateDependencyFailure(db, o.tenantId, o.taskId, 'dependency_cancelled');", ["cSurv"], "C-R2 V02: legacy dependent reason after an upstream failure"],
  ["M95", STORE, "else if (task.state === STATES.AWAITING_VERIFICATION) reason = 'verification_deadline_exceeded';", "else if (task.state === STATES.AWAITING_VERIFICATION) reason = 'deadline_exceeded';", ["cSurv"], "C-R2 X20: recoverExpired verification-deadline reason"],
  // ---- Package D (D-A) verification lifecycle: M96+ (inherited M43-M95 are unchanged) ----
  ["M96", D1M, "AND OLD.deadline_at IS NOT NULL AND OLD.deadline_at <= clock_timestamp() THEN", "AND false THEN", ["dVer"], "D-9/N-1: DB trigger refuses a late completion or failure"],
  ["M97", STORE, "if (lateFirst) return lateFirst;", "", ["dVer", "cR2"], "D-2: a passed deadline is decided before any source runs"],
  ["M98", STORE, "if (!auth.ok && auth.code === 'source_not_authorized') throw error(", "if (false) throw error(", ["dVer"], "refinement 2: a registered source must be authorized per kind and predicate"],
  ["M99", STORE, "if (lastNext && gateMs < lastNext)", "if (false)", ["dVer"], "refinement 3: an early call is not_due and consumes no attempt"],
  ["M100", STORE, "if (sameKey) { // the same attempt identity", "if (false) { // the same attempt identity", ["dVer"], "refinement 3: the same attempt identity never consumes a second attempt"],
  ["M101", VERIF, "if (r.kind !== req.kind) {", "if (false) {", ["dVer"], "refinement 2: kind mismatch is demoted by the store"],
  ["M102", VERIF, "else if (outcome === 'verified' && rank(r.level) < rank(req.requiredLevel)) {", "else if (false) {", ["dVer"], "refinement 4: observed evidence cannot satisfy a higher level"],
  ["M103", VERIF, "const PRECEDENCE = Object.freeze(['contradicted', 'unverifiable', 'error', 'pending', 'verified']);", "const PRECEDENCE = Object.freeze(['contradicted', 'unverifiable', 'pending', 'error', 'verified']);", ["dVer"], "aggregation precedence"],
  ["M104", RDR, "return Math.min(Math.floor(n), HARD_MAX_TIMEOUT_MS);", "return Math.floor(n);", ["dVer"], "D-11: source runtime hard maximum"],
  ["M105", RDR, "(t.id = $2::uuid OR t.parent_task_id = $2::uuid) LIMIT 1`,", "$2::uuid IS NOT NULL LIMIT 1`,", ["dVer", "dRem"], "refinement 5: reads are family-scoped (behavioural: a foreign same-tenant task reads as empty; formerly an incidental SQL parameter-error kill)"],
  ["M106", STORE, "if (input.attemptKey == null) throw error('objective_attempt_key_required'", "if (false) throw error('objective_attempt_key_required'", ["dVer"], "refinement 3: stable attempt identity is required"],
  ["M107", STORE, "const evName = agg.outcome === 'pending' ? 'objective_verification_pending' : 'objective_verification_error';", "const evName = 'objective_verification_error';", ["dVer"], "pending is its own durable observation"],
  ["M108", STORE, "if (!sched.window) { // D-6", "if (false) { // D-6", ["dVer"], "D-6: no pending without a meaningful re-observation window"],
  ["M109", STORE, "if (JSON.stringify(got) === JSON.stringify(want)) return null;", "return null;", ["dVer"], "refinement 6: a refresh is bound to the exact current predecessors"],
  ["M110", STORE, "if (!ev.detail || ev.detail.attemptKey !== attemptKey) continue;", "if (!ev.detail) continue;", ["dVer", "dRem"], "N-2: only the same call replays a decided exhaustion or no-window decision (the deadline is task-wide, D-11)"],
  ["M111", STORE, "contractFingerprint: cFp, effectiveFingerprint: eFp };\n        let agg;", "};\n        let agg;", ["dVer"], "D-7: verdict is bound to the contract and the effective predecessors"],
  ["M112", STORE, "            V.validateSourceOutput(out);\n", "", ["dVer"], "refinement 2: a source supplies observations only"],
  ["M113", STORE, "        const lateAfter = await escalateIfLate(db, fam, task, { sourceId, rootTaskId, phase: 'after_source', attemptKey });\n        if (lateAfter) return lateAfter;", "", ["dVer"], "D-2: every late outcome loses to the deadline"],
  ["M114", STORE, "AND state='awaiting_verification' AND (deadline_at IS NULL OR deadline_at > clock_timestamp()) RETURNING *`, [taskId, tenantId, JSON.stringify(agg.evidenceRefs)])).rows[0];", "AND state='awaiting_verification' RETURNING *`, [taskId, tenantId, JSON.stringify(agg.evidenceRefs)])).rows[0];", ["dVer", "dSchema"], "N-1: in-statement deadline predicate (defence in depth with the trigger)"],
  // ---- Package D-A review remediation (F1-F6, hardening): M115+ ----
  ["M115", STORE, "catch (cause) { fault = cause && cause.code === 'verification_source_timeout' ? 'source_timeout' : 'source_failed'; }", "catch (cause) { throw cause; }", ["dRem", "dVer"], "F1: a thrown or timed-out source is a durable attempt"],
  ["M116", STORE, "} catch (cause) { fault = /binding/i.test(String(cause && cause.code)) ? 'binding_invalid' : 'source_output_invalid'; }", "} catch (cause) { throw cause; }", ["dRem", "dVer"], "F1: a malformed or mis-bound output is a durable attempt"],
  ["M117", STORE, "'A read-only verification connection was not available; nothing was changed.', { cause, retryable: true });", "'A read-only verification connection was not available; nothing was changed.', { cause, retryable: false });", ["dRem"], "F2: reader unavailability is retryable"],
  ["M118", RDR, "if (expired) { try { c.release(); }", "if (false) { try { c.release(); }", ["dRem"], "F2: a late reader connection is released, never leaked"],
  ["M119", STORE, "    if (deadlineState) {\n      if (!own.length", "    if (false) {\n      if (!own.length", ["dRem", "dVer"], "F3: a deadline decision is replayed task-wide, from any path"],
  ["M120", STORE, "if (Number(d.attempt) !== rows.indexOf(row) + 1) throw inconsistentReplay('attempt_sequence_mismatch');", "", ["dRem"], "F4: replayed attempt sequence is validated"],
  ["M121", STORE, "if (d.resultFingerprint !== PV.resultFingerprint(task.result_ref, task.evidence_refs)) throw inconsistentReplay('result_mismatch');", "", ["dRem"], "F4: replayed result fingerprint is validated"],
  ["M122", STORE, "if (d.contractFingerprint !== cFp) throw inconsistentReplay('contract_mismatch');", "", ["dRem"], "F4: replayed contract fingerprint is validated"],
  ["M123", STORE, "validateAttemptReplay(attemptRows, same, { sourceId: null, rootTaskId, maxAttempts, task, cFp: null, refresh: true });", "", ["dRem"], "F4: a refresh replay is validated"],
  ["M124", STORE, "        const decided = await decisionReplay(db, fam, task, refreshKey);\n        if (decided) return { refreshed: false, ...decided };", "", ["dRem"], "F3: refresh replays an escalation decision"],
  ["M125", STORE, "attempts: attempt, maxAttempts, attemptKey: refreshKey } });\n          return { refreshed: false, noWindow", "attempts: attempt, maxAttempts } });\n          return { refreshed: false, noWindow", ["dRem"], "F3: the refresh no-window decision records its call identity"],
  ["M126", STORE, "effective: frozenCopy(inputs),", "effective: inputs,", ["dRem"], "hardening: the verifier context is deeply frozen (effective inputs)"],
  ["M127", STORE, "task: frozenCopy({ id: String(task.id)", "task: ({ id: String(task.id)", ["dRem"], "hardening: the verifier context is deeply frozen (task)"],
  ["M128", RDR, "frozenCopy(r)));", "({ ...r })));", ["dRem"], "hardening: read rows are deeply frozen"],
  ["M129", RDR, "if (++reads > MAX_READS) throw", "if (false) throw", ["dRem"], "F5: the 65th read is rejected"],
  ["M130", VERIF, "if (JSON.stringify(detail).length <= max) return detail;", "return detail;", ["vUnit"], "hardening: event payloads are bounded"],
  ["M131", STORE, "else if (!String(cg.rows[0].prosrc).includes('guard-version: r3'))", "else if (false)", ["dSchema"], "C2 r3 readiness is inspected"],
  ["M132", D1M, "IF NOT EXISTS (SELECT 1 FROM pg_proc WHERE proname = 'max_p005_objective_child_guard' AND prosrc LIKE '%guard-version: r3%') THEN", "IF false THEN", ["dSchema"], "C2 r3 readiness gates the migration"],
];

// Mutants proven EQUIVALENT on the public surface and therefore not counted as
// kills or survivors. M03 (R1) removed the tenant comparison inside
// trustedAuthorization, but trustedAuthorization is internal and both public
// callers (admitObjectivePlan, recordObjectiveIntervention) perform the identical
// actor-tenant check, with the same `tenantId`, before calling it; M35/M36 remove
// those callers' checks and are killed. test/maxP005PackageBStructure.test.js pins
// that both caller pre-checks exist and precede the call.
const EQUIVALENT = [
  { id: 'M133', guard: 'applyVerdict final stale-input revalidation (fault = stale_inputs): unreachable while the family transaction holds the root and every child row lock (F1-4 proves a concurrent writer blocks until the verdict commits); kept as defence in depth. Retired from the kill count, not from the code.' },
  { id: 'M80', guard: 'replay active-child limit: unreachable once every correction supersedes a FAILED (terminal) task of an admitted step, so active children <= plan children <= maxChildren (plan admission); kept as defence in depth' },
  { id: 'M03', guard: 'trustedAuthorization actor-tenant binding (redundant with both callers\' identical pre-check)' },
];

const args = process.argv.slice(2);
const only = (args.includes('--only') ? args[args.indexOf('--only') + 1].split(',') : null);
const jsonOut = args.includes('--json') ? args[args.indexOf('--json') + 1] : null;

const originals = new Map();
function restoreAll() { for (const [file, text] of originals) fs.writeFileSync(path.join(ROOT, file), text); originals.clear(); }
process.on('SIGINT', () => { restoreAll(); process.exit(130); });
process.on('SIGTERM', () => { restoreAll(); process.exit(143); });

function run(files) {
  const r = spawnSync(process.execPath, ['--test', ...files], { cwd: ROOT, encoding: 'utf8', timeout: 1_700_000, maxBuffer: 256 * 1024 * 1024, env: { ...process.env, MAX_P005_MUTATION_RUN: '1', R1C_SEEDS: process.env.R1C_SEEDS || '60' } });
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
console.log(`\n${results.length - survivors.length}/${results.length} applicable mutants killed; survivors/invalid: ${survivors.map((s) => `${s.id}:${s.outcome}`).join(', ') || 'none'}`);
console.log(`equivalent mutants retired (not counted): ${EQUIVALENT.map((e) => e.id).join(', ') || 'none'}`);
if (jsonOut) fs.writeFileSync(jsonOut, JSON.stringify(results, null, 2));
process.exit(survivors.length ? 1 : 0);
