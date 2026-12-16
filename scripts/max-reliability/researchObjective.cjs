#!/usr/bin/env node
'use strict';

/**
 * MAX-P0-006 -- operator-run Anchor Cleaning (Tenant 10) research objective. Never scheduled, never started by server.js.
 *
 *   node scripts/max-reliability/researchObjective.cjs --plan                                   # read-only preflight (default)
 *   node scripts/max-reliability/researchObjective.cjs --create --confirm-tenant 10 --operator <user-id>
 *   node scripts/max-reliability/researchObjective.cjs --drive --objective <rootId> --confirm-tenant 10   # long-lived loop; sleeps to the persisted next wake
 *   node scripts/max-reliability/researchObjective.cjs --tick  --objective <rootId> --confirm-tenant 10   # ONE bounded tick, then exit (restart-safe; cron-friendly)
 *
 * Halt/resume/escalate stay in recover.cjs (--objective <root> --resolve-intervention halt|resume|escalate).
 * Research only: no enrichment, no verification provider, no outbound. V1 grants retain per-cycle releases; V2 grants
 * authorize the objective derived from that grant and mission within their signed ceiling.
 */
const arg = (n) => { const i = process.argv.indexOf(n); return i === -1 ? null : (process.argv[i + 1] || null); };
const has = (n) => process.argv.includes(n);

async function preflight(pool, env, operatorId) {
  const { resolveDeployedRevision } = require('../../services/maxReliability/platformRevision');
  const authz = require('../../services/maxReliability/objectiveAdmissionAuthorization');
  const checks = [];
  const add = (name, ok, detail) => checks.push({ name, ok: Boolean(ok), ...(detail ? { detail } : {}) });
  const rev = resolveDeployedRevision(env); add('deployed_revision', rev.ok, rev.ok ? rev.sources : rev.reason);
  for (const f of ['MAX_AUTONOMOUS_OBJECTIVES', 'MAX_DURABLE_TASKS', 'MAX_OBJECTIVE_VERIFIERS', 'MAX_OBJECTIVE_DRIVER', 'SCOUT_RESEARCH_ONLY_GRANTS_ENABLED']) add(`flag:${f}`, env[f] === 'true');
  add('governed_outbound_disabled', env.ANCHOR_GOVERNED_OUTBOUND_ENABLED === 'false');
  add('providers_pin_present', env.ANCHOR_RESEARCH_PROVIDERS_PAUSED !== undefined);
  add('allowlist_valid', authz.operatorAllowlist(env) !== null);
  if (operatorId) add('operator_authorized', (await authz.authorizeObjectiveAdmission(pool, { id: operatorId }, '10')).authorized === true);
  const bindings = await require('../../services/scoutResearchOnlyGrant').validateOpenGrantBindings(pool, { env });
  add('grant_and_research_mission_bindings_current', bindings.ok, bindings.ok ? undefined : bindings.reason);
  // The objective's required admission context comes only from the grant-bound approved research mission; read-only, fails closed.
  let resolved = null;
  try { resolved = await require('../../services/maxReliability/researchObjectiveContext').resolveResearchObjectiveContext(pool, { env }); add('research_objective_context_resolved', true); }
  catch (e) { add('research_objective_context_resolved', false, e && e.code || 'research_context_invalid'); }
  return { ok: checks.every((c) => c.ok), checks, resolved };
}

async function main() {
  if (arg('--confirm-tenant') !== null && arg('--confirm-tenant') !== '10') { console.error('only Tenant 10'); process.exit(2); }
  const pool = require('../../db');
  try {
    const full = await preflight(pool, process.env, arg('--operator'));
    const { resolved } = full, report = { ok: full.ok, checks: full.checks };
    if (has('--create')) {
      if (arg('--confirm-tenant') !== '10' || !arg('--operator')) { console.error('--create needs --confirm-tenant 10 and --operator <id>'); process.exit(2); }
      if (!report.ok) { console.log(JSON.stringify({ created: false, ...report }, null, 2)); process.exitCode = 3; return; }
      const objectives = require('../../services/operatorObjectives');
      const { createDurableExecutionOwnership } = require('../../services/maxReliability/durableExecutionOwnership');
      const C = require('../../packages/max/objectiveOrchestration/ObjectiveContract');
      const A = require('../../packages/max/objectiveOrchestration/ObjectiveTaskAdmission');
      const { buildResearchObjectiveContract } = require('../../services/maxReliability/researchObjectiveContract');
      const TITLE = 'Anchor research: 10 net-new qualified facility prospects';
      const TEXT = 'Discover and independently verify 10 net-new, unique, in-area research-qualified prospects. Research only; no outreach.';
      const readerPool = new (require('pg').Pool)({ connectionString: process.env.DATABASE_URL, max: 2 });
      // Idempotency: the objective id is derived from (grant, research mission); the root task has the existing unique logical key
      // objective:<id>:root; admission replays a persisted plan. A retry therefore resumes/replays and can never create a second objective.
      // Persistence happens in three existing transactions (objective, root task, plan admission); each step is idempotent, so a partial
      // state (e.g. interrupted between steps) is completed by re-running the same command, and is always reported as such.
      const out = (o, code) => { console.log(JSON.stringify(o, null, 2)); if (code) process.exitCode = code; };
      // Serialize successor admission for this tenant/title across CLI processes. The
      // objective, root and plan use separate idempotent transactions, so a row
      // lock on any one of them would not protect the whole conflict check.
      const admissionLock = await pool.connect();
      try {
        await admissionLock.query('SELECT pg_advisory_lock(hashtextextended($1, 24024))', [`10:${TITLE}`]);
        const tasks = createDurableExecutionOwnership(pool, { verificationReaderPool: readerPool });
        const same = (a, b) => JSON.stringify(a) === JSON.stringify(b);
        // An explicitly cancelled objective cannot run again, even when its
        // historical root is escalated. Other unfinished objectives still block.
        const others = (await admissionLock.query(`SELECT o.id FROM operator_objectives o
          LEFT JOIN max_durable_execution_tasks t ON t.tenant_id=o.tenant_id
            AND t.logical_key=('objective:'||o.id::text||':root')
          WHERE o.tenant_id='10' AND o.title=$1 AND o.id<>$2
            AND o.status IS DISTINCT FROM 'cancelled'
            AND (t.id IS NULL OR t.state<>'completed')`, [TITLE, resolved.objectiveId])).rows;
        if (others.length) return out({ created: false, reason: 'another_research_objective_exists', objectiveIds: others.map((r) => r.id), objectiveId: resolved.objectiveId }, 5);
        let objective = await objectives.getObjectiveById(resolved.objectiveId, { pool, tenantId: '10' });
        if (objective) {
          const stored = { ctx: { geography: [...(objective.context?.geography || [])].sort(), segments: [...(objective.context?.segments || [])].sort() },
            keys: Object.keys(objective.context || {}).sort() };
          if (objective.title !== TITLE || objective.objectiveText !== TEXT || !same(stored.ctx, resolved.context) || !same(stored.keys, ['geography', 'segments'])) {
            return out({ created: false, reason: 'existing_objective_conflicts_with_mission_context', objectiveId: resolved.objectiveId }, 5);
          }
        } else {
          try {
            objective = await objectives.createOperatorObjective({ id: resolved.objectiveId, tenantId: '10', scope: 'operator', title: TITLE, objectiveText: TEXT, context: resolved.context }, { pool });
          } catch (e) {
            if (!(e && e.code === '23505')) throw e;
            objective = await objectives.getObjectiveById(resolved.objectiveId, { pool, tenantId: '10' }); // lost a race to an identical creator
            if (!objective) throw e;
          }
        }
        // What is ACTUALLY persisted, re-read from the database (never assumed), for every failure report.
        const persisted = async () => {
          const o = await objectives.getObjectiveById(resolved.objectiveId, { pool, tenantId: '10' }).catch(() => null);
          const r = o ? await tasks.getByLogicalKey({ tenantId: '10', logicalKey: C.rootLogicalKey(o.id) }).catch(() => null) : null;
          const p = r ? await tasks.getObjectivePlan({ tenantId: '10', rootTaskId: r.id }).catch(() => null) : null;
          return { objective: Boolean(o), rootTask: Boolean(r), plan: Boolean(p), objectiveId: o ? o.id : null, rootTaskId: r ? r.id : null };
        };
        let existingRoot = null, root = null;
        try {
          existingRoot = await tasks.getByLogicalKey({ tenantId: '10', logicalKey: C.rootLogicalKey(objective.id) });
          root = existingRoot;
          if (!root) {
            try { root = (await tasks.accept(C.rootTaskInput({ tenantId: '10', objective, contract: buildResearchObjectiveContract() }))).task; }
            catch (e) {
              // A concurrent identical invocation created the root first (its contract deadline differs by milliseconds): adopt that root.
              if (!(e && e.code === 'durable_task_key_reused')) throw e;
              root = await tasks.getByLogicalKey({ tenantId: '10', logicalKey: C.rootLogicalKey(objective.id) });
              if (!root) throw e;
              existingRoot = root;
            }
          }
          const admitted = await A.admitObjectiveTasks({ tenantId: '10', rootTaskId: root.id, actor: { id: arg('--operator'), authorizedTenantId: '10' } }, { env: process.env, pool });
          const base = { objectiveId: objective.id, rootTaskId: root.id, outcome: admitted.outcome || null, resumedExistingRoot: Boolean(existingRoot),
            deadlineAt: root.immutableInput?.contract?.deadlineAt || root.deadlineAt || null };
          if (admitted.admitted === true) {
            const replay = admitted.outcome === 'replay';
            return out({ status: replay ? 'replayed_existing_admitted_objective' : 'created_and_admitted', created: !replay, replay, admitted: true, ...base });
          }
          // Refused or disabled: the objective/root rows (and the refusal event) ARE persisted; report that truthfully and fail.
          return out({ created: false, admitted: false, reason: admitted.reason || 'admission_refused', detail: admitted.detail || null, persisted: await persisted(), ...base }, 4);
        } catch (e) {
          // Admission (or root creation) threw after the objective was persisted: a failure, with the real persisted state. Re-running resumes.
          return out({ created: false, admitted: false, reason: (e && e.code) || 'admission_error', message: String(e && e.message || e).slice(0, 200), persisted: await persisted(), resumable: true }, 4);
        }
      } finally {
        try { await admissionLock.query('SELECT pg_advisory_unlock(hashtextextended($1, 24024))', [`10:${TITLE}`]); }
        finally { admissionLock.release(); await readerPool.end(); }
      }
    }
    if (has('--drive') || has('--tick')) {
      const root = arg('--objective');
      if (!root || arg('--confirm-tenant') !== '10') { console.error('--drive/--tick needs --objective <rootId> and --confirm-tenant 10'); process.exit(2); }
      if (!report.ok) { console.log(JSON.stringify({ driving: false, ...report }, null, 2)); process.exitCode = 3; return; }
      const { createMaxObjectiveDriver } = require('../../services/maxReliability/maxObjectiveDriver');
      const { researchExecutors } = require('../../services/maxReliability/researchObjectiveExecutors');
      const { createResearchObjectiveRunner } = require('../../services/maxReliability/researchObjectiveRunner');
      const { createAlertSink } = require('../../services/maxReliability/researchObjectiveAlerts');
      const alert = createAlertSink();
      const readerPool = new (require('pg').Pool)({ connectionString: process.env.DATABASE_URL, max: 2 });
      const runner = createResearchObjectiveRunner({ pool, alert });
      const driver = createMaxObjectiveDriver({ pool, verificationReaderPool: readerPool, executors: researchExecutors(), onAlert: alert,
        advance: { run: runner.advance, nextAt: runner.nextAt }, options: { tenantIds: ['10'], concurrency: 1, perTenantMax: 1, maxTasksPerTick: 2 } });
      process.on('SIGINT', () => driver.stop()); process.on('SIGTERM', () => driver.stop());
      try {
        const out = has('--tick') ? await driver.tick() : await driver.start();
        console.log(JSON.stringify(out));
      } finally {
        await alert.flush();
        await readerPool.end();
      }
      return;
    }
    console.log(JSON.stringify(report, null, 2)); if (!report.ok) process.exitCode = 3;
  } finally { if (pool.end && process.env.PF_CLI_OWN_POOL) await pool.end(); }
}
main().catch((e) => { console.error(e && e.code || 'error', String(e && e.message || e).slice(0, 200)); process.exit(1); });
