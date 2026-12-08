'use strict';

const { test } = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const { startDisposablePostgres } = require('./helpers/disposablePostgres');
const { createTrackedPostgresPool, closePostgresFixture } = require('./helpers/closePostgresPool');
const { createDurableExecutionOwnership } = require('../services/maxReliability/durableExecutionOwnership');
const { openOwnedScoutResearchCycle, executeOwnedScoutResearchCycle,
  readScoutResearchDisposition } = require('../services/maxReliability/scoutResearchCycle');
const { getResearchBudgetScope, wrapSpendControl, resolveTriggerEventResearchBudgetAuthorization } = require('../services/anchorTriggerEventResearchBudget');

const MODEL = 'claude-sonnet-5-5';
const ENV = { SCOUT_RESEARCH_LOOP: 'true', SCOUT_RESEARCH_MODEL_EXECUTION: 'true', MAX_DURABLE_TASKS: 'true' };
const INTERRUPTED = { code: 'scout_research_interrupted' };
const SERP = {
  provider: 'serpapi', operation: 'trigger_event_serp_query', agentName: 'scout',
  estimatedUsd: 0.05, pricingBasis: 'fixture',
};

test('owned Scout cycle uses canonical spend and Max recovery on real PostgreSQL', { timeout: 120_000 }, async (t) => {
  const postgres = await startDisposablePostgres('scout-owned-cycle-');
  const pool = createTrackedPostgresPool({ connectionString: postgres.connectionString, max: 8 });
  t.after(() => closePostgresFixture(pool, postgres));
  for (const migration of [
    '2026-10-14-api-usage-control.sql', '2026-12-03-bouncer-api-spend.sql', '2026-12-07-serpapi-api-spend-provider.sql',
    '2026-11-25-max-p0-003-reliability-core.sql', '2026-11-25-max-p0-004-durable-execution-ownership.sql',
  ]) {
    await pool.query(fs.readFileSync(path.join(__dirname, '../migrations', migration), 'utf8'));
  }
  const ownership = createDurableExecutionOwnership(pool);
  let sequence = 0;
  async function start() {
    const number = ++sequence;
    const tenantId = '10';
    const missionId = `scout-owned-${number}`;
    const source = { id: missionId, tenant_id: tenantId, payload: {
      structuredMission: {
        targetingStrategy: { enabled: true, geography: { cities: ['Manchester'] } },
        triggerEventResearchBudget: { authorized: true, limits: { cycleUsd: 0.2, serpQueries: 1 } },
      },
    } };
    const { targetingHash } = resolveTriggerEventResearchBudgetAuthorization(source);
    const immutableInput = {
      requestId: `request-${number}`, cycleId: `cycle-${number}`, objectiveText: 'Find a new facility in Manchester',
      budgetUsd: 0.1, operations: ['scout_research_planner'],
    };
    const { task } = await ownership.accept({ tenantId, missionId, logicalKey: `scout-cycle-${number}`,
      specialist: 'scout', executionScope: { kind: 'scout_research_cycle' }, immutableInput, retryBudget: 2 });
    const owner = await claim(task, 'original');
    const cer = {
      id: immutableInput.requestId, durableTaskId: task.id, dispatchedBy: 'routeExecutionRequest',
      tenantId, missionId, objectiveText: immutableInput.objectiveText,
      authorization: { researchCycle: { cycleId: immutableInput.cycleId, budgetUsd: immutableInput.budgetUsd, operations: immutableInput.operations } },
    };
    return {
      pool, owner, cer, source, env: ENV, modelId: MODEL,
      mission: { missionId, targetingHash, cities: new Set(['Manchester']), categories: new Set(['opening_or_expansion']),
        serpQueries: 1, excludedPatterns: [], observationIds: new Set() },
      models: { comprehend() { assert.fail('live model dispatch is forbidden'); } },
    };
  }

  async function claim(task, token) {
    const claimed = await ownership.claimTask({ tenantId: task.tenantId, taskId: task.id, ownerToken: token });
    assert.ok(claimed);
    const owner = { tenantId: task.tenantId, taskId: task.id, ownershipToken: token, fenceEpoch: claimed.fenceEpoch };
    await ownership.start(owner);
    return owner;
  }

  async function takeOver(args) {
    const { tenantId, taskId } = args.owner;
    await pool.query("UPDATE max_durable_execution_tasks SET lease_expires_at=clock_timestamp()-interval '1 second' WHERE id=$1", [taskId]);
    await ownership.recoverExpired({ tenantId });
    const awaitingOwner = await readScoutResearchDisposition({ pool, tenantId, taskId });
    assert.equal(awaitingOwner.needsOperator, true);
    if (awaitingOwner.replenishment.state === 'recovery_required') {
      assert.equal(awaitingOwner.objective.requestId, args.cer.id);
      assert.equal(awaitingOwner.objective.text, args.cer.objectiveText);
    }
    await ownership.revalidateDependencies({ tenantId, taskId, dependencyRefs: [] });
    return { ...args, owner: await claim({ tenantId, id: taskId }, 'recovered') };
  }

  async function meter() {
    assert.ok(getResearchBudgetScope());
    return wrapSpendControl().reserveApiCall(SERP);
  }

  async function reservationRows(args) {
    return (await pool.query('SELECT id, status, reserved_usd, estimated_usd, usage FROM api_usage_events WHERE mission_id=$1 ORDER BY created_at',
      [args.cer.missionId])).rows;
  }

  await t.test('defaults off and a canonical model refusal persists for Max with no spend', async () => {
    const args = await start();
    assert.deepEqual(await executeOwnedScoutResearchCycle({ ...args, env: {} }), { ok: false, refusal: 'research_loop_disabled' });
    const result = await executeOwnedScoutResearchCycle(args);
    assert.equal(result.report.state, 'blocked');
    assert.equal(result.maxReport.unresolved[0].stage, 'comprehension');
    assert.equal(result.maxReport.unresolved[0].reason, 'anchor_trigger_research_operation_not_authorized');
    assert.equal(result.maxReport.spendUsd, 0);
    assert.deepEqual(await reservationRows(args), []);
    const task = await ownership.get(args.owner);
    assert.equal(task.state, 'awaiting_verification');
    assert.equal(task.progress_checkpoint.stages[0].state, 'refused');
    assert.deepEqual(await readScoutResearchDisposition({ pool, ...args.owner }), result.maxReport);
  });

  await t.test('scope settles actual spend and replays completed evidence across takeover', async () => {
    const args = await start();
    const { journal } = await openOwnedScoutResearchCycle(args);
    const hit = { sourceId: 'finding', outcome: 'verified', linkedUrls: new Set(['https://example.test/evidence']) };
    const settled = await journal.runStage('search', { intentId: 'i1' }, async () => {
      const id = await meter();
      await wrapSpendControl().settleApiCall(id, { status: 'ok', estimatedUsd: 0.03 });
      return { hits: [hit] };
    });
    assert.deepEqual(settled.hits, [hit]);
    const recovered = await takeOver(args);
    const reopened = await openOwnedScoutResearchCycle(recovered);
    assert.deepEqual(await reopened.journal.runStage('search', { intentId: 'i1' }, () => assert.fail('search replay dispatched')), settled);
    await assert.rejects(reopened.journal.runStage('search', { intentId: 'i2' }, meter),
      { code: 'anchor_trigger_research_budget_exhausted:serp_query_ceiling' });
    const rows = await reservationRows(args);
    assert.equal(rows.length, 1);
    assert.equal(rows[0].status, 'ok');
    assert.equal(Number(rows[0].estimated_usd), 0.03);
    assert.equal(rows[0].usage.cycleId, args.cer.authorization.researchCycle.cycleId);
    assert.equal(rows[0].usage.scoutResearchStage, `${args.owner.taskId}:0`);
    assert.equal((await reopened.budget.snapshot()).committedUsd, 0.03);
  });

  for (const boundary of ['before reservation', 'after reservation', 'after settlement']) {
    await t.test(`interruption ${boundary} survives takeover without replaying the uncertain stage`, async () => {
      const args = await start();
      const { journal } = await openOwnedScoutResearchCycle(args);
      await assert.rejects(journal.runStage('search', { intentId: 'i1' }, async () => {
        if (boundary !== 'before reservation') {
          const id = await meter();
          if (boundary === 'after settlement') await wrapSpendControl().settleApiCall(id, { status: 'ok', estimatedUsd: 0.05 });
        }
        throw new Error('worker interrupted');
      }), INTERRUPTED);
      await assert.rejects(executeOwnedScoutResearchCycle(args), INTERRUPTED);
      const next = await takeOver(args);
      const result = await executeOwnedScoutResearchCycle(next);
      const rows = await reservationRows(args);
      assert.equal(rows.length, boundary === 'before reservation' ? 0 : 1);
      assert.equal(result.maxReport.spendUsd, rows.length ? 0.05 : 0);
      assert.equal(result.report.state, 'recovery_required');
      assert.deepEqual(result.maxReport.unresolved[0].reservations, rows.map(({ id, status }) => ({ id, status })));
      assert.deepEqual(await readScoutResearchDisposition({ pool, ...args.owner }), result.maxReport);
      await assert.rejects(journal.runStage('search', { intentId: 'i2' }, () => assert.fail('stale owner dispatched')), INTERRUPTED);
    });
  }

  await t.test('takeover republishes a terminal checkpoint after interruption before Max completion', async () => {
    const args = await start();
    const { journal } = await openOwnedScoutResearchCycle(args);
    const report = { state: 'blocked' };
    const maxReport = {
      missionId: args.cer.missionId, needsOperator: true,
      replenishment: { state: 'blocked', status: 'blocked', stoppedBy: 'planner_budget_refused' },
    };
    await journal.finish(report, maxReport);
    await assert.rejects(journal.runStage('search', { intentId: 'late' }, () => assert.fail('terminal cycle dispatched')), INTERRUPTED);
    const next = await takeOver(args);
    const result = await executeOwnedScoutResearchCycle(next);
    assert.deepEqual(result, { ok: true, report, maxReport });
    assert.deepEqual(await readScoutResearchDisposition({ pool, ...args.owner }), maxReport);
    assert.deepEqual(await reservationRows(args), []);
  });
});
