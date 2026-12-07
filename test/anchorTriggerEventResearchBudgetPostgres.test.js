'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const { Pool } = require('pg');
const { startDisposablePostgres } = require('./helpers/disposablePostgres');
const config = require('../config/anchorTriggerEventTargeting');
const {
  resolveTriggerEventTargeting,
  targetingStrategyHash,
} = require('../packages/acquisition-mission/AnchorTriggerEventTargeting');
const {
  createResearchBudgetAdmission,
  resolveTriggerEventResearchBudgetAuthorization,
} = require('../services/anchorTriggerEventResearchBudget');

function missionRow(id = 'mission_budget_pg', budgetLimits = {}) {
  const targetingStrategy = {
    specId: config.SPEC_ID,
    version: config.TARGETING_VERSION,
    enabled: true,
    geography: { cities: [...config.SERVICE_CITIES], state: 'NH' },
  };
  const normalized = resolveTriggerEventTargeting({ payload: { structuredMission: { targetingStrategy } } });
  const hash = targetingStrategyHash(normalized);
  return {
    id,
    tenant_id: '10',
    payload: {
      structuredMission: {
        targetingStrategy,
        triggerEventResearchBudget: {
          authorized: true,
          targetingHash: hash,
          limits: {
            cycleUsd: 0.2,
            google_places: { text_search: 2, place_details: 1 },
            serpQueries: 1,
            ...budgetLimits,
          },
        },
      },
    },
  };
}

async function applySpendSchema(pool) {
  const migDir = path.join(__dirname, '../migrations');
  await pool.query(fs.readFileSync(path.join(migDir, '2026-10-14-api-usage-control.sql'), 'utf8'));
  await pool.query(fs.readFileSync(path.join(migDir, '2026-12-03-bouncer-api-spend.sql'), 'utf8'));
  await pool.query(fs.readFileSync(path.join(migDir, '2026-12-07-serpapi-api-spend-provider.sql'), 'utf8'));
  await pool.query(`INSERT INTO api_spend_policies (provider, paused, updated_by) VALUES ('google_places', false, 'test')
    ON CONFLICT (provider) DO UPDATE SET paused = false`);
  await pool.query(`INSERT INTO api_spend_policies (provider, paused, updated_by) VALUES ('serpapi', false, 'test')
    ON CONFLICT (provider) DO UPDATE SET paused = false`);
}

async function withPg(t, label, fn) {
  let pg;
  try {
    pg = await startDisposablePostgres(label);
  } catch (error) {
    t.skip(`disposable postgres unavailable: ${error.message.split('\n')[0]}`);
    return;
  }
  const pool = new Pool({ connectionString: pg.connectionString, max: 6 });
  t.after(async () => {
    await pool.end().catch(() => {});
    await pg.stop().catch(() => {});
  });
  await applySpendSchema(pool);
  await fn(pool);
}

test('concurrent admission cannot overspend per-cycle place search cap', { timeout: 120_000 }, async (t) => {
  await withPg(t, 'anchor-te-budget-', async (pool) => {
    const source = missionRow();
    const auth = resolveTriggerEventResearchBudgetAuthorization(source, { tenantId: '10' });
    assert.equal(auth.ok, true);
    const cycleId = 'moc_10_budget_concurrency';
    const admission = createResearchBudgetAdmission({ pool, authorization: auth, cycleId });
    const attempt = () => admission.admitAndReserve({
      provider: 'google_places',
      agentName: 'scout_test',
      operation: 'text_search',
      estimatedUsd: 0.04,
      pricingBasis: 'test',
    }, { existingSchemaOnly: true });

    const results = await Promise.allSettled([attempt(), attempt(), attempt()]);
    const fulfilled = results.filter(r => r.status === 'fulfilled');
    const rejected = results.filter(r => r.status === 'rejected');
    assert.equal(fulfilled.length, 2);
    assert.equal(rejected.length, 1);
    assert.match(String(rejected[0].reason?.code || rejected[0].reason?.message), /anchor_trigger_research_budget_exhausted/);

    const { rows } = await pool.query(
      `SELECT count(*)::int AS n FROM api_usage_events
       WHERE mission_id = $1 AND usage->>'cycleId' = $2`,
      [auth.missionId, cycleId],
    );
    assert.equal(rows[0].n, 2);
  });
});

test('mission isolation: caps apply per mission id', { timeout: 120_000 }, async (t) => {
  await withPg(t, 'anchor-te-budget-', async (pool) => {
    const authA = resolveTriggerEventResearchBudgetAuthorization(missionRow('mission_a'), { tenantId: '10' });
    const authB = resolveTriggerEventResearchBudgetAuthorization(missionRow('mission_b'), { tenantId: '10' });
    assert.equal(authA.ok, true);
    assert.equal(authB.ok, true);
    const admA = createResearchBudgetAdmission({ pool, authorization: authA, cycleId: 'cycle_a' });
    const admB = createResearchBudgetAdmission({ pool, authorization: authB, cycleId: 'cycle_b' });
    await admA.admitAndReserve({
      provider: 'google_places', agentName: 'a', operation: 'text_search', estimatedUsd: 0.04, pricingBasis: 't',
    }, { existingSchemaOnly: true });
    await admB.admitAndReserve({
      provider: 'google_places', agentName: 'b', operation: 'text_search', estimatedUsd: 0.04, pricingBasis: 't',
    }, { existingSchemaOnly: true });
    const { rows } = await pool.query('SELECT mission_id, count(*)::int AS n FROM api_usage_events GROUP BY mission_id ORDER BY 1');
    assert.equal(rows.length, 2);
  });
});

test('provider pause rejects admission before reserve', { timeout: 120_000 }, async (t) => {
  await withPg(t, 'anchor-te-budget-', async (pool) => {
    await pool.query(`UPDATE api_spend_policies SET paused = true, updated_by = 'test' WHERE provider = 'google_places'`);
    const auth = resolveTriggerEventResearchBudgetAuthorization(missionRow(), { tenantId: '10' });
    const admission = createResearchBudgetAdmission({ pool, authorization: auth, cycleId: 'paused_cycle' });
    await assert.rejects(
      () => admission.admitAndReserve({
        provider: 'google_places',
        agentName: 'scout',
        operation: 'text_search',
        estimatedUsd: 0.04,
        pricingBasis: 't',
      }, { existingSchemaOnly: true }),
      (err) => err?.code === 'research_provider_paused' || /paused/.test(String(err?.code)),
    );
    const { rows } = await pool.query('SELECT count(*)::int AS n FROM api_usage_events');
    assert.equal(rows[0].n, 0);
  });
});

test('allocation continuity: same targeting hash shares cap semantics across cycles in one mission', { timeout: 120_000 }, async (t) => {
  await withPg(t, 'anchor-te-budget-', async (pool) => {
    const source = missionRow('mission_alloc', {
      google_places: { text_search: 1, place_details: 0 },
      cycleUsd: 1,
    });
    const auth = resolveTriggerEventResearchBudgetAuthorization(source, { tenantId: '10' });
    const adm1 = createResearchBudgetAdmission({ pool, authorization: auth, cycleId: 'cycle_one' });
    const adm2 = createResearchBudgetAdmission({ pool, authorization: auth, cycleId: 'cycle_two' });
    await adm1.admitAndReserve({
      provider: 'google_places', agentName: 's', operation: 'text_search', estimatedUsd: 0.04, pricingBasis: 't',
    }, { existingSchemaOnly: true });
    await adm2.admitAndReserve({
      provider: 'google_places', agentName: 's', operation: 'text_search', estimatedUsd: 0.04, pricingBasis: 't',
    }, { existingSchemaOnly: true });
    const { rows } = await pool.query(
      `SELECT usage->>'cycleId' AS cycle_id, count(*)::int AS n
       FROM api_usage_events WHERE mission_id = $1 GROUP BY 1 ORDER BY 1`,
      [auth.missionId],
    );
    assert.equal(rows.length, 2);
    assert.equal(rows[0].n, 1);
    assert.equal(rows[1].n, 1);
  });
});
test('settled Serp reservations keep their cycle scope so the per-cycle cap still holds', { timeout: 120_000 }, async (t) => {
  await withPg(t, 'anchor-te-budget-settle-', async (pool) => {
    const budget = require('../services/anchorTriggerEventResearchBudget');
    const source = missionRow('mission_budget_settle', { serpQueries: 2, cycleUsd: 2 });
    const auth = resolveTriggerEventResearchBudgetAuthorization(source, { tenantId: '10' });
    const cycleId = 'moc_10_budget_settle';
    const admission = createResearchBudgetAdmission({ pool, authorization: auth, cycleId });
    // Production path (lib/serpapi): reserve through the scope, then settle through
    // wrapSpendControl, which must settle on the scope's pool and keep its keys.
    const spend = budget.wrapSpendControl();
    const serpCall = () => budget.withResearchBudgetScope(admission, async () => {
      const id = await budget.getResearchBudgetScope().admitAndReserve({
        provider: 'serpapi', agentName: 'trigger_event_research', tenantId: '10',
        operation: 'trigger_event_serp_query', estimatedUsd: 0.05, pricingBasis: 'test',
      }, { existingSchemaOnly: false });
      await spend.settleApiCall(id, { status: 'ok', estimatedUsd: 0.05, httpStatus: 200 });
      return id;
    });
    await serpCall();
    await serpCall();
    await assert.rejects(serpCall(), (err) => err.code === 'anchor_trigger_research_budget_exhausted');
    const { rows } = await pool.query(
      `SELECT status, usage->>'cycleId' AS cycle, usage->>'budgetScope' AS scope, usage->>'targetingHash' AS th
         FROM api_usage_events WHERE mission_id = $1`, [auth.missionId]);
    assert.equal(rows.length, 2);
    for (const row of rows) {
      assert.equal(row.status, 'ok');
      assert.equal(row.cycle, cycleId);
      assert.ok(row.scope && row.th);
    }
    const usage = await admission.cycleUsage();
    assert.equal(usage.serpQueries, 2);
  });
});
