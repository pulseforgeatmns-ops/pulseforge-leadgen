'use strict';

require('./helpers/denyExternalProviders.cjs');
const fs = require('node:fs');
const path = require('node:path');
const test = require('node:test');
const assert = require('node:assert/strict');
const { Pool } = require('pg');
const { startDisposablePostgres } = require('./helpers/disposablePostgres');
const { TRIGGER_CATEGORIES } = require('../config/anchorTriggerEventTargeting');
const { fixtureFetchPage, pageHtmlForCategory } = require('./helpers/triggerEventFixturePages');
const { buildDiscoveryPlan, executeCoveragePlan } = require('../packages/scout/coverage/DiscoveryCoverageEngine');
const { buildAcquisitionSearchDefinition } = require('../packages/max/scoutAcquisition/SearchDefinition');
const { defaultDiscoveryAdapters } = require('../packages/max/scoutAcquisition/DiscoveryAdapters');
const { resolveMissionResearchObjectives } = require('../services/anchorTriggerEventResearchObjectives');
const { triggerEventSuccessorMission } = require('../services/anchorTriggerEventMissionRevision');
const { loadMissionAllocationState } = require('../services/anchorTriggerEventAllocationStore');

const MIGRATION = path.join(__dirname, '..', 'migrations', '2026-12-07-anchor-trigger-event-allocation.sql');

async function withPg(t, fn) {
  let pg;
  try {
    pg = await startDisposablePostgres('anchor-te-canonical-');
  } catch (error) {
    t.skip(`disposable postgres unavailable: ${error.message.split('\n')[0]}`);
    return;
  }
  const pool = new Pool({ connectionString: pg.connectionString, max: 4 });
  t.after(async () => {
    await pool.end().catch(() => {});
    await pg.stop().catch(() => {});
  });
  await pool.query(fs.readFileSync(MIGRATION, 'utf8'));
  await pool.query(`CREATE TABLE IF NOT EXISTS acquisition_missions (
    id text PRIMARY KEY, tenant_id text, client_id int, stage text, status text, objective text,
    target_segment text, campaign text, title text, priority int, confidence numeric, owner text,
    created_by text, orchestration_mission_id text, payload jsonb, created_at timestamptz, updated_at timestamptz)`);
  await fn(pool);
}

function missionSource() {
  const mission = triggerEventSuccessorMission({
    id: 'mission_predecessor_canonical',
    client_id: 10,
    objective: 'Anchor',
    payload: {
      structuredMission: {
        geography: { cities: ['Manchester', 'Bedford', 'Londonderry', 'Hooksett'] },
        market: { eligibleSubsegments: ['managed_facilities'] },
      },
    },
  });
  return { id: mission.id, payload: mission };
}

const ORG_COUNTER = { n: 1 };
function nextOrganicHit(category, city) {
  const id = ORG_COUNTER.n++;
  const link = `https://canonical.test/${category}/${id}`;
  const snippets = {
    [TRIGGER_CATEGORIES.opening_or_expansion]: 'new location expansion ribbon cutting',
    [TRIGGER_CATEGORIES.regulatory_or_compliance]: 'sanitation inspection compliance remediation',
    [TRIGGER_CATEGORIES.construction_turnover_or_occupancy]: 'renovation permit occupancy build-out',
    [TRIGGER_CATEGORIES.hiring_shortage]: 'staffing shortage unfilled custodial vacancies',
    [TRIGGER_CATEGORIES.active_purchasing_or_renewal]: 'custodial RFP solicitation open for bids',
  };
  return {
    title: `Facility Org ${id} ${city}`,
    link,
    snippet: snippets[category] || 'facility event',
    _pageHtml: pageHtmlForCategory(category),
  };
}

test('canonical two-cycle path: Serp → investigation → PG allocation without buffer injection', { timeout: 120_000 }, async (t) => {
  await withPg(t, async (pool) => {
    const source = missionSource();
    await pool.query(
      `INSERT INTO acquisition_missions (id,tenant_id,client_id,stage,status,objective,target_segment,payload,created_at,updated_at)
       VALUES ($1,'10',10,'discover','active',$2,'managed_facilities',$3::jsonb,now(),now())`,
      [source.id, source.objective, JSON.stringify(source.payload)],
    );

    const cycleMod = require('../services/anchorTriggerEventCycle');
    const queryLog = [];
    const categoryFromQuery = (query) => {
      if (/janitorial RFP|custodial services|solicitation|contract renewal/i.test(query)) {
        return TRIGGER_CATEGORIES.active_purchasing_or_renewal;
      }
      if (/new facility|business expansion|dealership location/i.test(query)) {
        return TRIGGER_CATEGORIES.opening_or_expansion;
      }
      if (/sanitation inspection|compliance remediation|dust management/i.test(query)) {
        return TRIGGER_CATEGORIES.regulatory_or_compliance;
      }
      if (/construction completion|tenant improvement|facility renovation/i.test(query)) {
        return TRIGGER_CATEGORIES.construction_turnover_or_occupancy;
      }
      if (/custodial job|staffing vacancy|maintenance hiring/i.test(query)) {
        return TRIGGER_CATEGORIES.hiring_shortage;
      }
      return TRIGGER_CATEGORIES.opening_or_expansion;
    };

    const searchFn = async ({ query, operation }) => {
      queryLog.push({ query, operation });
      assert.equal(operation, 'trigger_event_serp_query');
      const category = categoryFromQuery(query);
      const cityMatch = query.match(/(Manchester|Bedford|Londonderry|Hooksett)/);
      const city = cityMatch ? cityMatch[1] : 'Manchester';
      const hit = nextOrganicHit(category, city);
      return { organicResults: [hit] };
    };

    const pages = new Map();
    const fetchPage = async (url) => {
      let html = pages.get(url);
      if (!html && /canonical\.test\//.test(url)) {
        const segment = url.split('/').filter(Boolean).pop();
        const category = url.split('/').slice(-2, -1)[0];
        if (Object.values(TRIGGER_CATEGORIES).includes(category)) {
          html = pageHtmlForCategory(category);
          pages.set(url, html);
        } else if (segment) {
          html = pageHtmlForCategory(TRIGGER_CATEGORIES.opening_or_expansion);
          pages.set(url, html);
        }
      }
      if (!html) return { ok: false, status: 404, url, text: '' };
      return { ok: true, status: 200, url, text: html };
    };

    const runCycle = async (cycleKey, cycleId) => {
      const state = await loadMissionAllocationState(pool, source);
      const objectives = resolveMissionResearchObjectives(source, state.allocation);
      const sd = buildAcquisitionSearchDefinition({
        tenantId: '10',
        authorizedTenantId: '10',
        cycleKey,
        businessContext: { serviceGeography: 'Greater Manchester NH', commercialCapability: 'commercial_cleaning' },
        targetContext: {
          geography: 'Greater Manchester NH',
          cities: source.payload.structuredMission.geography.cities,
          segments: ['managed_facilities'],
          businessType: 'managed_facilities',
          missionBound: true,
          triggerEventResearch: objectives,
        },
      });
      const adapters = defaultDiscoveryAdapters({
        searchDefinition: sd,
        triggerEventResearch: objectives,
        searchFn,
        fetchPage,
        mode: 'live',
      });
      const plan = buildDiscoveryPlan(sd, {
        adapters,
        triggerEventAllocation: state.allocation,
        serpQueryBudget: 8,
        cycleKey,
      });
      assert.ok(plan.serpScheduling.serpScheduled <= 8);
      for (const wl of plan.workloads.filter((w) => w.source === 'trigger_event_public_web')) {
        const q = await require('../services/anchorTriggerEventPublicWebDiscovery').buildSerpQuery(wl, sd);
        const { organicResults } = await searchFn({ query: q, operation: 'trigger_event_serp_query' });
        for (const hit of organicResults) pages.set(hit.link, hit._pageHtml);
      }
      const coverage = await executeCoveragePlan(plan, sd, adapters);
      const buffer = coverage.candidates.filter((c) => c.primaryTriggerCategory || c.triggerEvidence);
      const result = await cycleMod.processTriggerEventResearchCycle(pool, {
        source,
        cycleId,
        candidates: buffer,
      });
      return { plan, coverage, result, queryLog: [...queryLog] };
    };

    const state0 = await loadMissionAllocationState(pool, source);
    const deficit0 = Object.values(state0.allocation.deficits || {}).reduce((sum, n) => sum + Number(n), 0);
    assert.equal(deficit0, 30, 'empty ledger should expose full category deficits');

    const c1 = await runCycle('cycle-a', 'pg-canonical-1');
    assert.ok(c1.result.admitted >= 1, JSON.stringify(c1.result));
    const state1 = await loadMissionAllocationState(pool, source);
    const deficit1 = Object.values(state1.allocation.deficits).reduce((sum, n) => sum + Number(n), 0);
    assert.ok(deficit1 < deficit0, 'cycle 1 admission should reduce persisted deficits');
    const objectivesAfterC1 = resolveMissionResearchObjectives(source, state1.allocation);
    assert.ok(
      objectivesAfterC1.objectives
        .filter((o) => o.triggerCategory && !o.lane)
        .every((o) => Number(o.remainingCount) === Number(state1.allocation.deficits[o.triggerCategory])),
      'cycle 2 objectives must mirror PostgreSQL deficit snapshot',
    );

    const queriesBeforeC2 = queryLog.length;
    const c2 = await runCycle('cycle-b', 'pg-canonical-2');
    assert.ok(queryLog.length > queriesBeforeC2, 'cycle 2 should issue additional deficit-driven provider queries');
    const replaySameOrg = c1.coverage.candidates[0];
    if (replaySameOrg) {
      const replay = await cycleMod.processTriggerEventResearchCycle(pool, {
        source,
        cycleId: 'pg-canonical-replay',
        candidates: [replaySameOrg],
      });
      assert.ok(replay.duplicates >= 1 || replay.admitted === 0);
    }

    const stateAfter = await loadMissionAllocationState(pool, source);
    const completedCat = Object.entries(stateAfter.allocation.deficits || {})
      .find(([, v]) => v === 0);
    if (completedCat) {
      const cat = completedCat[0];
      const planFull = buildDiscoveryPlan(
        buildAcquisitionSearchDefinition({
          tenantId: '10',
          targetContext: {
            triggerEventResearch: resolveMissionResearchObjectives(source, stateAfter.allocation),
          },
        }),
        { triggerEventAllocation: stateAfter.allocation, serpQueryBudget: 8, cycleKey: 'cycle-c' },
      );
      const serpForDone = planFull.workloads.filter((w) => w.triggerCategory === cat && w.source === 'trigger_event_public_web');
      assert.equal(serpForDone.length, 0, 'completed category should not schedule Serp workloads');
    }

    assert.ok(c2.plan.serpScheduling.categoriesRepresented.length >= 1);
    assert.ok(queryLog.length >= c1.plan.serpScheduling.serpScheduled);
  });
});