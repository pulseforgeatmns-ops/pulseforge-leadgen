'use strict';

/**
 * SPEC-SCOUT-P0-YIELD-001 — production research yield recovery, canonical entrypoint.
 *
 * runBoundedMaxOutboundControl → Max delegation → Scout coverage plan → SerpAPI response
 * → snippet screen → source retrieval → event observation → qualification → durable
 * allocation, on disposable PostgreSQL. Only axios.get (SerpAPI and public pages) is mocked.
 *
 * Fixtures are production-shaped (SerpAPI organic results with position/displayed_link,
 * full HTML pages with navigation, headlines, datelines and boilerplate), not
 * wording tuned to the extractor. Never skips: missing PostgreSQL fails.
 */
const test = require('node:test');
const assert = require('node:assert/strict');
const axios = require('axios');
const { TRIGGER_CATEGORIES: C } = require('../config/anchorTriggerEventTargeting');
const productionFixtures = require('./helpers/anchorProductionTriggerFixtures');
const { runBoundedMaxOutboundControl } = require('../services/governedOutboundControlDispatch');
const { buildAnchorTriggerEventReconciliationReport } = require('../services/anchorTriggerEventReconciliationReport');
const { loadMissionAllocationState } = require('../services/anchorTriggerEventAllocationStore');
const { targetingStrategyHash } = require('../packages/acquisition-mission/AnchorTriggerEventTargeting');
const { resolveMissionResearchObjectives } = require('../services/anchorTriggerEventResearchObjectives');
const {
  startHarness, installMission, seedLegacyBacklog, controlOptions, serpUsage, triggerRecords,
} = require('./helpers/anchorTriggerEntrypointHarness');

const MONTHS = ['Jan.', 'Feb.', 'March', 'April', 'May', 'June', 'July', 'Aug.', 'Sept.', 'Oct.', 'Nov.', 'Dec.'];
function daysFromNow(days) { const d = new Date(); d.setUTCDate(d.getUTCDate() + days); return d; }
function longDate(d) { return `${MONTHS[d.getUTCMonth()]} ${d.getUTCDate()}, ${d.getUTCFullYear()}`; }
function usDate(d) { return `${d.getUTCMonth() + 1}/${d.getUTCDate()}/${d.getUTCFullYear()}`; }

// A realistic article page: navigation, headline, byline, dateline, boilerplate, footer.
function article({ site, headline, dateline = '', body, extra = '' }) {
  return `<!doctype html><html lang="en"><head><title>${headline} | ${site}</title>
<script>window.dataLayer=[];</script><style>.nav{display:none}</style></head><body>
<header><nav><ul><li>Home</li><li>News</li><li>Departments</li><li>Contact Us</li></ul></nav></header>
<main><article><h1>${headline}</h1><p class="byline">By Staff Reporter &middot; Published ${longDate(daysFromNow(-1))}</p>
${dateline ? `<p>${dateline}</p>` : ''}<p>${body}</p>${extra}
<p>For more information visit our website or contact the main office during regular business hours.</p></article></main>
<footer><p>&copy; 2026 ${site}. All rights reserved.</p></footer></body></html>`;
}
const organic = (position, title, link, snippet, displayed) => ({
  position, title, link, snippet, displayed_link: displayed || link.replace(/^https?:\/\//, ''), source: displayed || 'web',
});

const recent = daysFromNow(-6);
const older = daysFromNow(-3);
const STALE = 'March 3, 2024';

// Credible buyer events (varied, realistic wording around the same supported grammar).
const CREDIBLE = {
  granite: {
    category: C.opening_or_expansion, org: 'name:granite distribution', city: 'Nashua',
    serp: organic(1, 'Granite Distribution opens new Nashua distribution center', 'https://www.nashuatelegraph-news.test/business/granite-distribution-opens',
      'Granite Distribution opens new distribution center on Commerce Drive, adding 120 jobs. The expansion ...', 'nashuatelegraph-news.test'),
    html: article({ site: 'Nashua Business Journal', headline: 'Granite Distribution opens new Nashua distribution center',
      dateline: 'NASHUA, N.H. &mdash;',
      body: `Granite Distribution Inc. opened a new distribution center at 100 Commerce Dr. in Nashua, NH on ${longDate(recent)}. The company said the site will employ 120 people.` }),
  },
  elm: {
    category: C.regulatory_or_compliance, org: 'name:elm manufacturing', city: 'Manchester',
    serp: organic(1, 'Health Department sanitation inspections: Elm Manufacturing cited', 'https://www.manchesternh-health.test/inspections/elm-manufacturing',
      'Inspections of manufacturing plants found sanitation violations at Elm Manufacturing. Remediation ordered ...', 'manchesternh-health.test'),
    html: article({ site: 'City of Manchester Health Department', headline: 'Facility inspection results',
      body: `Elm Manufacturing was cited for facility sanitation violations at its factory in Manchester, NH on ${usDate(older)}.` }),
  },
  pine: {
    category: C.construction_turnover_or_occupancy, org: 'name:pine office group', city: 'Bedford',
    serp: organic(2, 'Bedford planning board: building permits and occupancy approvals', 'https://www.bedfordnh-planning.test/minutes/pine-office',
      'Planning board notes: tenant improvement permits and certificate of occupancy for Pine Office Group in Bedford ...', 'bedfordnh-planning.test'),
    html: article({ site: 'Town of Bedford', headline: 'Planning Board certificate of occupancy',
      body: `Pine Office Group took occupancy of a commercial office in Bedford, NH on ${longDate(older)}.` }),
  },
  brookside: {
    category: C.hiring_shortage, org: 'name:brookside school district', city: 'Goffstown',
    serp: organic(1, 'Brookside School District reports custodial vacancies', 'https://www.brookside-sd.test/news/custodial-vacancies',
      'The district has unfilled custodial vacancies at several schools; staffing shortage affects ...', 'brookside-sd.test'),
    html: article({ site: 'Brookside School District', headline: 'Custodial staffing update',
      body: `Brookside School District reported unfilled custodial vacancies at its school in Goffstown, NH as of ${longDate(recent)}.` }),
  },
};

// Ambiguous evidence: retained as an accountable rejection, never qualified.
const AMBIGUOUS = {
  twoDates: {
    category: C.opening_or_expansion, reason: 'event_date_ambiguous',
    serp: organic(3, 'Maple Logistics expansion update', 'https://www.example-news.test/maple-logistics',
      'Maple Logistics expansion in Hooksett described in two filings ...'),
    html: article({ site: 'Regional News', headline: 'Maple logistics update',
      body: `Maple Logistics opened a new warehouse in Hooksett, NH on ${longDate(recent)} and on ${longDate(older)}.` }),
  },
  unnamedBuyer: {
    category: C.opening_or_expansion, reason: 'buyer_not_named',
    serp: organic(4, 'New distribution center opens in Merrimack', 'https://www.example-news.test/merrimack-center',
      'A new distribution center opens in Merrimack; the expansion was announced this week ...'),
    html: article({ site: 'Regional News', headline: 'New distribution center in Merrimack',
      body: `The company opened a new warehouse in Merrimack, NH on ${longDate(recent)}.` }),
  },
  retrievalBlocked: {
    category: C.regulatory_or_compliance, reason: 'source_page_inaccessible:http_403', status: 403,
    serp: organic(3, 'Londonderry compliance inspection notices', 'https://www.example-news.test/londonderry-notice',
      'Inspection and compliance notices for Londonderry facilities ...'),
    html: '',
  },
};

// Negative controls the previous production cycle must never admit.
const NEGATIVE = {
  staleEvent: {
    category: C.opening_or_expansion, reason: 'event_date_stale',
    serp: organic(5, 'Old Mill Foods opened new location', 'https://www.example-news.test/old-mill-foods',
      'Old Mill Foods opened a new location in Nashua, NH ...'),
    html: article({ site: 'Regional News', headline: 'Old Mill Foods', body: `Old Mill Foods opened a new warehouse in Nashua, NH on ${STALE}.` }),
  },
  futureUnannounced: {
    category: C.construction_turnover_or_occupancy, reason: 'event_date_not_current',
    serp: organic(5, 'Cedar Holdings completed renovation', 'https://www.example-news.test/cedar-holdings',
      'Cedar Holdings completed renovation permits occupancy Bedford ...'),
    html: article({ site: 'Regional News', headline: 'Cedar Holdings',
      body: `Cedar Holdings completed a commercial office in Bedford, NH on ${longDate(daysFromNow(60))}.` }),
  },
};

const STATUS_PAGES = new Map();
function category(c) { return Object.values({ ...CREDIBLE, ...AMBIGUOUS, ...NEGATIVE }).filter(r => r.category === c); }

function serpHits(cat, nth) {
  const hits = [];
  if (nth === 0) {
    // Previously invalidated production pages (vendor offerings, department info, wrong geography).
    for (const row of productionFixtures.filter(f => f.category === cat)) {
      hits.push({ ...organic(9, row.title, row.link, row.snippet), pageHtml: row.pageHtml });
    }
    for (const [key, row] of Object.entries(CREDIBLE)) if (row.category === cat) hits.push({ ...row.serp, pageHtml: row.html, key });
    for (const row of Object.values(AMBIGUOUS)) if (row.category === cat) hits.push({ ...row.serp, pageHtml: row.html, status: row.status });
    for (const row of Object.values(NEGATIVE)) if (row.category === cat) hits.push({ ...row.serp, pageHtml: row.html });
    // A vendor marketing result: generic business description, must stop at the snippet screen.
    hits.push(organic(10, 'Granite State Commercial Cleaning', 'https://www.cleaner-vendor.test/',
      'Commercial cleaning and janitorial services for offices. We clean offices across NH.'));
  } else if (cat === C.opening_or_expansion) {
    // Second query: a duplicate article about the same buyer (cross-source duplicate), plus an in-territory repeat.
    hits.push({ ...CREDIBLE.granite.serp, link: 'https://www.biznh-news.test/granite-distribution-nashua', pageHtml: CREDIBLE.granite.html });
  }
  return hits;
}

async function installFixtureNetwork(t, pool, source) {
  const { allocation } = await loadMissionAllocationState(pool, source);
  const hintToCategory = [];
  for (const row of resolveMissionResearchObjectives(source, allocation).objectives) {
    for (const hint of row.queryHints || []) hintToCategory.push([hint.toLowerCase(), row.triggerCategory]);
  }
  const serpCalls = [];
  const pageFetches = [];
  const pages = new Map();
  const statuses = new Map();
  const perCategory = {};
  const original = axios.get;
  axios.get = async (url, opts = {}) => {
    if (String(url).includes('serpapi.com')) {
      const query = String(opts.params?.q || '');
      const match = hintToCategory.find(([hint]) => query.toLowerCase().includes(hint));
      const cat = match ? match[1] : null;
      const nth = perCategory[cat] = (perCategory[cat] ?? -1) + 1;
      serpCalls.push({ query, category: cat });
      const hits = cat ? serpHits(cat, nth) : [];
      for (const hit of hits) {
        if (hit.pageHtml !== undefined) pages.set(hit.link, hit.pageHtml);
        if (hit.status) statuses.set(hit.link, hit.status);
      }
      return { status: 200, data: { organic_results: hits.map(({ pageHtml, status, key, ...row }) => row) } };
    }
    pageFetches.push(url);
    const status = statuses.get(url) || (pages.has(url) ? 200 : 404);
    return { status, data: status === 200 ? pages.get(url) : '', request: { res: { responseURL: url } } };
  };
  t.after(() => { axios.get = original; });
  return { serpCalls, pageFetches };
}

function sumValues(obj) { return Object.values(obj || {}).reduce((a, b) => a + Number(b || 0), 0); }

test('SPEC-SCOUT-P0-YIELD-001: credible events qualify, ambiguous and negative evidence stay accountable', { timeout: 300000 }, async (t) => {
  const pool = await startHarness(t);
  // Mission authorization omits serpQueries: scheduler and admission must still agree on eight.
  const { mission, source } = await installMission(pool, { omitSerpQueries: true });
  await seedLegacyBacklog(pool, mission);
  const net = await installFixtureNetwork(t, pool, source);

  const cycle = await runBoundedMaxOutboundControl(controlOptions(pool));
  assert.ok(cycle.programId && !cycle.halted, `control loop must complete: ${cycle.halted}`);
  const scout = cycle.scout;
  assert.equal(scout.discovery.delegated, true);
  assert.equal(scout.discovery.need.kind, 'investigate');

  // 8 scheduled workloads == 8 provider calls (no slot lost to the disabled procurement lane,
  // no divergence between the scheduler's default and the admission ceiling).
  const plan = scout.discovery.result.payload.discoveryPlan;
  assert.equal(plan.serpScheduling.serpScheduled, 8);
  assert.ok(plan.serpScheduling.procurementLaneDeferred >= 1, 'disabled procurement lane must not consume a Serp slot');
  assert.equal(plan.workloads.filter(w => w.source === 'government_procurement').length, 0);
  assert.equal(net.serpCalls.length, 8);
  const usage = await serpUsage(pool, mission.id);
  assert.equal(usage.length, 8);
  assert.ok(usage.every(row => row.status === 'ok' && row.cycle === cycle.cycleId));
  assert.ok(usage.reduce((n, row) => n + row.usd, 0) <= 2, 'within the $2 cycle ceiling');

  const routing = cycle.triggerEventExecution;
  const funnel = routing.researchFunnel;
  assert.ok(funnel, 'cycle exposes the research funnel');
  assert.equal(funnel.accounting.accountable, true, JSON.stringify(funnel.accounting));
  assert.equal(funnel.searchWorkloads, 8);
  assert.equal(funnel.searchCalls, 8);
  assert.equal(funnel.searchResponses, 8);
  assert.equal(routing.providerCallsAttempted, 8);

  // Every organic result has exactly one pre-qualification disposition.
  const preliminary = funnel.preliminaryScreening;
  assert.equal(preliminary.screened, funnel.organicResults);
  assert.equal(preliminary.passed + preliminary.rejected, funnel.organicResults);
  assert.equal(sumValues(preliminary.rejectedByReason), preliminary.rejected);
  assert.ok(preliminary.rejectedByReason.generic_business_description >= 1, 'vendor marketing stops at the screen');
  assert.equal(funnel.sourceRetrieval.attempted, preliminary.passed);
  assert.equal(funnel.sourceRetrieval.retrieved + funnel.sourceRetrieval.failed, funnel.sourceRetrieval.attempted);
  assert.equal(funnel.sourceRetrieval.failedByReason['source_page_inaccessible:http_403'], 1);
  assert.ok(funnel.sourceRetrieval.failed >= 1);
  assert.equal(funnel.evidenceExtraction.extracted + funnel.evidenceExtraction.failed, funnel.evidenceExtraction.attempted);
  assert.equal(sumValues(funnel.evidenceExtraction.failedByReason), funnel.evidenceExtraction.failed);
  const failed = funnel.evidenceExtraction.failedByReason;
  assert.ok(failed.event_date_ambiguous >= 1, JSON.stringify(failed));
  assert.ok(failed.buyer_not_named >= 1, JSON.stringify(failed));
  assert.ok(failed.event_date_stale >= 1, JSON.stringify(failed));
  assert.ok(failed.event_date_not_current >= 1, JSON.stringify(failed));
  assert.ok(failed.no_service_territory_location >= 1, 'out-of-state event (Auburn, Alabama) cannot be admitted');
  assert.ok(failed.no_event_statement >= 1, 'vendor/department pages carry no buyer event');
  // Rejected investigations are reported, not omitted.
  assert.equal(routing.sourceInvestigations, funnel.sourceRetrieval.attempted);
  assert.ok(routing.sourceInvestigations > routing.sourceInvestigationsAccepted);

  // Qualification: credible events progress to durable qualification.
  const q = funnel.qualification;
  assert.equal(q.qualified + q.deferred + q.rejected + q.duplicates, q.evaluated);
  assert.equal(funnel.candidatesProduced, q.evaluated + funnel.inCycleDuplicates.count);
  const records = await triggerRecords(pool, mission.id);
  const delivered = records.filter(r => r.record_kind === 'delivered').map(r => r.organization_key).sort();
  assert.deepEqual(delivered, [CREDIBLE.elm.org, CREDIBLE.granite.org, CREDIBLE.pine.org].sort());
  const pending = records.filter(r => r.record_kind === 'inventory_pending').map(r => r.organization_key);
  assert.deepEqual(pending, [CREDIBLE.brookside.org], 'hiring stays deferred under the 20% cap');
  assert.equal(q.qualified, 3);
  assert.equal(q.deferred, 1);
  assert.equal(funnel.inCycleDuplicates.byReason.duplicate_organization_in_cycle, 1, 'cross-source duplicate of the same buyer');
  const byKey = Object.fromEntries(records.filter(r => r.record_kind === 'delivered').map(r => [r.organization_key, r.evidence]));
  assert.equal(byKey[CREDIBLE.granite.org].facilityLocation, 'Nashua, NH');
  assert.equal(byKey[CREDIBLE.elm.org].facilityLocation, 'Manchester, NH');
  assert.equal(byKey[CREDIBLE.pine.org].facilityLocation, 'Bedford, NH');

  // Negative controls: invalidated vendor pages, stale, wrong geography and future events never admitted.
  const admittedUrls = records.map(r => r.evidence?.evidenceUrl).filter(Boolean);
  for (const fixture of productionFixtures) {
    assert.ok(!admittedUrls.includes(fixture.link), `invalidated source stays out: ${fixture.link}`);
  }
  for (const row of [...Object.values(NEGATIVE), ...Object.values(AMBIGUOUS)]) {
    assert.ok(!admittedUrls.includes(row.serp.link), `not admitted: ${row.serp.link}`);
  }
  assert.ok(!records.some(r => /auburn, alabama|alabama/i.test(JSON.stringify(r.evidence))));

  // Every disposition is accountable by URL and reason.
  const dispositionByUrl = new Map(funnel.dispositions.filter(d => d.url).map(d => [d.url, d]));
  assert.equal(dispositionByUrl.get(NEGATIVE.staleEvent.serp.link).reason, 'event_evidence_incomplete:event_date_stale');
  assert.equal(dispositionByUrl.get(AMBIGUOUS.retrievalBlocked.serp.link).disposition, 'retrieval_failed');
  assert.equal(dispositionByUrl.get(CREDIBLE.granite.serp.link).disposition, 'qualified');
  assert.equal(dispositionByUrl.get(CREDIBLE.brookside.serp.link).disposition, 'deferred');
  assert.ok(funnel.dispositions.every(d => d.disposition && d.stage));

  // Max Scout delegation, zero enrichment, outbound disabled.
  assert.equal(scout.enrichmentConsidered || 0, 0);
  assert.equal(cycle.preparation?.preparedAdded || 0, 0);
  assert.equal(routing.cycleProviderUsage.byOperation.trigger_event_serp_query, 8);
  assert.equal(routing.cycleProviderUsage.serpQueries, 8);

  // Reconciliation: cycle-scoped spend is complete; unscoped provider spend in the window is surfaced.
  const targetingHash = targetingStrategyHash(mission.structuredMission.targetingStrategy);
  const scope = { tenantId: '10', missionId: mission.id, targetingHash, cycleId: cycle.cycleId };
  const clean = await buildAnchorTriggerEventReconciliationReport(pool, scope);
  assert.equal(clean.providerSpendFullyScoped, true);
  assert.deepEqual(clean.unscopedWindowUsage, []);
  await pool.query(
    `INSERT INTO api_usage_events (id, provider, agent_name, tenant_id, operation, status, estimated_usd, pricing_basis, usage, created_at)
     VALUES (gen_random_uuid(), 'google_places', 'PlacesProvider', 10, 'text_search', 'ok', 0.04, 'places_gross_upper_field_tier_2026_10_14', '{}'::jsonb, $1::timestamptz)`, [clean.executionWindow.completedAt]);
  const leaked = await buildAnchorTriggerEventReconciliationReport(pool, scope);
  assert.equal(leaked.providerSpendFullyScoped, false);
  assert.equal(leaked.unscopedWindowUsage[0].provider, 'google_places');
});
