'use strict';

/**
 * SPEC-SCOUT-P0-DISCOVERY-INTELLIGENCE-001 — canonical end-to-end replay on
 * disposable PostgreSQL.
 *
 * runBoundedMaxOutboundControl → Max delegation → Scout coverage plan (buyer
 * event queries) → SerpAPI response → snippet screen → source retrieval →
 * cross-category extraction → unchanged qualification → durable allocation.
 * Only axios.get (SerpAPI and public pages) is replaced. Result sets reproduce the
 * production failure patterns (remediation vendors, tenant-improvement
 * contractors, job directories, stale and out-of-state expansion announcements)
 * beside realistic positive controls. Never skips: missing PostgreSQL fails.
 */
const test = require('node:test');
const assert = require('node:assert/strict');
const axios = require('axios');
const { TRIGGER_CATEGORIES: C } = require('../config/anchorTriggerEventTargeting');
const productionFixtures = require('./helpers/anchorProductionTriggerFixtures');
const { pageSentence, fixtureEventDate } = require('./helpers/triggerEventFixturePages');
const { runBoundedMaxOutboundControl } = require('../services/governedOutboundControlDispatch');
const { buildAnchorTriggerEventReconciliationReport } = require('../services/anchorTriggerEventReconciliationReport');
const { loadMissionAllocationState } = require('../services/anchorTriggerEventAllocationStore');
const { targetingStrategyHash } = require('../packages/acquisition-mission/AnchorTriggerEventTargeting');
const { resolveMissionResearchObjectives } = require('../services/anchorTriggerEventResearchObjectives');
const {
  startHarness, installMission, seedLegacyBacklog, controlOptions, serpUsage, triggerRecords,
} = require('./helpers/anchorTriggerEntrypointHarness');

const page = (text) => `<html><body><nav>Home News Departments</nav><article><p>${text}</p>
<p>Facility operators published this notice for public review.</p></article><footer>&copy; 2026</footer></body></html>`;
const organic = (position, title, link, snippet) => ({ position, title, link, snippet, displayed_link: link.replace(/^https?:\/\//, '') });

let unique = 0;
const nextName = (prefix) => `${prefix} ${['Alder', 'Birch', 'Cedar', 'Dune', 'Ember', 'Fern', 'Grove', 'Harbor', 'Iris', 'Juniper'][unique++ % 10]} ${unique}`;

// ---- Production-shaped result patterns ---------------------------------------
const VENDOR_COMPLIANCE = [
  organic(1, 'Mold Removal and Remediation in Auburn, NH', 'https://www.advanced-mold-nh.com/mold-removal-auburn-nh-black-mold-remediation.html',
    'We provide mold inspection and remediation services to residential and commercial customers in Auburn, NH.'),
  organic(2, 'Mold Testing & Remediation Consulting | The Lawson Group', 'https://thelawsongroup.com/health-safety-consulting/mold-testing-remediation-consulting/',
    'Our consultants provide mold testing, inspection, compliance and remediation consulting. Request a quote.'),
];
const CONTRACTOR_CONSTRUCTION = [
  organic(1, 'Commercial Tenant Improvement Contractors | Granite State Build-Outs', 'https://www.granitestate-buildouts.test/tenant-improvement',
    'Our services include tenant improvement, renovation and build-out for offices. Request a quote today. Licensed and insured.'),
  organic(2, 'Building Inspector | Auburn, NH', 'https://www.auburnnh.gov/207/building-inspector',
    'The Building Inspector issues permits and carries out inspections for construction, renovation, and occupancy in Auburn, NH.'),
];
const DIRECTORIES_HIRING = [
  organic(1, 'Custodian Jobs in Manchester, NH', 'https://www.indeed.com/q-custodian-l-manchester,-nh-jobs.html',
    'Apply to custodian vacancies. Unfilled positions updated daily. Staffing shortage?'),
  organic(2, 'Janitor Jobs in Nashua, NH', 'https://www.ziprecruiter.com/Jobs/Janitor/-in-Nashua,NH', 'Custodial vacancies near you.'),
  organic(3, 'SAU 15 Maintenance/Custodial Vacancies', 'https://www.applitrack.com/sau15/onlineapp/default.aspx?category=maintenance%2fcustodial',
    'School Administrative Unit 15 lists maintenance and custodial vacancies. View open positions, job postings, and application instructions.'),
];
const STALE_AND_WRONG_EXPANSION = [
  { hit: organic(1, 'Old Mill Foods opened new location', 'https://www.example-news.test/old-mill-foods', 'Old Mill Foods opened a new location in Nashua, NH ...'),
    html: page('Old Mill Foods opened a new warehouse in Nashua, NH on March 3, 2024.') },
  { hit: organic(2, 'Core Scientific announces expansion into Auburn, Alabama', 'https://investors.corescientific.com/news-events/press-releases/detail/107/core-scientific-auburn',
    'Core Scientific opened a new high-performance computing facility in Auburn, Alabama. The company announced the expansion.'),
    html: page('Core Scientific opened a new high-performance computing facility in Auburn, Alabama on June 15, 2026.') },
  { hit: organic(3, 'New distribution center opens in Merrimack', 'https://www.example-news.test/merrimack-center',
    'A new distribution center opens in Merrimack; the expansion was announced this week.'),
    html: page(`The company opened a new warehouse in Merrimack, NH on ${fixtureEventDate(C.opening_or_expansion)}.`) },
];

function credible(category, city, prefix) {
  const name = nextName(prefix);
  const slug = name.toLowerCase().replace(/[^a-z0-9]+/g, '-');
  const link = `https://www.nh-business-news.test/${category}/${slug}`;
  return { name, link, hit: organic(1, `${name}: ${category}`, link, `${name} notice. ${pageSentence(category, name, `${city}, NH`).slice(0, 90)}`),
    html: page(pageSentence(category, name, `${city}, NH`)) };
}

const CITY_AT_END = /([A-Za-z ]+?),? NH\s*$/;
function installNetwork(t, source, allocation, scenario) {
  const hintIndex = new Map(); // lowercased hint -> { category, index }
  for (const row of resolveMissionResearchObjectives(source, allocation).objectives) {
    (row.queryHints || []).forEach((hint, index) => hintIndex.set(hint.toLowerCase(), { category: row.triggerCategory, index }));
  }
  const serpCalls = [];
  const pageFetches = [];
  const pages = new Map();
  const original = axios.get;
  const nth = {};
  axios.get = async (url, opts = {}) => {
    if (String(url).includes('serpapi.com')) {
      const query = String(opts.params?.q || '');
      const found = [...hintIndex.entries()].find(([hint]) => query.toLowerCase().includes(hint));
      const meta = found ? found[1] : { category: null, index: null };
      const city = CITY_AT_END.exec(query)?.[1]?.trim() || null;
      const n = nth[meta.category] = (nth[meta.category] ?? -1) + 1;
      serpCalls.push({ query, ...meta, city });
      const results = meta.category ? scenario({ ...meta, city, nth: n }) : [];
      for (const r of results) if (r.html !== undefined) pages.set(r.hit.link, r.html);
      return { status: 200, data: { organic_results: results.map((r) => r.hit) } };
    }
    pageFetches.push(url);
    return pages.has(url)
      ? { status: 200, data: pages.get(url), request: { res: { responseURL: url } } }
      : { status: 404, data: '', request: { res: { responseURL: url } } };
  };
  t.after(() => { axios.get = original; });
  return { serpCalls, pageFetches };
}
const noHtml = (hits) => hits.map((hit) => ({ hit }));

test('replay: buyer-oriented search, vendor/directory/stale patterns rejected, cross-category evidence recovered', { timeout: 300000 }, async (t) => {
  const pool = await startHarness(t);
  const { mission, source } = await installMission(pool);
  await seedLegacyBacklog(pool, mission);
  const state0 = await loadMissionAllocationState(pool, source);

  // Cross-source expansion announced on a page a COMPLIANCE query returns.
  const hidden = credible(C.opening_or_expansion, 'Nashua', 'Granite Distribution');
  const credibleByCategory = {
    [C.regulatory_or_compliance]: credible(C.regulatory_or_compliance, 'Manchester', 'Elm Manufacturing'),
    [C.construction_turnover_or_occupancy]: credible(C.construction_turnover_or_occupancy, 'Bedford', 'Pine Office Group'),
    [C.hiring_shortage]: credible(C.hiring_shortage, 'Goffstown', 'Brookside School District'),
    [C.opening_or_expansion]: credible(C.opening_or_expansion, 'Hooksett', 'Maple Logistics'),
  };
  const crossHit = organic(3, 'Health Department sanitation inspection and compliance notices', 'https://www.nashuanh-health.test/notices/compliance',
    'Sanitation inspections and compliance notices for facilities across the region.');
  const crossHtml = page(`${pageSentence(C.opening_or_expansion, hidden.name, 'Nashua, NH')} Separate notice: routine sanitation inspections continue.`);

  const scenario = ({ category, nth }) => {
    if (nth > 0) return [];
    switch (category) {
      case C.regulatory_or_compliance:
        return [...noHtml(VENDOR_COMPLIANCE), { hit: crossHit, html: crossHtml }, credibleByCategory[category]];
      case C.construction_turnover_or_occupancy:
        return [...noHtml(CONTRACTOR_CONSTRUCTION.slice(0, 1)), { hit: CONTRACTOR_CONSTRUCTION[1], html: page(CONTRACTOR_CONSTRUCTION[1].snippet) }, credibleByCategory[category]];
      case C.hiring_shortage:
        return [...noHtml(DIRECTORIES_HIRING.slice(0, 2)), { hit: DIRECTORIES_HIRING[2], html: page(DIRECTORIES_HIRING[2].snippet) }, credibleByCategory[category]];
      case C.opening_or_expansion:
        return [...STALE_AND_WRONG_EXPANSION, credibleByCategory[category]];
      default:
        return [];
    }
  };
  const net = installNetwork(t, source, state0.allocation, scenario);

  const cycle = await runBoundedMaxOutboundControl(controlOptions(pool));
  assert.ok(cycle.programId && !cycle.halted, `control loop must complete: ${cycle.halted}`);
  assert.equal(cycle.scout.discovery.delegated, true);

  // ---- Existing mission, allocation, ceiling and cap are preserved
  const targetingHash = targetingStrategyHash(mission.structuredMission.targetingStrategy);
  assert.equal(state0.targetingStrategyHash, targetingHash);
  const plan = cycle.scout.discovery.result.payload.discoveryPlan;
  assert.equal(plan.serpScheduling.serpScheduled, 8, 'eight-query cap, fully used');
  assert.equal(net.serpCalls.length, 8);
  const usage = await serpUsage(pool, mission.id);
  assert.equal(usage.length, 8);
  assert.ok(usage.every((r) => r.status === 'ok' && r.scope === 'anchor_trigger_event_research' && r.cycle === cycle.cycleId));
  assert.ok(usage.reduce((n, r) => n + r.usd, 0) <= 2, '$2 ceiling');

  // ---- Buyer-oriented, event-specific searches; purchasing consumes nothing while procurement is off
  assert.ok(net.serpCalls.every((c) => c.category && c.category !== C.active_purchasing_or_renewal), 'no purchasing query');
  assert.equal(plan.workloads.filter((w) => w.source === 'government_procurement').length, 0);
  assert.ok(plan.serpScheduling.purchasingPublicWebDeferred >= 1);
  assert.deepEqual(new Set(net.serpCalls.map((c) => c.category)),
    new Set([C.opening_or_expansion, C.regulatory_or_compliance, C.construction_turnover_or_occupancy, C.hiring_shortage]));
  for (const call of net.serpCalls) {
    assert.match(call.query, /-janitorial|-site:indeed\.com/, 'vendor/directory exclusions are in the provider query');
    assert.ok(!/compliance remediation|tenant improvement|custodial job posting/i.test(call.query), call.query);
    assert.equal(call.index, 0, 'first cycle leads with the tier-1 hint');
  }
  assert.ok(new Set(net.serpCalls.map((c) => c.city)).size >= 2, 'each category covers its least-searched cities');
  const state1 = await loadMissionAllocationState(pool, source);
  assert.equal(state1.allocation.deficits[C.active_purchasing_or_renewal], 8, 'purchasing deficit preserved');
  assert.equal(state1.targetingStrategyHash, targetingHash);

  // ---- Failure patterns stop where they belong; vendor/directory pages are never fetched
  const funnel = cycle.triggerEventExecution.researchFunnel;
  assert.equal(funnel.accounting.accountable, true, JSON.stringify(funnel.accounting));
  const byUrl = new Map(funnel.dispositions.filter((d) => d.url).map((d) => [d.url, d]));
  for (const hit of [...VENDOR_COMPLIANCE, CONTRACTOR_CONSTRUCTION[0]]) {
    assert.equal(byUrl.get(hit.link)?.reason, 'vendor_advertising', hit.link);
    assert.ok(!net.pageFetches.includes(hit.link), `vendor page not fetched: ${hit.link}`);
  }
  for (const hit of DIRECTORIES_HIRING.slice(0, 2)) {
    assert.equal(byUrl.get(hit.link)?.reason, 'job_directory_listing', hit.link);
    assert.ok(!net.pageFetches.includes(hit.link));
  }
  assert.ok(funnel.preliminaryScreening.rejectedByReason.vendor_advertising >= 3);
  assert.ok(funnel.preliminaryScreening.rejectedByReason.job_directory_listing >= 2);
  assert.equal(byUrl.get(STALE_AND_WRONG_EXPANSION[0].hit.link).reason, 'event_evidence_incomplete:event_date_stale');
  assert.equal(byUrl.get(STALE_AND_WRONG_EXPANSION[1].hit.link).reason, 'event_evidence_incomplete:no_service_territory_location');
  assert.equal(byUrl.get(STALE_AND_WRONG_EXPANSION[2].hit.link).reason, 'event_evidence_incomplete:buyer_not_named');
  assert.match(byUrl.get(CONTRACTOR_CONSTRUCTION[1].link).reason, /^event_evidence_incomplete:/, 'department page has no buyer event');
  assert.match(byUrl.get(DIRECTORIES_HIRING[2].link).reason, /^event_evidence_incomplete:/, 'job board posting is not a buyer report');

  // ---- Cross-category evidence recovery
  assert.equal(funnel.crossCategoryRecovery.candidates, 1);
  assert.deepEqual(funnel.crossCategoryRecovery.byCategoryPair, { 'regulatory_or_compliance->opening_or_expansion': 1 });
  assert.equal(byUrl.get(crossHit.link).disposition, 'qualified');
  const records = await triggerRecords(pool, mission.id);
  const delivered = records.filter((r) => r.record_kind === 'delivered' || r.record_kind === 'inventory_pending');
  const recovered = delivered.find((r) => r.evidence.evidenceUrl === crossHit.link);
  assert.ok(recovered, 'expansion found under a compliance query is admitted');
  assert.equal(recovered.primary_trigger_category, C.opening_or_expansion);
  assert.equal(recovered.evidence.facilityLocation, 'Nashua, NH');
  assert.equal(recovered.evidence.sourceInvestigation.crossCategoryRecovery.queriedCategory, C.regulatory_or_compliance);
  assert.equal(recovered.evidence.sourceInvestigation.evidenceAuthority, 'source_page_excerpt');
  // Positive controls qualify in their own category; nothing from the failure set is admitted.
  for (const [category, row] of Object.entries(credibleByCategory)) {
    const rec = records.find((r) => r.evidence?.evidenceUrl === row.link);
    assert.ok(rec, `credible ${category} event admitted`);
    assert.equal(rec.primary_trigger_category, category);
  }
  const admitted = new Set(records.map((r) => r.evidence?.evidenceUrl).filter(Boolean));
  for (const fixture of productionFixtures) assert.ok(!admitted.has(fixture.link), fixture.link);
  for (const row of STALE_AND_WRONG_EXPANSION) assert.ok(!admitted.has(row.hit.link), row.hit.link);
  const q = funnel.qualification;
  assert.equal(q.qualified + q.deferred + q.rejected + q.duplicates, q.evaluated);
  const state2 = await loadMissionAllocationState(pool, source);
  assert.equal(state2.allocation.qualifiedByCategory[C.opening_or_expansion], 2, 'recovered + credible expansion');

  // ---- Zero enrichment, zero outbound, spend exactly attributed to the cycle
  assert.equal(cycle.scout.enrichmentConsidered || 0, 0);
  assert.equal(cycle.preparation?.preparedAdded || 0, 0);
  const { rows: other } = await pool.query(
    `SELECT count(*)::int AS n FROM api_usage_events WHERE provider IN ('hunter','prospeo','bouncer','google_places')`);
  assert.equal(other[0].n, 0);
  const scope = { tenantId: '10', missionId: mission.id, targetingHash, cycleId: cycle.cycleId };
  const reconciled = await buildAnchorTriggerEventReconciliationReport(pool, scope);
  assert.equal(reconciled.providerSpendFullyScoped, true, JSON.stringify(reconciled.unscopedWindowUsage));
  assert.equal(reconciled.providerUsage.find((r) => r.operation === 'trigger_event_serp_query').calls, 8);

  // Each search recorded what it yielded, on its own reservation.
  const { rows: yields } = await pool.query(
    `SELECT usage->>'triggerCategory' AS category, (usage->'yield'->>'organicResults')::int AS organic,
            (usage->'yield'->>'candidates')::int AS candidates, (usage->'yield'->>'crossCategory')::int AS cross
       FROM api_usage_events WHERE mission_id = $1 AND provider = 'serpapi'`, [mission.id]);
  assert.equal(yields.length, 8);
  assert.ok(yields.every((r) => r.organic != null && r.candidates != null));
  assert.equal(yields.reduce((n, r) => n + r.cross, 0), 1);
});

test('replay: a strategy that yields only vendors is demoted across cycles; geography and deficits keep rotating', { timeout: 300000 }, async (t) => {
  const pool = await startHarness(t);
  const { mission, source } = await installMission(pool);
  await seedLegacyBacklog(pool, mission);
  const state0 = await loadMissionAllocationState(pool, source);
  const vendorOnly = (category, n) => [
    organic(1, `Sanitation compliance consulting ${n}`, `https://vendor-${n}.test/compliance`, 'We provide sanitation compliance consulting. Request a quote. Inspection services for facilities.'),
    organic(2, `Mold remediation ${n}`, `https://vendor2-${n}.test/mold`, 'Our services: inspection and remediation of violations. Free estimate.'),
  ];
  let calls = 0;
  const scenario = ({ category, index }) => {
    calls += 1;
    // The first-ranked compliance strategy only ever returns vendors; everything else reports real events.
    if (category === C.regulatory_or_compliance && index === 0) return noHtml(vendorOnly(category, calls));
    const row = credible(category, ['Manchester', 'Bedford', 'Londonderry', 'Hooksett'][calls % 4], 'Buyer');
    return [row];
  };
  const net = installNetwork(t, source, state0.allocation, scenario);

  const compliance = [];
  for (let i = 1; i <= 4; i += 1) {
    const before = net.serpCalls.length;
    const cycle = await runBoundedMaxOutboundControl(controlOptions(pool));
    assert.ok(cycle.programId && !cycle.halted, `cycle ${i}: ${cycle.halted}`);
    const made = net.serpCalls.slice(before);
    assert.ok(made.length >= 1 && made.length <= 8, `cycle ${i}: within the eight-query cap`);
    compliance.push(made.filter((c) => c.category === C.regulatory_or_compliance));
    assert.ok((await serpUsage(pool, mission.id)).filter((r) => r.cycle === cycle.cycleId).reduce((n, r) => n + r.usd, 0) <= 2);
    assert.equal(cycle.triggerEventExecution.cycleProviderUsage.serpQueries, made.length);
  }
  // Cycles 1-2 search the tier-1 strategy (4 vendor-only searches); afterwards it is barren evidence.
  assert.ok(compliance[0].length >= 1 && compliance[0].every((c) => c.index === 0));
  const barrenSearches = compliance.slice(0, 2).flat().filter((c) => c.index === 0).length;
  assert.ok(barrenSearches >= 3, `enough evidence gathered (${barrenSearches})`);
  const later = compliance.slice(2).flat();
  assert.ok(later.length >= 1, 'the compliance deficit is still researched');
  assert.ok(later.every((c) => c.index !== 0), `demoted strategy is not repeated: ${JSON.stringify(later.map((c) => c.index))}`);
  // Geographic coverage rotated: later cycles reached cities the barren strategy never used.
  const cityCoverage = new Set(compliance.flat().map((c) => c.city));
  assert.ok(cityCoverage.size >= 3, `cities covered: ${[...cityCoverage]}`);
  // The yield evidence is durable and exact.
  const { rows } = await pool.query(
    `SELECT usage->>'queryHint' AS hint, count(*)::int AS searches, sum((usage->'yield'->>'organicResults')::int)::int AS organic,
            sum((usage->'yield'->>'candidates')::int)::int AS candidates
       FROM api_usage_events WHERE mission_id = $1 AND operation = 'trigger_event_serp_query' AND usage->>'triggerCategory' = $2
      GROUP BY 1`, [mission.id, C.regulatory_or_compliance]);
  const barren = rows.find((r) => r.candidates === 0);
  assert.ok(barren && barren.searches >= 3 && barren.organic > 0);
  const state = await loadMissionAllocationState(pool, source);
  assert.equal(state.allocation.deficits[C.active_purchasing_or_renewal], 8, 'purchasing deficit preserved across cycles');
});
