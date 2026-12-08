'use strict';

/**
 * SPEC-SCOUT-P0-DISCOVERY-INTELLIGENCE-001 — buyer-oriented discovery planning,
 * result screens, cross-category evidence recovery and yield-aware scheduling.
 * Qualification standards are exercised unchanged at the end of each path.
 */
const test = require('node:test');
const assert = require('node:assert/strict');
const { TRIGGER_CATEGORIES: C, TRIGGER_CATEGORY_ALLOCATION } = require('../config/anchorTriggerEventTargeting');
const {
  buildCategoryQueryHints, CATEGORY_QUERY_HINTS, buildResearchObjectives,
} = require('../services/anchorTriggerEventResearchObjectives');
const { resolveTriggerEventTargeting } = require('../packages/acquisition-mission/AnchorTriggerEventTargeting');
const { investigateSerpHit, preScreenSerpHit } = require('../services/anchorTriggerEventSourceInvestigation');
const { qualifyTriggerEventCandidate } = require('../services/anchorTriggerEventQualification');
const { scheduleTriggerSerpWorkloads } = require('../services/anchorTriggerEventResearchScheduling');
const { createResearchFunnel } = require('../services/anchorTriggerEventResearchFunnel');
const { pageSentence } = require('./helpers/triggerEventFixturePages');

const targeting = resolveTriggerEventTargeting({ payload: { structuredMission: { targetingStrategy: { enabled: true, specId: 'ANCHOR-ACQ-TARGET-002' } } } });
const fetchOf = (pages) => async (url) => ({ ok: pages.has(url), status: pages.has(url) ? 200 : 404, url, text: pages.get(url) || '' });
const html = (text) => `<html><body><article><p>${text}</p><p>Facility operators published this notice for public review.</p></article></body></html>`;

test('query hints are buyer-event queries built from the mission vertical tiers', () => {
  for (const category of [C.opening_or_expansion, C.regulatory_or_compliance, C.construction_turnover_or_occupancy, C.hiring_shortage]) {
    const hints = buildCategoryQueryHints(category, targeting.verticalPriorities);
    assert.ok(hints.length >= 2 && hints.length <= 3, `${category}: bounded hint set`);
    for (const hint of hints) {
      assert.ok(hint.split(/\s+/).length <= 24, 'stays well inside the search engine term limit');
      assert.match(hint, /-janitorial|-site:indeed\.com/, 'excludes vendor / directory results');
    }
  }
  const joined = (c) => buildCategoryQueryHints(c, targeting.verticalPriorities).join(' || ');
  // Event phrasing the way the buyer or the public record reports it.
  assert.match(joined(C.opening_or_expansion), /"opened a new"/);
  assert.match(joined(C.regulatory_or_compliance), /"cited for"/);
  assert.match(joined(C.construction_turnover_or_occupancy), /"certificate of occupancy"/);
  assert.match(joined(C.hiring_shortage), /"unfilled custodial"/);
  // The production failure keywords are gone.
  const all = Object.values(CATEGORY_QUERY_HINTS).flat().join(' ');
  for (const retired of ['compliance remediation', 'tenant improvement', 'custodial job posting', 'sanitation inspection', 'new facility']) {
    assert.ok(!all.includes(retired), `retired generic hint "${retired}"`);
  }
  // Contractor results are excluded for construction; job boards for hiring.
  assert.match(joined(C.construction_turnover_or_occupancy), /-contractor/);
  assert.match(joined(C.hiring_shortage), /-site:ziprecruiter\.com/);
});

test('mission verticals drive the facility terms; verticals the gate cannot admit are not searched', () => {
  const only = buildCategoryQueryHints(C.opening_or_expansion, { tier1: ['school', 'manufacturer'], tier2: ['daycare', 'restaurant_foh'] });
  const text = only.join(' ');
  assert.match(text, /school/);
  assert.match(text, /manufacturing plant/);
  assert.ok(!/daycare|restaurant/.test(text), 'no admissible facility wording for those verticals');
  // Tier order is preserved: tier-1 wording appears before tier-2 wording.
  const tiered = buildCategoryQueryHints(C.opening_or_expansion, { tier1: ['manufacturer'], tier2: ['dealership'] }).join(' ');
  assert.ok(tiered.indexOf('manufacturing plant') < tiered.indexOf('dealership'));
  assert.deepEqual(buildCategoryQueryHints(C.opening_or_expansion, { tier1: ['daycare'], tier2: [] }), []);
});

test('objectives keep the full mission allocation and carry the buyer hints', () => {
  const objectives = buildResearchObjectives(targeting);
  assert.deepEqual(Object.fromEntries(objectives.objectives.map((o) => [o.triggerCategory, o.targetCount])), TRIGGER_CATEGORY_ALLOCATION);
  for (const o of objectives.objectives) assert.ok(o.queryHints.length >= 2, o.triggerCategory);
  assert.equal(objectives.outstandingCount, 30);
});

test('vendor advertising and job directories stop at the snippet screen; real events pass', () => {
  const screen = (hit, category) => preScreenSerpHit(hit, { triggerCategory: category });
  // Observed production failure patterns.
  assert.equal(screen({ link: 'https://www.advanced-mold-nh.com/mold-removal', title: 'Mold Removal and Remediation in Auburn, NH',
    snippet: 'We provide mold inspection and remediation services to residential and commercial customers.' }, C.regulatory_or_compliance).reason, 'vendor_advertising');
  assert.equal(screen({ link: 'https://www.acme-builders.com/tenant-improvement', title: 'Tenant Improvement Contractors Manchester NH',
    snippet: 'Our services include tenant improvement, build-outs and renovations. Request a quote today.' }, C.construction_turnover_or_occupancy).reason, 'vendor_advertising');
  assert.equal(screen({ link: 'https://www.indeed.com/q-custodian-jobs-l-Manchester,-NH.html', title: 'Custodian jobs in Manchester, NH',
    snippet: 'Apply to custodian vacancies. Unfilled positions updated daily.' }, C.hiring_shortage).reason, 'job_directory_listing');
  assert.equal(screen({ link: 'https://www.ziprecruiter.com/Jobs/Janitor/-in-Nashua,NH', title: 'Janitor jobs', snippet: 'vacancies' }, C.hiring_shortage).reason, 'job_directory_listing');
  // Positive controls stay admitted to source retrieval.
  assert.equal(screen({ link: 'https://www.nashuatelegraph-news.test/granite', title: 'Granite Distribution opens new Nashua distribution center',
    snippet: 'Granite Distribution opened a new warehouse on Commerce Drive.' }, C.opening_or_expansion).rejected, false);
  assert.equal(screen({ link: 'https://www.manchesternh-health.test/inspections/elm', title: 'Inspections: Elm Manufacturing cited',
    snippet: 'Elm Manufacturing was cited for sanitation violations. Remediation ordered.' }, C.regulatory_or_compliance).rejected, false);
  // A vendor-sounding snippet that carries an attributable event is NOT discarded.
  assert.equal(screen({ link: 'https://www.bizjournal.test/a', title: 'Pine Group opened a new office',
    snippet: 'Our services reporter: Pine Group opened a new office in Bedford.' }, C.opening_or_expansion).rejected, false);
});

test('cross-category recovery: an expansion found under a compliance query is evaluated as expansion', async () => {
  const link = 'https://www.nashuatelegraph-news.test/business/granite';
  const pages = new Map([[link, html(pageSentence(C.opening_or_expansion, 'Granite Distribution', 'Nashua, NH'))]]);
  const hit = { link, title: 'City compliance and inspection notices', snippet: 'Sanitation inspections and compliance notices for facilities.' };
  const ctx = { triggerCategory: C.regulatory_or_compliance, fetchPage: fetchOf(pages) };

  // Without any open alternate deficit the result stays a compliance miss (previous behavior).
  const alone = await investigateSerpHit(hit, ctx);
  assert.equal(alone.rejected, true);
  assert.equal(alone.stage, 'evidence_extraction');

  const recovered = await investigateSerpHit(hit, { ...ctx, alternateCategories: [C.opening_or_expansion] });
  assert.equal(recovered.rejected, false);
  assert.equal(recovered.candidate.primaryTriggerCategory, C.opening_or_expansion);
  assert.deepEqual(recovered.candidate.crossCategoryRecovery,
    { queriedCategory: C.regulatory_or_compliance, evaluatedCategory: C.opening_or_expansion, route: 'page_other_category' });
  assert.equal(recovered.candidate.triggerEvidence.sourceInvestigation.crossCategoryRecovery.evaluatedCategory, C.opening_or_expansion);

  // The unchanged qualification gate decides.
  const verdict = qualifyTriggerEventCandidate(recovered.candidate, { targeting });
  assert.equal(verdict.qualified, true, JSON.stringify(verdict));
  assert.equal(verdict.primaryTriggerCategory, C.opening_or_expansion);
  assert.equal(verdict.evidence.facilityLocation, 'Nashua, NH');
});

test('cross-category recovery by snippet: the page is fetched once and judged on its own text', async () => {
  const link = 'https://www.bedfordnh-planning.test/minutes';
  let fetches = 0;
  const pages = new Map([[link, html(pageSentence(C.construction_turnover_or_occupancy, 'Pine Office Group', 'Bedford, NH'))]]);
  const fetchPage = async (url) => { fetches += 1; return fetchOf(pages)(url); };
  const hit = { link, title: 'Planning board: certificate of occupancy approvals', snippet: 'Certificate of occupancy and building permits for commercial buildings.' };
  const out = await investigateSerpHit(hit, { triggerCategory: C.hiring_shortage, alternateCategories: [C.construction_turnover_or_occupancy], fetchPage });
  assert.equal(out.rejected, false);
  assert.equal(out.candidate.crossCategoryRecovery.route, 'snippet_other_category');
  assert.equal(fetches, 1);
});

test('cross-category recovery is deficit-bound, never purchasing, and never relaxes the gate', async () => {
  const mk = (sentence) => {
    const link = 'https://www.example-news.test/x';
    return { link, hit: { link, title: 'Notices', snippet: 'Notices for facilities.' },
      fetchPage: fetchOf(new Map([[link, html(sentence)]])) };
  };
  // A purchasing statement is never recovered through public web while it is not an alternate.
  const purchasing = mk(pageSentence(C.active_purchasing_or_renewal, 'Merrimack School District', 'Merrimack, NH'));
  const p = await investigateSerpHit(purchasing.hit, { triggerCategory: C.regulatory_or_compliance,
    alternateCategories: [C.active_purchasing_or_renewal], fetchPage: purchasing.fetchPage });
  assert.equal(p.rejected, true);
  // Stale, out-of-territory and unnamed-buyer events stay rejected under any alternate.
  const stale = mk('Old Mill Foods opened a new warehouse in Nashua, NH on March 3, 2024.');
  const s = await investigateSerpHit(stale.hit, { triggerCategory: C.regulatory_or_compliance,
    alternateCategories: [C.opening_or_expansion], fetchPage: stale.fetchPage });
  assert.equal(s.rejected, true);
  const abroad = mk(pageSentence(C.opening_or_expansion, 'Core Scientific', 'Auburn, Alabama'));
  const a = await investigateSerpHit(abroad.hit, { triggerCategory: C.regulatory_or_compliance,
    alternateCategories: [C.opening_or_expansion], fetchPage: abroad.fetchPage });
  assert.equal(a.rejected, true);
  const unnamed = mk('The company opened a new warehouse in Merrimack, NH on 2026-12-01.');
  const u = await investigateSerpHit(unnamed.hit, { triggerCategory: C.regulatory_or_compliance,
    alternateCategories: [C.opening_or_expansion], fetchPage: unnamed.fetchPage });
  assert.equal(u.rejected, true);
  // A satisfied category is not an alternate (the caller passes only open deficits).
  const good = mk(pageSentence(C.opening_or_expansion, 'Granite Distribution', 'Nashua, NH'));
  const g = await investigateSerpHit(good.hit, { triggerCategory: C.regulatory_or_compliance, alternateCategories: [], fetchPage: good.fetchPage });
  assert.equal(g.rejected, true);
});

test('a candidate recovered across categories is accounted for in the funnel', async () => {
  const link = 'https://www.nashuatelegraph-news.test/business/granite';
  const pages = new Map([[link, html(pageSentence(C.opening_or_expansion, 'Granite Distribution', 'Nashua, NH'))]]);
  const hit = { link, title: 'Compliance notices', snippet: 'Sanitation inspections and compliance notices.' };
  const outcome = await investigateSerpHit(hit, { triggerCategory: C.regulatory_or_compliance,
    alternateCategories: [C.opening_or_expansion], fetchPage: fetchOf(pages) });
  const funnel = createResearchFunnel();
  funnel.recordSearchWorkload({ workload: { triggerCategory: C.regulatory_or_compliance, city: 'Nashua' },
    response: { organicResults: [hit], requestCount: 1 }, outcomes: [{ hit, outcome }] });
  const snap = funnel.snapshot();
  assert.equal(snap.crossCategoryRecovery.candidates, 1);
  assert.deepEqual(snap.crossCategoryRecovery.byCategoryPair, { 'regulatory_or_compliance->opening_or_expansion': 1 });
  assert.equal(snap.dispositions[0].evaluatedCategory, C.opening_or_expansion);
  assert.equal(snap.candidatesProduced, 1);
});

// ---------------------------------------------------------------- scheduling
const CITIES = ['Manchester', 'Bedford', 'Londonderry', 'Hooksett'];
function workloads({ procurement = false } = {}) {
  const rows = [];
  for (const category of [C.opening_or_expansion, C.regulatory_or_compliance, C.construction_turnover_or_occupancy, C.hiring_shortage, C.active_purchasing_or_renewal]) {
    const hints = buildCategoryQueryHints(category, targeting.verticalPriorities);
    for (const city of CITIES) {
      hints.forEach((hint, hintRank) => rows.push({ id: `${city}|${category}|${hint}`, city, concept: hint, queryHint: hint, hintRank,
        source: 'trigger_event_public_web', triggerCategory: category }));
    }
    if (procurement && category === C.active_purchasing_or_renewal) {
      rows.push({ id: `Manchester|${category}|gp`, city: 'Manchester', concept: 'government_procurement', source: 'government_procurement', triggerCategory: category });
    }
  }
  return rows;
}
const DEFICITS = { ...TRIGGER_CATEGORY_ALLOCATION };
const research = (searched = []) => ({ objectives: [], geographyCoverage: { authorizedCities: CITIES, searched } });
const schedule = (opts) => scheduleTriggerSerpWorkloads(workloads(), { serpQueryBudget: 8, cycleKey: 'c', allocation: { deficits: DEFICITS }, procurementLive: false, ...opts });

test('procurement off: no purchasing capacity is spent and the deficit is preserved', () => {
  const out = schedule({ triggerEventResearch: research() });
  assert.equal(out.scheduling.serpScheduled, 8);
  assert.ok(out.workloads.every((w) => w.triggerCategory !== C.active_purchasing_or_renewal), 'all eight searches serve other categories');
  assert.ok(out.scheduling.purchasingPublicWebDeferred >= CITIES.length);
  assert.equal(out.scheduling.deficits[C.active_purchasing_or_renewal], 8, 'purchasing deficit unchanged');
  assert.deepEqual(new Set(out.scheduling.categoriesRepresented),
    new Set([C.opening_or_expansion, C.regulatory_or_compliance, C.construction_turnover_or_occupancy, C.hiring_shortage]));
  // Procurement lane live restores only the authoritative procurement workload; public-web
  // purchasing discovery stays deferred until the authoritative-notice work (#1264) is approved.
  const live = scheduleTriggerSerpWorkloads(workloads({ procurement: true }), { serpQueryBudget: 8, cycleKey: 'c',
    allocation: { deficits: DEFICITS }, procurementLive: true, triggerEventResearch: research() });
  assert.ok(live.workloads.every((w) => w.triggerCategory !== C.active_purchasing_or_renewal || w.source !== 'trigger_event_public_web'));
  assert.ok(live.scheduling.purchasingPublicWebDeferred >= CITIES.length);
});

test('a barren strategy is demoted within a city, never removed; geography and deficits still decide', () => {
  const [hint0, hint1, hint2] = buildCategoryQueryHints(C.regulatory_or_compliance, targeting.verticalPriorities);
  const cat = C.regulatory_or_compliance;
  // Every hint has been searched once per city (equal counts), so only yield evidence separates them.
  const history = (yieldOf0) => CITIES.flatMap((city) => [
    { triggerCategory: cat, city, queryHint: hint0, count: 1, ...yieldOf0 },
    { triggerCategory: cat, city, queryHint: hint1, count: 1 },
    { triggerCategory: cat, city, queryHint: hint2, count: 1 },
  ]);
  const barren = { yieldSearches: 1, organicResults: 8, candidates: 0 };
  const searched = history(barren);
  const picks = (rows) => rows.filter((w) => w.triggerCategory === cat).map((w) => w.queryHint);
  const fresh = schedule({ triggerEventResearch: research(history({})) });
  assert.ok(picks(fresh.workloads).every((h) => h === hint0), 'with equal history the first-ranked hint leads');
  const after = schedule({ triggerEventResearch: research(searched) });
  assert.ok(picks(after.workloads).length >= 1);
  assert.ok(picks(after.workloads).every((h) => h !== hint0), 'barren hint is demoted below untried strategies');
  assert.equal(after.scheduling.lowYieldDemoted, 0, 'nothing demoted is selected while alternatives exist');

  // A hint with no yield evidence (failed/empty searches) is not "barren".
  assert.ok(picks(schedule({ triggerEventResearch: research(history({ ...barren, organicResults: 0 })) }).workloads).every((h) => h === hint0));
  // Fewer than three searches is not demonstrable either (two cities only).
  const two = history(barren).filter((r) => r.queryHint !== hint0 || ['Manchester', 'Bedford'].includes(r.city));
  assert.ok(picks(schedule({ triggerEventResearch: research(two) }).workloads).every((h) => h === hint0 || h === hint1 || h === hint2));
  assert.ok(picks(schedule({ triggerEventResearch: research(two) }).workloads).some((h) => h === hint0));
  // A productive hint is never demoted.
  const productive = history({ ...barren, candidates: 1 });
  assert.ok(picks(schedule({ triggerEventResearch: research(productive) }).workloads).every((h) => h === hint0));

  // Geographic coverage is preserved: least-searched cities still come first.
  const cities = (rows) => rows.filter((w) => w.triggerCategory === cat).map((w) => w.city);
  const covered = schedule({ triggerEventResearch: research([
    { triggerCategory: cat, city: 'Manchester', queryHint: hint1, count: 3 },
    { triggerCategory: cat, city: 'Bedford', queryHint: hint1, count: 3 },
  ]) });
  assert.ok(cities(covered.workloads).every((c) => ['Londonderry', 'Hooksett'].includes(c)));
  // Deficit-driven category order is unchanged by yield history.
  const big = schedule({ allocation: { deficits: { ...DEFICITS, [C.hiring_shortage]: 0 } }, triggerEventResearch: research(searched) });
  assert.ok(!big.workloads.some((w) => w.triggerCategory === C.hiring_shortage));
  // If every strategy of a category is barren the category is still researched (a deficit is never silently dropped).
  const allBarren = buildCategoryQueryHints(cat, targeting.verticalPriorities).flatMap((h) => CITIES.map((city) => (
    { triggerCategory: cat, city, queryHint: h, count: 3, yieldSearches: 3, organicResults: 24, candidates: 0 })));
  const stillCovered = schedule({ triggerEventResearch: research(allBarren) });
  assert.ok(stillCovered.workloads.some((w) => w.triggerCategory === cat));
  assert.ok(stillCovered.scheduling.lowYieldDemoted >= 1, 'reported, not hidden');
});
