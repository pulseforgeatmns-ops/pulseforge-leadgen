'use strict';

// SPEC-SCOUT-P0-YIELD-001 — unit coverage for the yield-recovery corrections.
require('./helpers/denyExternalProviders.cjs');
const test = require('node:test');
const assert = require('node:assert/strict');
const { TRIGGER_CATEGORIES: C } = require('../config/anchorTriggerEventTargeting');
const { preScreenSerpHit, investigateSerpHit } = require('../services/anchorTriggerEventSourceInvestigation');
const { diagnoseTriggerEvent } = require('../services/anchorTriggerEventObservation');
const { stripHtml, extractDatesFromText } = require('../services/anchorTriggerEventSourcePage');
const { scheduleTriggerSerpWorkloads } = require('../services/anchorTriggerEventResearchScheduling');
const { normalizeLimits } = require('../services/anchorTriggerEventResearchBudget');
const { createResearchFunnel, mergeFunnelSnapshots, funnelAccounting } = require('../services/anchorTriggerEventResearchFunnel');

const today = new Date();
const daysAgo = (n) => { const d = new Date(today); d.setUTCDate(d.getUTCDate() - n); return d.toISOString().slice(0, 10); };

test('snippet screen accepts inflected credible events and still rejects non-events', () => {
  const pass = (category, snippet) => assert.equal(
    preScreenSerpHit({ link: 'https://x.test/a', title: 'Notice', snippet }, { triggerCategory: category }).rejected, false, snippet);
  pass(C.regulatory_or_compliance, 'Health department inspections found sanitation violations at the plant.');
  pass(C.construction_turnover_or_occupancy, 'Building permits issued for tenant improvements.');
  pass(C.active_purchasing_or_renewal, 'City issues RFPs and solicitations for janitorial services.');
  pass(C.opening_or_expansion, 'Granite Distribution opens new Nashua warehouse.');
  pass(C.hiring_shortage, 'District has unfilled custodial vacancies.');
  const generic = preScreenSerpHit({ link: 'https://v.test/', title: 'Commercial cleaning', snippet: 'Janitorial services. We clean offices.' },
    { triggerCategory: C.opening_or_expansion });
  assert.deepEqual([generic.rejected, generic.stage, generic.reason], [true, 'preliminary_screening', 'generic_business_description']);
  const none = preScreenSerpHit({ link: 'https://v.test/', title: 'About us', snippet: 'Our team and our values.' },
    { triggerCategory: C.opening_or_expansion });
  assert.equal(none.reason, 'trigger_event_not_supported_by_snippet');
});

test('page extraction handles real page structure without weakening identity, geography or freshness', () => {
  const html = (p) => `<html><head><title>News</title></head><body><nav><ul><li>Home</li><li>Contact</li></ul></nav><h1>Granite Opens Nashua Facility</h1>${p}</body></html>`;
  const text = (p) => stripHtml(html(p));
  const ok = diagnoseTriggerEvent(text(`<p>NASHUA, N.H. &mdash; Granite Distribution Inc. opened a new distribution center at 100 Commerce Dr. in Nashua, NH on ${daysAgo(4)}.</p>`), C.opening_or_expansion);
  assert.equal(ok.observation.organizationName, 'Granite Distribution Inc.', 'headline and dateline are not part of the buyer');
  assert.equal(ok.observation.facilityLocation, 'Nashua, NH');

  const reason = (p, cat = C.opening_or_expansion) => diagnoseTriggerEvent(text(p), cat).reason;
  assert.equal(reason(`<p>Yesterday, Granite Distribution opened a new warehouse in Nashua, NH on ${daysAgo(4)}.</p>`), 'buyer_not_named');
  assert.equal(reason(`<p>The company opened a new warehouse in Nashua, NH on ${daysAgo(4)}.</p>`), 'buyer_not_named');
  assert.equal(reason(`<p>Core Scientific opened a new data center in Auburn, Alabama on ${daysAgo(4)}.</p>`), 'no_service_territory_location');
  assert.equal(reason(`<p>Old Mill Foods opened a new warehouse in Nashua, NH on March 3, 2024.</p>`), 'event_date_stale');
  assert.equal(reason(`<p>Old Mill Foods opened a new warehouse in Nashua, NH on ${daysAgo(4)} and on ${daysAgo(9)}.</p>`), 'event_date_ambiguous');
  assert.equal(reason(`<p>Old Mill Foods opened a new warehouse in Nashua, NH.</p>`), 'date_not_attached_to_event');
  assert.equal(reason('<p>We provide mold testing and remediation consulting.</p>', C.regulatory_or_compliance), 'no_event_statement');
  assert.equal(reason(`<p>Old Mill Foods opened a new warehouse in Nashua, NH and in Bedford, NH on ${daysAgo(4)}.</p>`), 'multiple_locations');
  const future = new Date(today); future.setUTCDate(future.getUTCDate() + 40);
  assert.equal(reason(`<p>Cedar Holdings completed a commercial office in Bedford, NH on ${future.toISOString().slice(0, 10)}.</p>`,
    C.construction_turnover_or_occupancy), 'event_date_not_current');
});

test('abbreviated month and U.S. numeric dates parse; invalid dates do not', () => {
  assert.deepEqual(extractDatesFromText('on Dec. 15, 2026'), ['2026-12-15']);
  assert.deepEqual(extractDatesFromText('on Sept 9th, 2026'), ['2026-09-09']);
  assert.deepEqual(extractDatesFromText('as of 11/4/2026'), ['2026-11-04']);
  assert.deepEqual(extractDatesFromText('on Feb. 31, 2026 and 13/40/2026'), []);
});

test('investigation returns an accountable stage and reason for every rejection', async () => {
  const fetchPage = async (url) => (url.includes('blocked')
    ? { ok: false, status: 403, url, text: '' }
    : { ok: true, status: 200, url, text: '<html><body><p>We provide mold testing, inspection, compliance and remediation consulting for workplaces across New Hampshire.</p></body></html>' });
  const ctx = { triggerCategory: C.regulatory_or_compliance, fetchPage };
  const hit = { title: 'Mold inspection compliance remediation', snippet: 'inspection compliance remediation services' };
  const blocked = await investigateSerpHit({ ...hit, link: 'https://x.test/blocked' }, ctx);
  assert.deepEqual([blocked.stage, blocked.reason, blocked.detail], ['source_retrieval', 'source_page_inaccessible', 'http_403']);
  const vendor = await investigateSerpHit({ ...hit, link: 'https://x.test/vendor' }, ctx);
  assert.deepEqual([vendor.stage, vendor.reason, vendor.detail], ['evidence_extraction', 'event_evidence_incomplete', 'no_event_statement']);
});

test('a disabled procurement lane does not consume a shared Serp slot; limits default to the shared eight', () => {
  const workloads = [
    { id: 'p', city: 'Manchester NH', source: 'government_procurement', triggerCategory: C.active_purchasing_or_renewal },
    ...['opening_or_expansion', 'regulatory_or_compliance'].flatMap(cat => ['Manchester NH', 'Bedford NH'].map(city => (
      { id: `${cat}${city}`, city, source: 'trigger_event_public_web', triggerCategory: cat, queryHint: 'h' }))),
  ];
  const off = scheduleTriggerSerpWorkloads(workloads, { serpQueryBudget: 3, procurementLive: false });
  assert.equal(off.workloads.filter(w => w.source === 'government_procurement').length, 0);
  assert.equal(off.workloads.filter(w => w.source === 'trigger_event_public_web').length, 3);
  assert.equal(off.scheduling.procurementLaneDeferred, 1);
  const unknown = scheduleTriggerSerpWorkloads(workloads, { serpQueryBudget: 3 });
  assert.equal(unknown.scheduling.procurementLaneDeferred, 0, 'callers that do not state the lane keep prior behavior');
  assert.equal(normalizeLimits({}).serpQueries, 8);
  assert.equal(normalizeLimits({ serpQueries: 4 }).serpQueries, 4);
  assert.equal(normalizeLimits({ serpQueries: 50 }).serpQueries, 8, 'never above the shared ceiling');
});

test('funnel accounts for every organic result and merges across workloads', () => {
  const funnel = createResearchFunnel();
  const response = { requestCount: 1, organicResults: [{ link: 'a' }, { link: 'b' }, { link: 'c' }, { link: 'd' }] };
  const candidate = { organizationKey: 'name:granite' };
  funnel.recordSearchWorkload({ workload: { triggerCategory: C.opening_or_expansion, city: 'Nashua NH' }, response, outcomes: [
    { hit: { link: 'a' }, outcome: { rejected: true, stage: 'preliminary_screening', reason: 'generic_business_description' } },
    { hit: { link: 'b' }, outcome: { rejected: true, stage: 'source_retrieval', reason: 'source_page_inaccessible', detail: 'http_404' } },
    { hit: { link: 'c' }, outcome: { rejected: true, stage: 'evidence_extraction', reason: 'event_evidence_incomplete', detail: 'event_date_stale' } },
    { hit: { link: 'd' }, outcome: { rejected: false, candidate } },
  ] });
  funnel.recordQualification({ evaluated: 1, qualified: 1, dispositions: [{ url: 'd', stage: 'allocation', disposition: 'qualified' }] });
  const snap = funnel.snapshot();
  assert.equal(snap.organicResults, 4);
  assert.deepEqual(snap.preliminaryScreening.rejectedByReason, { generic_business_description: 1 });
  assert.deepEqual(snap.sourceRetrieval.failedByReason, { 'source_page_inaccessible:http_404': 1 });
  assert.deepEqual(snap.evidenceExtraction.failedByReason, { event_date_stale: 1 });
  assert.equal(funnelAccounting(snap).accountable, true);
  const merged = mergeFunnelSnapshots([snap, snap]);
  assert.equal(merged.organicResults, 8);
  assert.equal(funnelAccounting(merged).accountable, true);
  // A result missing a disposition is detected.
  const broken = JSON.parse(JSON.stringify(snap));
  broken.organicResults += 1;
  assert.equal(funnelAccounting(broken).accountable, false);
});
