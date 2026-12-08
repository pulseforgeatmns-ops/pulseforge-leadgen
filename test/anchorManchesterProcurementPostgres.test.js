'use strict';

/**
 * SPEC-SCOUT-P0-PROCUREMENT-MANCHESTER-001 — canonical Max → Scout entrypoint with the live
 * procurement lane enabled and the Manchester authority approved (TEST ONLY), on disposable
 * PostgreSQL. Only axios.get is mocked: SerpAPI results, the official Manchester listing HTML and
 * the solicitation PDFs. Never skips: missing PostgreSQL fails.
 */
const test = require('node:test');
const assert = require('node:assert/strict');
const axios = require('axios');
const authority = require('../config/anchorProcurementAuthority');
const { runBoundedMaxOutboundControl } = require('../services/governedOutboundControlDispatch');
const { targetingStrategyHash } = require('../packages/acquisition-mission/AnchorTriggerEventTargeting');
const {
  startHarness, installMission, seedLegacyBacklog, controlOptions, serpUsage, triggerRecords,
} = require('./helpers/anchorTriggerEntrypointHarness');
const { loadMissionAllocationState } = require('../services/anchorTriggerEventAllocationStore');
const fx = require('./helpers/manchesterFixtures');

const organic = (position, title, link, snippet) => ({ position, title, link, snippet, displayed_link: link.replace(/^https?:\/\//, '') });
const PRODUCTION_LIMITS = Object.freeze({
  cycleUsd: 2, serpQueries: 8, google_places: { text_search: 3, place_details: 20 },
  contactEnrichment: { hunter: 0, prospeo: 0, bouncer: 0 },
});
const TIER2 = '(site:www.manchesternh.gov OR site:manchesternh.gov)';

// Listing rows (dates relative to today so the fixtures never go stale).
const open = fx.dayOffset(25);
const expired = fx.dayOffset(-3);
const ROWS = [
  { id: '2600101', description: 'Facilities: Janitorial and Custodial Services', deadline: open },
  { id: '2600102', description: 'Facilities: Custodial Services - State Street Annex', deadline: open, place: 'Place of Performance: State Street Annex, Concord, NH' },
  { id: '2600103', description: 'Facilities: Janitorial Services (prior term)', deadline: expired },
  { id: '2600104', description: 'Facilities: Roofing Contractors', deadline: open },
  { id: '2600105', description: 'Facilities: Janitorial Services - Fire Stations', deadline: open, results: '<a href="/Portals/2/Departments/purchasing/results.pdf">Results</a>' },
  { id: '2600106', description: 'Facilities: Custodial Services - Libraries', deadline: open, closure: 'NOTICE OF CANCELLATION: this bid has been cancelled.' },
];
const docName = (r) => `${r.id} Services.pdf`;

function buildSite() {
  const map = new Map();
  map.set(fx.LISTING_URL, { body: fx.listingHtml(ROWS.map((r) => ({
    id: r.id, description: r.description, doc: docName(r), results: r.results, deadline: `RFB DUE: ${fx.slash(r.deadline)} By 2:30PM`,
  }))), contentType: 'text/html; charset=utf-8' });
  for (const r of ROWS) {
    map.set(fx.docUrl(docName(r)), { body: fx.bidInvitation({
      id: r.id, due: r.deadline, ...(r.place ? { place: r.place } : {}), ...(r.closure ? { closure: r.closure } : {}),
      ...(r.id === '2600104' ? { title: 'ROOF REPLACEMENT PROJECTS' } : {}),
    }), contentType: 'application/pdf' });
  }
  return map;
}

const SERP_BY_QUERY = {
  [TIER2]: [
    organic(1, 'Bid Opportunities and Results | City of Manchester', fx.LISTING_URL, 'Current bid opportunities, Purchasing Division, Manchester NH. Janitorial and custodial services.'),
    organic(2, 'Custodial Services - Libraries (Bid 2600106)', fx.docUrl(docName(ROWS[5])), 'Custodial services bid, Manchester NH.'),
    organic(3, 'Custodial Services - State Street Annex', fx.docUrl(docName(ROWS[1])), 'Custodial services bid, Concord NH annex.'),
    organic(4, 'Open custodial solicitation - Manchester NH | BidListing', 'https://www.bidlisting-aggregator.test/rfp/manchester-custodial', 'Open solicitation for custodial services in Manchester NH. Status: open.'),
  ],
};

function enableLane(t, { approved }) {
  const previousEnv = process.env.ANCHOR_PROCUREMENT_LIVE_SEARCH;
  const previousAllowlist = authority.getAuthorityAllowlist;
  process.env.ANCHOR_PROCUREMENT_LIVE_SEARCH = 'true';
  if (approved) authority.getAuthorityAllowlist = () => fx.manchesterAllowlist();
  t.after(() => {
    authority.getAuthorityAllowlist = previousAllowlist;
    if (previousEnv === undefined) delete process.env.ANCHOR_PROCUREMENT_LIVE_SEARCH;
    else process.env.ANCHOR_PROCUREMENT_LIVE_SEARCH = previousEnv;
  });
}

function installNetwork(t, site) {
  const serpCalls = [];
  const fetches = [];
  const original = axios.get;
  axios.get = async (url, opts = {}) => {
    if (String(url).includes('serpapi.com')) {
      const query = String(opts.params?.q || '');
      serpCalls.push(query);
      const key = Object.keys(SERP_BY_QUERY).find((k) => query.startsWith(k));
      return { status: 200, data: { organic_results: key ? SERP_BY_QUERY[key] : [] } };
    }
    fetches.push({ url, maxRedirects: opts.maxRedirects, guarded: Boolean(opts.httpsAgent), responseType: opts.responseType, maxContentLength: opts.maxContentLength });
    const entry = site.get(url);
    if (!entry) return { status: 404, data: Buffer.alloc(0), headers: {} };
    if (entry.redirectTo) return { status: 301, data: Buffer.alloc(0), headers: { location: entry.redirectTo } };
    return { status: 200, data: entry.body, headers: { 'content-type': entry.contentType } };
  };
  t.after(() => { axios.get = original; });
  return { serpCalls, fetches };
}

test('Manchester listing + PDF verification qualifies through the canonical entrypoint inside the shared budgets', { timeout: 300000 }, async (t) => {
  const pool = await startHarness(t);
  enableLane(t, { approved: true });
  const { mission } = await installMission(pool, { limits: { ...PRODUCTION_LIMITS } });
  await seedLegacyBacklog(pool, mission);
  const net = installNetwork(t, buildSite());
  const before = (await pool.query('SELECT payload FROM acquisition_missions WHERE id=$1', [mission.id])).rows[0].payload.structuredMission;
  const allocBefore = await loadMissionAllocationState(pool, mission);

  const cycle = await runBoundedMaxOutboundControl(controlOptions(pool));
  assert.ok(cycle.programId && !cycle.halted, `control loop must complete: ${cycle.halted}`);

  // Shared eight, two-query procurement sub-cap, $2 ceiling.
  assert.ok(net.serpCalls.length <= 8, `shared eight: ${net.serpCalls.length}`);
  const procurementQueries = net.serpCalls.filter((q) => q.startsWith('(site:'));
  assert.equal(procurementQueries.length, 1, 'one verified issuer tier = one procurement query, inside the 2-query sub-cap');
  assert.ok(procurementQueries[0].startsWith(TIER2));
  const usage = await serpUsage(pool, mission.id);
  assert.ok(usage.filter((r) => r.operation === 'procurement_serp_query').length <= 2);
  assert.ok(usage.reduce((n, r) => n + r.usd, 0) <= 2 + 1e-9);
  // Immutable attribution: every settled row of the cycle keeps its budget scope.
  const { rows: attributed } = await pool.query(
    `SELECT usage->>'budgetScope' AS scope, usage->>'cycleId' AS cycle, usage->>'targetingHash' AS hash, status
       FROM api_usage_events WHERE mission_id = $1`, [mission.id]);
  assert.ok(attributed.length >= 1);
  for (const row of attributed) {
    assert.equal(row.scope, 'anchor_trigger_event_research');
    assert.equal(row.cycle, cycle.cycleId);
    assert.equal(row.hash, targetingStrategyHash(before.targetingStrategy));
    assert.notEqual(row.status, 'reserved');
  }

  // Only official-host retrievals; redirects are never auto-followed; PDFs use bounded binary reads.
  const official = net.fetches.filter((f) => /manchesternh\.gov/.test(f.url));
  const urls = official.map((f) => f.url);
  assert.ok(!urls.some((u) => /bidlisting-aggregator/.test(u)), 'aggregator never requested');
  assert.ok(official.length >= 1 && official.every((f) => f.maxRedirects === 0 && f.guarded && f.responseType === 'arraybuffer' && f.maxContentLength > 0));
  assert.ok(urls.includes(fx.LISTING_URL));
  assert.ok(!urls.includes(fx.docUrl(docName(ROWS[3]))), 'non-cleaning rows never cost a document retrieval');
  assert.ok(urls.length <= 8, `eight-retrieval cap includes every request (listing, documents, addenda, hops, failures): ${urls.length}`);

  // Exactly the one open, in-territory, consistent cleaning solicitation reaches durable qualification.
  const records = (await triggerRecords(pool, mission.id)).filter((r) => r.primary_trigger_category === 'active_purchasing_or_renewal');
  assert.equal(records.length, 1, JSON.stringify(records.map((r) => [r.record_kind, r.evidence?.procurement?.solicitationId])));
  const [record] = records;
  assert.equal(record.record_kind, 'delivered');
  assert.equal(record.evidence.procurement.solicitationId, '2600101');
  assert.equal(record.evidence.procurement.statusAuthority, 'verified');
  assert.equal(record.evidence.procurement.placeOfPerformance, 'Manchester, NH');
  assert.equal(record.evidence.evidenceUrl, fx.docUrl(docName(ROWS[0])));
  assert.equal(record.evidence.procurement.statusEvidence.listedAsCurrent, true);
  assert.equal(record.evidence.procurement.statusEvidence.deadline.zone, 'America/New_York');

  const funnel = cycle.triggerEventExecution.researchFunnel;
  assert.equal(funnel.accounting.accountable, true, JSON.stringify(funnel.accounting));
  assert.equal(funnel.qualification.qualified, 1);
  const failed = funnel.evidenceExtraction.failedByReason;
  assert.ok(failed.place_out_of_territory >= 1 || failed.document_closure_wording >= 1, JSON.stringify(failed));
  assert.equal(funnel.preliminaryScreening.rejectedByReason.host_not_authoritative, 1, 'aggregator');

  // Production-equivalent allocation controls: one verified solicitation fills exactly one purchasing slot
  // of the mission's per-category allocation; no other category's deficit is consumed by procurement.
  const allocAfter = await loadMissionAllocationState(pool, mission);
  const defBefore = allocBefore.allocation.deficits || {};
  const defAfter = allocAfter.allocation.deficits || {};
  assert.equal(allocAfter.allocation.deliveredTotal, allocBefore.allocation.deliveredTotal + 1, 'exactly one delivered');
  assert.equal(allocAfter.governmentProcurementDiscovered, allocBefore.governmentProcurementDiscovered + 1);
  assert.equal(defAfter.active_purchasing_or_renewal, (defBefore.active_purchasing_or_renewal ?? 0) - 1, 'purchasing deficit consumed once');
  for (const category of Object.keys(defBefore).filter((c) => c !== 'active_purchasing_or_renewal')) {
    assert.ok((defAfter[category] ?? 0) >= 0, category);
    assert.ok((defAfter[category] ?? 0) <= defBefore[category], `${category} never grows`);
  }
  assert.equal(allocAfter.organizations.filter((o) => o.primaryTriggerCategory === 'active_purchasing_or_renewal').length, 1);
  assert.ok(allocAfter.allocation.deliveredTotal <= (before.targetingStrategy?.batchSize ?? Infinity), 'batch size respected');

  // Mission, targeting hash, allocations and limits are untouched; purchasing allocation not consumed twice.
  const after = (await pool.query('SELECT payload FROM acquisition_missions WHERE id=$1', [mission.id])).rows[0].payload.structuredMission;
  assert.equal(targetingStrategyHash(after.targetingStrategy), targetingStrategyHash(before.targetingStrategy));
  assert.deepEqual(after.triggerEventResearchBudget.limits, before.triggerEventResearchBudget.limits);
});

test('shipped (unapproved) registry: no procurement query, no Manchester retrieval, no candidate', { timeout: 300000 }, async (t) => {
  const pool = await startHarness(t);
  enableLane(t, { approved: false });
  const { mission } = await installMission(pool, { limits: { ...PRODUCTION_LIMITS } });
  await seedLegacyBacklog(pool, mission);
  const net = installNetwork(t, buildSite());
  const cycle = await runBoundedMaxOutboundControl(controlOptions(pool));
  assert.ok(cycle.programId && !cycle.halted);
  assert.ok(!net.serpCalls.some((q) => q.startsWith('(site:')), 'no procurement query');
  assert.equal(net.fetches.filter((f) => /manchesternh\.gov/.test(f.url)).length, 0, 'no listing or PDF retrieved');
  const records = (await triggerRecords(pool, mission.id)).filter((r) => r.primary_trigger_category === 'active_purchasing_or_renewal');
  assert.equal(records.length, 0);
});
