'use strict';

/**
 * SPEC-SCOUT-P0-PROCUREMENT-001 — canonical Max → Scout entrypoint with the live procurement
 * lane enabled (test only) and the proposed authority allowlist approved (test only).
 *
 * runBoundedMaxOutboundControl → Scout coverage plan (procurement workload = its 2-query
 * sub-cap inside the shared eight) → SerpAPI → host authority → official page retrieval →
 * verifier → unchanged final gate → durable allocation, on disposable PostgreSQL. Only
 * axios.get (SerpAPI and pages) is mocked. Never skips: missing PostgreSQL fails.
 */
const test = require('node:test');
const assert = require('node:assert/strict');
const axios = require('axios');
const authority = require('../config/anchorProcurementAuthority');
const budget = require('../services/anchorTriggerEventResearchBudget');
const { runBoundedMaxOutboundControl } = require('../services/governedOutboundControlDispatch');
const { targetingStrategyHash } = require('../packages/acquisition-mission/AnchorTriggerEventTargeting');
const {
  startHarness, installMission, seedLegacyBacklog, controlOptions, serpUsage, triggerRecords,
} = require('./helpers/anchorTriggerEntrypointHarness');
const { solicitationPage, longDate, TEST_ALLOWLIST } = require('./helpers/anchorProcurementPages');

const organic = (position, title, link, snippet) => ({ position, title, link, snippet, displayed_link: link.replace(/^https?:\/\//, '') });
const MANCH = 'https://www.manchesternh.gov/Bids';
const DAS = 'https://das.nh.gov/purchasing/bids';

// Official solicitation pages (and the vendor / redirect controls) keyed by URL.
const PAGES = new Map([
  [`${MANCH}/RFP-2026-14`, { html: solicitationPage('City of Manchester') }],
  [`${DAS}/IFB-2026-31`, { html: solicitationPage('NH Department of Administrative Services', {
    title: 'Janitorial Services, State Office Building', id: 'IFB-2026-31', issuer: 'NH Department of Administrative Services',
    place: 'Nashua, NH', deadline: longDate(18) }) }],
  [`${MANCH}/RFP-2025-88`, { html: solicitationPage('City of Manchester', { id: 'RFP-2025-88', status: 'Awarded' }) }],
  [`${DAS}/IFB-2025-12`, { html: solicitationPage('NH Department of Administrative Services', { id: 'IFB-2025-12',
    issuer: 'NH Department of Administrative Services', deadline: longDate(-6) }) }],
  [`${MANCH}/RFP-2026-20`, { html: solicitationPage('City of Manchester', { id: 'RFP-2026-20', status: ['Open', 'Closed'] }) }],
  [`${DAS}/IFB-2026-40`, { html: solicitationPage('NH Department of Administrative Services', { id: 'IFB-2026-40',
    issuer: 'NH Department of Administrative Services', place: 'Concord, NH' }) }],
  // A redirect to a vendor mirror and one into a private address: refused before they are requested.
  [`${MANCH}/old-link`, { redirectTo: 'https://bids.vendor-portal.test/mirror/77' }],
  [`${MANCH}/internal-link`, { redirectTo: 'https://169.254.169.254/latest/meta-data/' }],
  [`${MANCH}/RFP-2026-14-copy`, { html: solicitationPage('City of Manchester') }],
  [`${MANCH}/js-shell`, { html: '<html><body><div id="root"></div><script>boot()</script></body></html>' }],
  ['https://www.bidlisting-aggregator.test/rfp/manchester-custodial', { html: solicitationPage('Bid Aggregator') }],
]);

const TIER1 = '(site:das.nh.gov)';
const TIER2 = '(site:www.manchesternh.gov OR site:manchesternh.gov)';
const SERP_BY_QUERY = {
  [TIER1]: [
    organic(1, 'Janitorial Services, State Office Building | NH DAS', `${DAS}/IFB-2026-31`, 'Janitorial services solicitation IFB-2026-31, Nashua NH.'),
    organic(2, 'Janitorial Services IFB-2025-12', `${DAS}/IFB-2025-12`, 'Janitorial services for state offices, Manchester NH.'),
    organic(3, 'Janitorial Services IFB-2026-40', `${DAS}/IFB-2026-40`, 'Janitorial services for state offices, Concord NH.'),
  ],
  [TIER2]: [
    organic(1, 'Custodial Services for Municipal Buildings - City of Manchester', `${MANCH}/RFP-2026-14`, 'Custodial services for municipal buildings in Manchester NH. RFP 2026-14.'),
    organic(2, 'Custodial Services - RFP 2025-88', `${MANCH}/RFP-2025-88`, 'Custodial services for municipal buildings in Manchester NH.'),
    organic(3, 'Custodial Services - RFP 2026-20', `${MANCH}/RFP-2026-20`, 'Custodial services contract, Manchester NH.'),
    organic(4, 'Custodial Services Bid', `${MANCH}/old-link`, 'Custodial bid, Manchester NH, older link.'),
    organic(5, 'Custodial Services Bid (internal)', `${MANCH}/internal-link`, 'Custodial bid, Manchester NH, mirrored.'),
    organic(6, 'Custodial Services for Municipal Buildings (copy)', `${MANCH}/RFP-2026-14-copy`, 'Custodial services for municipal buildings in Manchester NH.'),
    organic(7, 'Open custodial solicitation - Manchester NH | BidListing', 'https://www.bidlisting-aggregator.test/rfp/manchester-custodial', 'Open solicitation for custodial services in Manchester NH. Status: open.'),
    organic(8, 'Grounds maintenance and snow removal bid', `${MANCH}/RFP-2026-30`, 'Grounds maintenance services in Manchester NH.'),
    organic(9, 'Custodial services (script-rendered portal)', `${MANCH}/js-shell`, 'Custodial services notice in Manchester NH.'),
  ],
};

async function installNetwork(t, { pagesServed = true } = {}) {
  const serpCalls = [];
  const pageFetches = [];
  const original = axios.get;
  axios.get = async (url, opts = {}) => {
    if (String(url).includes('serpapi.com')) {
      const query = String(opts.params?.q || '');
      serpCalls.push(query);
      const key = Object.keys(SERP_BY_QUERY).find((k) => query.startsWith(k));
      return { status: 200, data: { organic_results: key ? SERP_BY_QUERY[key] : [] } };
    }
    pageFetches.push({ url, maxRedirects: opts.maxRedirects, guarded: Boolean(opts.httpsAgent) });
    const page = pagesServed ? PAGES.get(url) : null;
    if (!page) return { status: 404, data: '', headers: {} };
    if (page.redirectTo) return { status: 301, data: '', headers: { location: page.redirectTo } };
    return { status: 200, data: page.html, headers: {} };
  };
  t.after(() => { axios.get = original; });
  return { serpCalls, pageFetches };
}

function enableLane(t, { approved }) {
  const previousEnv = process.env.ANCHOR_PROCUREMENT_LIVE_SEARCH;
  const previousAllowlist = authority.getAuthorityAllowlist;
  process.env.ANCHOR_PROCUREMENT_LIVE_SEARCH = 'true';
  if (approved) authority.getAuthorityAllowlist = () => TEST_ALLOWLIST;
  t.after(() => {
    authority.getAuthorityAllowlist = previousAllowlist;
    if (previousEnv === undefined) delete process.env.ANCHOR_PROCUREMENT_LIVE_SEARCH;
    else process.env.ANCHOR_PROCUREMENT_LIVE_SEARCH = previousEnv;
  });
}

const PRODUCTION_LIMITS = Object.freeze({
  cycleUsd: 2, serpQueries: 8, google_places: { text_search: 3, place_details: 20 },
  contactEnrichment: { hunter: 0, prospeo: 0, bouncer: 0 },
});

test('official solicitations qualify through the canonical entrypoint inside the 2-query sub-cap', { timeout: 300000 }, async (t) => {
  const pool = await startHarness(t);
  enableLane(t, { approved: true });
  const { mission } = await installMission(pool, { limits: { ...PRODUCTION_LIMITS } });
  await seedLegacyBacklog(pool, mission);
  const net = await installNetwork(t);
  const before = (await pool.query('SELECT payload FROM acquisition_missions WHERE id=$1', [mission.id])).rows[0].payload.structuredMission;

  const cycle = await runBoundedMaxOutboundControl(controlOptions(pool));
  assert.ok(cycle.programId && !cycle.halted, `control loop must complete: ${cycle.halted}`);
  const plan = cycle.scout.discovery.result.payload.discoveryPlan;
  assert.equal(plan.workloads.filter(w => w.source === 'government_procurement').length, 1, 'the lane is one workload');
  assert.equal(plan.serpScheduling.serpSlotsUsed, 8, 'the procurement workload occupies its two sub-cap slots of the shared eight');
  assert.equal(plan.serpScheduling.serpScheduled, 7);

  // Shared ceilings: eight calls, two of them procurement, inside $2.
  assert.equal(net.serpCalls.length, 8);
  const procurementQueries = net.serpCalls.filter(q => q.startsWith('(site:'));
  assert.equal(procurementQueries.length, 2, 'procurement sub-cap');
  assert.ok(procurementQueries[0].startsWith(TIER1) && procurementQueries[1].startsWith(TIER2), 'NH state first, then municipal; school districts only above the sub-cap');
  assert.ok(!net.serpCalls.some(q => /sam\.gov/.test(q)), 'SAM.gov is deferred');
  const usage = await serpUsage(pool, mission.id);
  assert.equal(usage.length, 8);
  assert.equal(usage.filter(r => r.operation === 'procurement_serp_query').length, 2);
  assert.equal(usage.filter(r => r.operation === 'trigger_event_serp_query').length, 6);
  assert.ok(usage.reduce((n, r) => n + r.usd, 0) <= 2 + 1e-9);

  // Pages are retrieved only for allowlisted hosts.
  const fetched = net.pageFetches.map(f => f.url);
  assert.ok(!fetched.some(u => /bidlisting-aggregator|vendor-portal|169\.254/.test(u)), 'a non-authoritative host or redirect target is never requested');
  assert.ok(net.pageFetches.filter(f => PAGES.has(f.url)).every(f => f.maxRedirects === 0 && f.guarded), 'redirects are never auto-followed; the private-address guard is on every request');

  const routing = cycle.triggerEventExecution;
  const funnel = routing.researchFunnel;
  assert.equal(funnel.accounting.accountable, true, JSON.stringify(funnel.accounting));
  assert.equal(funnel.searchCalls, 8);
  assert.equal(routing.providerCallsAttempted, 8);
  assert.equal(funnel.preliminaryScreening.rejectedByReason.host_not_authoritative, 1);
  assert.equal(funnel.preliminaryScreening.rejectedByReason.redirect_not_authoritative, 2, 'vendor mirror and private-address redirects');
  assert.equal(funnel.preliminaryScreening.rejectedByReason.snippet_not_cleaning_scope, 1);
  const failed = funnel.evidenceExtraction.failedByReason;
  for (const reason of ['status_closed', 'deadline_passed', 'status_ambiguous', 'place_out_of_territory', 'duplicate_solicitation']) {
    assert.ok(failed[reason] >= 1 || failed.procurement_page_unverified >= 1, `${reason}: ${JSON.stringify(failed)}`);
  }
  assert.ok(failed.status_closed >= 1 && failed.deadline_passed >= 1 && failed.status_ambiguous >= 1
    && failed.place_out_of_territory >= 1 && failed.duplicate_solicitation >= 1, JSON.stringify(failed));
  assert.equal(funnel.sourceRetrieval.failedByReason['source_page_inaccessible:insufficient_page_text'], 1, 'script-rendered portal shell');

  // Exactly the two verified official solicitations reach durable qualification.
  const records = (await triggerRecords(pool, mission.id)).filter(r => r.primary_trigger_category === 'active_purchasing_or_renewal');
  assert.equal(records.length, 2, JSON.stringify(records.map(r => [r.record_kind, r.evidence?.procurement?.solicitationId])));
  assert.deepEqual(records.map(r => r.evidence.procurement.solicitationId).sort(), ['IFB-2026-31', 'RFP-2026-14']);
  for (const r of records) {
    assert.equal(r.record_kind, 'delivered');
    assert.equal(r.evidence.procurement.statusAuthority, 'verified');
    assert.equal(r.evidence.discoveryChannel, 'government_procurement');
    assert.ok(/^https:\/\/(www\.manchesternh\.gov|das\.nh\.gov)\//.test(r.evidence.evidenceUrl));
  }
  assert.equal(funnel.qualification.qualified, 2);

  // Mission, targeting hash, category allocations and limits are untouched.
  const after = (await pool.query('SELECT payload FROM acquisition_missions WHERE id=$1', [mission.id])).rows[0].payload.structuredMission;
  assert.equal(targetingStrategyHash(after.targetingStrategy), targetingStrategyHash(before.targetingStrategy));
  assert.deepEqual(after.targetingStrategy.allocation || after.targetingStrategy, before.targetingStrategy.allocation || before.targetingStrategy);
  assert.deepEqual(after.triggerEventResearchBudget.limits, before.triggerEventResearchBudget.limits);
});

test('with no verified registry the live lane is not scheduled, spends nothing and fetches nothing', { timeout: 300000 }, async (t) => {
  const pool = await startHarness(t);
  enableLane(t, { approved: false });
  const { mission } = await installMission(pool, { limits: { ...PRODUCTION_LIMITS } });
  await seedLegacyBacklog(pool, mission);
  const net = await installNetwork(t);

  const cycle = await runBoundedMaxOutboundControl(controlOptions(pool));
  assert.ok(cycle.programId && !cycle.halted);
  const plan = cycle.scout.discovery.result.payload.discoveryPlan;
  assert.equal(plan.workloads.filter(w => w.source === 'government_procurement').length, 0);
  assert.ok(plan.serpScheduling.procurementLaneDeferred >= 1);
  assert.equal(net.serpCalls.length, 8, 'the shared eight go to trigger research');
  assert.ok(!net.serpCalls.some(q => q.startsWith('(site:')), 'no procurement query');
  assert.equal(net.pageFetches.filter(f => PAGES.has(f.url)).length, 0, 'no solicitation page fetched');
  const funnel = cycle.triggerEventExecution.researchFunnel;
  assert.equal(funnel.accounting.accountable, true, JSON.stringify(funnel.accounting));
  const records = (await triggerRecords(pool, mission.id)).filter(r => r.primary_trigger_category === 'active_purchasing_or_renewal');
  assert.equal(records.length, 0);
});

test('the procurement sub-cap is enforced by budget admission inside the shared ceilings', { timeout: 120000 }, async (t) => {
  const pool = await startHarness(t);
  const limits = budget.normalizeLimits({ ...PRODUCTION_LIMITS });
  assert.equal(limits.procurementSerpQueries, 2);
  const admission = budget.createResearchBudgetAdmission({
    pool, cycleId: 'cycle-procurement-subcap',
    authorization: { ok: true, tenantId: '10', missionId: 'mission-procurement-subcap', targetingHash: 'hash', limits },
  });
  const serp = (operation) => admission.admitAndReserve({
    provider: 'serpapi', agentName: 'x', tenantId: '10', operation,
    estimatedUsd: budget.DEFAULT_SERP_PER_QUERY_USD, pricingBasis: 'serp_upper_bound_trigger_research' });
  await serp('procurement_serp_query');
  await serp('procurement_serp_query');
  await assert.rejects(serp('procurement_serp_query'),
    (err) => err.code === 'anchor_trigger_research_budget_exhausted' && err.detail === 'procurement_serp_subcap');
  for (let i = 0; i < 6; i += 1) await serp('trigger_event_serp_query');
  await assert.rejects(serp('trigger_event_serp_query'), (err) => err.detail === 'serp_query_ceiling');
  const usage = await admission.cycleUsage();
  assert.equal(usage.serpQueries, 8, 'the sub-cap lives inside the shared eight, not on top');
  assert.ok(usage.cycleUsd <= 2 + 1e-9);
});
