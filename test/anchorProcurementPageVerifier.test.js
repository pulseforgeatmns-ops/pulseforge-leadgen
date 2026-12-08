'use strict';

/**
 * SPEC-SCOUT-P0-PROCUREMENT-001 — authoritative procurement page verifier (offline).
 */
const test = require('node:test');
const assert = require('node:assert/strict');
const authority = require('../config/anchorProcurementAuthority');
const { verifyProcurementPage, authorityFor, extractProcurementFields } = require('../services/anchorProcurementPageVerifier');
const { qualifyTriggerEventCandidate } = require('../services/anchorTriggerEventQualification');
const { toCandidate } = require('../services/anchorGovernmentProcurementDiscovery');
const { buildTargetingStrategy } = require('../services/anchorTriggerEventMissionRevision');
const { solicitationPage, longDate } = require('./helpers/anchorProcurementPages');

const ALLOWLIST = authority.PROPOSED_AUTHORITIES;
const URL_OK = 'https://www.manchesternh.gov/Bids/RFP-2026-14';

function serve(url, html, { status = 200, finalUrl = url } = {}) {
  return async (requested) => ({ ok: status < 400, status, url: finalUrl, text: requested === url ? html : '' });
}
const verify = (html, opts = {}) => verifyProcurementPage(opts.url || URL_OK, {
  allowlist: ALLOWLIST, fetchPage: serve(opts.url || URL_OK, html, opts),
});

test('the proposed allowlist is inert until the operator approves it', async () => {
  assert.equal(authority.getAuthorityAllowlist().length, 0);
  assert.equal(authority.authorityStatus().approved, false);
  assert.equal(authority.PROCUREMENT_SERP_SUBCAP, 2);
  let fetched = 0;
  const result = await verifyProcurementPage(URL_OK, { fetchPage: async () => { fetched += 1; return { ok: true, status: 200, url: URL_OK, text: '' }; } });
  assert.deepEqual([result.verified, result.reason, fetched], [false, 'authority_allowlist_not_approved', 0]);
});

test('an authoritative open solicitation verifies and then passes the unchanged final gate', async () => {
  const result = await verify(solicitationPage('City of Manchester'));
  assert.equal(result.verified, true, JSON.stringify(result));
  const rec = result.record;
  assert.equal(rec.statusAuthority, 'verified');
  assert.equal(rec.status, 'open');
  assert.equal(rec.solicitationId, 'RFP-2026-14');
  assert.equal(rec.issuingOrganization, 'City of Manchester, Finance Department');
  assert.equal(rec.placeOfPerformance, 'Manchester, NH');
  assert.equal(rec.officialUrl, URL_OK);
  const targeting = buildTargetingStrategy();
  const q = qualifyTriggerEventCandidate(toCandidate(rec, { tenantId: '10' }), { targeting, missionCities: targeting.geography.cities });
  assert.equal(q.qualified, true, JSON.stringify(q.reason));
  assert.equal(q.primaryTriggerCategory, 'active_purchasing_or_renewal');
});

test('authority is checked before any fetch; host and scheme must be allowlisted', async () => {
  let fetched = 0;
  const fetchPage = async () => { fetched += 1; return { ok: true, status: 200, url: 'x', text: '' }; };
  for (const [url, reason] of [
    ['https://www.bidlisting-aggregator.test/rfp/14', 'host_not_authoritative'],
    ['https://manchesternh.gov.evil.test/bids/14', 'host_not_authoritative'],
    ['http://www.manchesternh.gov/bids/14', 'official_url_not_https'],
    ['not a url', 'official_url_not_https'],
  ]) {
    const r = await verifyProcurementPage(url, { allowlist: ALLOWLIST, fetchPage });
    assert.deepEqual([r.verified, r.reason], [false, reason], url);
  }
  assert.equal(fetched, 0);
  assert.equal(authorityFor('https://das.nh.gov/purchasing/bid', ALLOWLIST).ok, true, 'state subdomain');
});

test('final URL must equal the evidence URL and stay authoritative', async () => {
  const html = solicitationPage('City of Manchester');
  assert.equal((await verify(html, { finalUrl: 'https://www.manchesternh.gov/Bids/other-bid' })).reason, 'final_url_mismatch');
  assert.equal((await verify(html, { finalUrl: 'https://bids.vendor-portal.test/mirror/14' })).reason, 'final_url_not_authoritative');
  assert.equal((await verify(html, { finalUrl: `${URL_OK}/#details` })).verified, true, 'fragment and trailing slash are not a different page');
});

const NEGATIVES = [
  ['closed status', { status: 'Closed' }, 'status_closed'],
  ['awarded status', { status: 'Awarded' }, 'status_closed'],
  ['cancelled status', { status: 'Cancelled' }, 'status_closed'],
  ['expired status', { status: 'Expired' }, 'status_closed'],
  ['no explicit status', { status: null }, 'status_not_stated'],
  ['vague status', { status: 'Under review' }, 'status_not_explicitly_open'],
  ['conflicting statuses', { status: ['Open', 'Closed'] }, 'status_ambiguous'],
  ['deadline passed', { deadline: longDate(-3) }, 'deadline_passed'],
  ['deadline missing', { deadline: null }, 'deadline_missing'],
  ['ambiguous deadlines', { deadline: [longDate(20), longDate(27)] }, 'deadline_ambiguous'],
  ['no solicitation id', { id: null }, 'solicitation_id_missing'],
  ['two solicitation ids', { id: ['RFP-2026-14', 'RFP-2026-15'] }, 'solicitation_id_ambiguous'],
  ['no issuing organization', { issuer: null }, 'issuing_organization_missing'],
  ['issuer inconsistent with the domain', { issuer: 'Town of Nashua Public Works' }, 'issuer_not_consistent_with_domain'],
  ['not a cleaning scope', { title: 'Grounds Maintenance and Snow Removal' }, 'scope_not_janitorial_or_custodial'],
  ['generic cleaning wording is not the gate scope', { title: 'Window cleaning services' }, 'scope_not_janitorial_or_custodial'],
  ['place missing', { place: null }, 'place_of_performance_missing'],
  ['out-of-state place of the same city name', { place: 'Manchester, CT' }, 'place_out_of_territory'],
  ['out-of-territory NH place', { place: 'Concord, NH' }, 'place_out_of_territory'],
  ['multiple places', { place: 'Manchester, NH and Nashua, NH' }, 'place_of_performance_multiple'],
];
for (const [name, fields, reason] of NEGATIVES) {
  test(`rejects: ${name}`, async () => {
    const r = await verify(solicitationPage('City of Manchester', fields));
    assert.equal(r.verified, false);
    assert.equal(r.reason, reason, JSON.stringify(r));
    assert.equal(r.stage, 'evidence_extraction');
  });
}

test('rejects an open-labelled page that also announces an award or closing', async () => {
  for (const extra of [
    '<p>This solicitation has been awarded to Granite Facility Services.</p>',
    '<p>Notice of award: the contract has been issued.</p>',
    '<p>The city is no longer accepting proposals for this solicitation.</p>',
    '<p>Bid period has closed.</p>',
  ]) {
    const r = await verify(solicitationPage('City of Manchester', {}, { extra }));
    assert.equal(r.reason, 'closed_marker_present', extra);
  }
});

test('snippet-only and inaccessible sources never verify', async () => {
  const blocked = await verifyProcurementPage(URL_OK, { allowlist: ALLOWLIST, fetchPage: serve(URL_OK, '', { status: 403 }) });
  assert.deepEqual([blocked.verified, blocked.stage, blocked.reason, blocked.detail], [false, 'source_retrieval', 'source_page_inaccessible', 'http_403']);
  const shell = await verify('<html><body><div id="root"></div><script>app()</script></body></html>');
  assert.equal(shell.stage, 'source_retrieval', 'a script-rendered shell has no text to verify');
  // Fields only in a search snippet / free prose, with no labels on the page, are not read.
  const prose = await verify('<html><body><p>The City of Manchester invites proposals for custodial services at municipal buildings. Status open, due soon, performed in Manchester, NH under solicitation RFP-2026-14 and this narrative text is long enough to retrieve.</p></body></html>');
  assert.equal(prose.verified, false);
  assert.equal(prose.reason, 'status_not_stated');
});

test('fields are read from labelled lines, inline or tabular, never guessed', () => {
  const inline = `Title: Custodial services\nSolicitation No: IFB-77-2026\nIssued by: Town of Hooksett\nStatus: Posted\nProposals due: ${longDate(10)}\nPlace of Performance: Hooksett, NH 03106`;
  const r = extractProcurementFields(inline);
  assert.equal(r.verified, true, JSON.stringify(r));
  assert.equal(r.fields.placeOfPerformance, 'Hooksett, NH');
  assert.equal(r.fields.status, 'posted');
});
