'use strict';

/**
 * SPEC-SCOUT-P0-PROCUREMENT-001 — authoritative procurement page verifier (offline).
 */
const test = require('node:test');
const assert = require('node:assert/strict');
const authority = require('../config/anchorProcurementAuthority');
const guard = require('../services/anchorProcurementNetworkGuard');
const { verifyProcurementPage, authorityFor, extractProcurementFields, fetchOfficialPage } = require('../services/anchorProcurementPageVerifier');
const { qualifyTriggerEventCandidate } = require('../services/anchorTriggerEventQualification');
const { toCandidate } = require('../services/anchorGovernmentProcurementDiscovery');
const { buildTargetingStrategy } = require('../services/anchorTriggerEventMissionRevision');
const { buildProcurementTemplates } = require('../config/anchorGovernmentProcurementSources');
const { solicitationPage, longDate, TEST_ALLOWLIST } = require('./helpers/anchorProcurementPages');

const ALLOWLIST = TEST_ALLOWLIST;
const URL_OK = 'https://www.manchesternh.gov/Bids/RFP-2026-14';

// One-request stub with redirects off, like the production fetcher: { status, location?, text }.
function serve(map) {
  const requested = [];
  const fn = async (url) => {
    requested.push(url);
    const hit = map[url];
    return hit || { status: 404, text: '' };
  };
  fn.requested = requested;
  return fn;
}
const page = (html, status = 200) => ({ status, text: html });
const verify = (html, opts = {}) => verifyProcurementPage(opts.url || URL_OK, {
  allowlist: ALLOWLIST, fetchOnce: serve({ [opts.url || URL_OK]: page(html, opts.status || 200) }), now: opts.now,
});

test('the shipped registry is inert: nothing is verified or approved, and it is exact-host only', async () => {
  assert.equal(authority.getAuthorityAllowlist().length, 0);
  const status = authority.authorityStatus();
  assert.equal(status.approved, false);
  assert.deepEqual(status.verifiedHosts, []);
  assert.equal(status.subcap, 2);
  assert.ok(status.deferredHosts.includes('sam.gov'));
  const hosts = authority.AUTHORITIES.flatMap((r) => r.hosts);
  assert.ok(!hosts.some((h) => h.startsWith('*') || h.startsWith('.')), 'no wildcard or parent-domain entries');
  assert.ok(!hosts.some((h) => /sam\.gov|bidnet|bidexpress|constructconnect|civicplus|opengov|governmentcontracts|nhmunicipal/.test(h)),
    'no third-party platform or deferred host');
  assert.ok(authority.AUTHORITIES.every((r) => ['verified', 'search_corroborated', 'unverified'].includes(r.verification.status)));
  assert.ok(authority.PENDING_ENTITIES.length >= 1, 'unresolved issuers are listed, not guessed');
  let fetched = 0;
  const r = await verifyProcurementPage(URL_OK, { fetchOnce: async () => { fetched += 1; return page(''); } });
  assert.deepEqual([r.verified, r.reason, fetched], [false, 'authority_allowlist_not_approved', 0]);
  // Even if approved, only 'verified' entries count.
  assert.equal(authority.AUTHORITIES.filter((r2) => r2.verification.status === 'verified').length, 0);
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

test('authority is exact-host and path-bound, checked before any fetch', async () => {
  const fetchOnce = serve({});
  for (const [url, reason] of [
    ['https://www.bidlisting-aggregator.test/rfp/14', 'host_not_authoritative'],
    ['https://manchesternh.gov.evil.test/Bids/14', 'host_not_authoritative'],
    ['https://sub.das.nh.gov/purchasing/bids/1', 'host_not_authoritative'],
    ['https://das.nh.gov/other/area', 'path_not_procurement_page'],
    ['https://www.manchesternh.gov/News/2026', 'path_not_procurement_page'],
    ['http://www.manchesternh.gov/Bids/14', 'official_url_not_https'],
    ['https://10.0.0.5/Bids/14', 'ip_literal_forbidden'],
    ['https://127.0.0.1/purchasing/bids/x', 'ip_literal_forbidden'],
    ['https://[::1]/Bids/14', 'ip_literal_forbidden'],
    ['https://localhost/Bids/14', 'internal_hostname_forbidden'],
    ['https://user:pw@www.manchesternh.gov/Bids/14', 'url_credentials_forbidden'],
    ['https://www.manchesternh.gov:8443/Bids/14', 'url_port_forbidden'],
    ['not a url', 'official_url_invalid'],
  ]) {
    const r = await verifyProcurementPage(url, { allowlist: ALLOWLIST, fetchOnce });
    assert.deepEqual([r.verified, r.reason], [false, reason], url);
  }
  assert.deepEqual(fetchOnce.requested, [], 'nothing was requested');
  assert.equal(authorityFor('https://das.nh.gov/purchasing/bids/IFB-1', ALLOWLIST).ok, true);
});

test('redirect destinations are validated BEFORE they are followed', async () => {
  const HTML = solicitationPage('City of Manchester', { id: 'RFP-2026-77' });
  const dest = 'https://www.manchesternh.gov/Bids/RFP-2026-77';
  const run = (location, extra = {}) => {
    const fetchOnce = serve({ [URL_OK]: { status: 301, location }, ...extra });
    return verifyProcurementPage(URL_OK, { allowlist: ALLOWLIST, fetchOnce }).then((r) => ({ r, fetchOnce }));
  };
  for (const [location, detail] of [
    ['https://bids.vendor-portal.test/mirror/77', 'host_not_authoritative'],
    ['https://www.manchesternh.gov.evil.test/Bids/77', 'host_not_authoritative'],
    ['http://www.manchesternh.gov/Bids/77', 'official_url_not_https'],
    ['https://169.254.169.254/latest/meta-data/', 'ip_literal_forbidden'],
    ['https://10.1.2.3/Bids/77', 'ip_literal_forbidden'],
    ['https://localhost/Bids/77', 'internal_hostname_forbidden'],
    ['https://www.manchesternh.gov/Account/Private', 'path_not_procurement_page'],
  ]) {
    const { r, fetchOnce } = await run(location);
    assert.deepEqual([r.verified, r.stage, r.reason, r.detail], [false, 'preliminary_screening', 'redirect_not_authoritative', detail], location);
    assert.deepEqual(fetchOnce.requested, [URL_OK], `the forbidden target was never requested: ${location}`);
  }
  // A redirect to another approved procurement page is followed; the page actually read is the evidence URL.
  const ok = await run('/Bids/RFP-2026-77', { [dest]: page(HTML) });
  assert.equal(ok.r.verified, true, JSON.stringify(ok.r));
  assert.equal(ok.r.record.officialUrl, dest);
  assert.equal(ok.r.record.verification.redirected, true);
  assert.deepEqual(ok.fetchOnce.requested, [URL_OK, dest]);
  // Hop limit and malformed redirects.
  const loop = serve({ [URL_OK]: { status: 302, location: `${URL_OK}?a=1` }, [`${URL_OK}?a=1`]: { status: 302, location: `${URL_OK}?a=2` }, [`${URL_OK}?a=2`]: { status: 302, location: `${URL_OK}?a=3` } });
  assert.equal((await verifyProcurementPage(URL_OK, { allowlist: ALLOWLIST, fetchOnce: loop })).reason, 'too_many_redirects');
  assert.equal((await run(undefined)).r.reason, 'source_page_inaccessible');
});

test('network guard: private, loopback, link-local, metadata and mapped addresses are refused', async () => {
  for (const ip of ['127.0.0.1', '10.0.0.1', '172.16.5.5', '192.168.0.9', '169.254.169.254', '100.64.0.1', '0.0.0.0', '::1', 'fd00::1', 'fe80::1', '::ffff:127.0.0.1', '::ffff:10.0.0.1', '224.0.0.1', 'garbage']) {
    assert.equal(guard.isPrivateAddress(ip), true, ip);
  }
  for (const ip of ['8.8.8.8', '23.45.67.89', '172.32.0.1', '2606:4700::1111']) assert.equal(guard.isPrivateAddress(ip), false, ip);
  // Connect-time lookup (stub resolver; no real DNS): any private answer, even mixed with a public one, is refused.
  const lookupWith = (addresses) => new Promise((resolve) => guard.createSafeLookup((h, o, cb) => cb(null, addresses))('x.example', { all: true }, (e, a) => resolve({ e, a })));
  assert.equal((await lookupWith([{ address: '127.0.0.1', family: 4 }])).e?.code, 'private_address_forbidden');
  assert.equal((await lookupWith([{ address: '93.184.216.34', family: 4 }, { address: '10.0.0.8', family: 4 }])).e?.code, 'private_address_forbidden', 'rebinding / mixed answers');
  assert.equal((await lookupWith([{ address: '169.254.169.254', family: 4 }])).e?.code, 'private_address_forbidden');
  assert.equal((await lookupWith([])).e?.code, 'private_address_forbidden');
  assert.equal((await lookupWith([{ address: '93.184.216.34', family: 4 }])).a[0].address, '93.184.216.34');
  // A transport failure from the lookup surfaces as an inaccessible page, not a retrieval.
  const refused = await verifyProcurementPage(URL_OK, { allowlist: ALLOWLIST, fetchOnce: async () => { throw Object.assign(new Error('x'), { code: 'private_address_forbidden' }); } });
  assert.deepEqual([refused.stage, refused.reason, refused.detail], ['source_retrieval', 'source_page_inaccessible', 'private_address_forbidden']);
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

test('same-day deadlines are ambiguous unless an explicit, unpassed cutoff with a zone is stated', async () => {
  const noon = new Date('2026-12-08T15:00:00Z'); // 10:00 AM Eastern, Dec 8
  const today = 'December 8, 2026';
  const run = (deadline, now = noon) => verify(solicitationPage('City of Manchester', { deadline }), { now });
  assert.equal((await run(`${today}`)).reason, 'deadline_same_day_unverified', 'date only');
  assert.equal((await run(`${today} 3:00 PM`)).reason, 'deadline_same_day_unverified', 'time but no zone');
  assert.equal((await run(`${today} ET`)).reason, 'deadline_same_day_unverified', 'zone but no time');
  assert.equal((await run(`${today} 9:00 AM ET`)).reason, 'deadline_passed', 'cutoff already passed');
  assert.equal((await run(`${today} 3:00 PM ET`)).verified, true, 'explicit future cutoff');
  assert.equal((await run(`${today} 15:00 Eastern`)).verified, true, '24-hour form');
  assert.equal((await run('December 9, 2026')).verified, true, 'next day needs no time');
  // Eastern evening: the UTC date has already rolled to the 9th; the 8th is not accepted on the 8th's authority.
  const lateEt = new Date('2026-12-09T02:00:00Z'); // 9:00 PM ET Dec 8
  assert.equal((await run(`${today} 11:30 PM ET`, lateEt)).reason, 'deadline_passed');
  assert.equal((await run('December 10, 2026', lateEt)).verified, true);
});

test('snippet-only and inaccessible sources never verify', async () => {
  const blocked = await verifyProcurementPage(URL_OK, { allowlist: ALLOWLIST, fetchOnce: serve({ [URL_OK]: { status: 403, text: '' } }) });
  assert.deepEqual([blocked.verified, blocked.stage, blocked.reason, blocked.detail], [false, 'source_retrieval', 'source_page_inaccessible', 'http_403']);
  const shell = await verify('<html><body><div id="root"></div><script>app()</script></body></html>');
  assert.equal(shell.stage, 'source_retrieval', 'a script-rendered shell has no text to verify');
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

test('queries follow the approved priority (state, municipal, school) and only name verified hosts', () => {
  const ids = buildProcurementTemplates(ALLOWLIST).map((t) => t.id);
  assert.deepEqual(ids, ['tier1_nh_state', 'tier2_municipal', 'tier3_school_district']);
  const [state, muni] = buildProcurementTemplates(ALLOWLIST);
  assert.match(state.query, /^\(site:das\.nh\.gov\)/);
  assert.match(muni.query, /site:www\.manchesternh\.gov OR site:manchesternh\.gov/);
  assert.deepEqual(buildProcurementTemplates([]), [], 'no verified host, no query');
  assert.ok(!buildProcurementTemplates(ALLOWLIST).some((t) => /sam\.gov/.test(t.query)), 'SAM.gov deferred');
  assert.equal(buildProcurementTemplates(ALLOWLIST).slice(0, authority.PROCUREMENT_SERP_SUBCAP).length, 2, 'the sub-cap runs state then municipal');
});
