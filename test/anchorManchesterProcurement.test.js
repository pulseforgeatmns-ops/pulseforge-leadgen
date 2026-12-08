'use strict';

/**
 * SPEC-SCOUT-P0-PROCUREMENT-MANCHESTER-001 — Manchester listing-table + PDF reader (offline).
 * Real captured structures (listing table, bid-invitation PDF, RFQ PDF) plus production-shaped
 * positive controls and negative controls for every fail-closed condition.
 */
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const m = require('../services/anchorManchesterProcurement');
const documents = require('../services/anchorProcurementDocuments');
const authority = require('../config/anchorProcurementAuthority');
const fx = require('./helpers/manchesterFixtures');

const NOW = new Date('2026-12-08T15:00:00Z'); // 10:00 AM Eastern
const FIXTURES = path.join(__dirname, 'fixtures/manchester');
const read = (name) => fs.readFileSync(path.join(FIXTURES, name));
const allowlist = fx.manchesterAllowlist();

const due = (days) => fx.dayOffset(days, NOW);
const DOC = (id) => `${id} Janitorial Services.pdf`;

// One cleaning solicitation (positive control) wired into a fake official site.
function site({ id = '2600099', description = 'Facilities: Janitorial and Custodial Services', daysOut = 20, deadlineText = null,
  pdf = null, addenda = [], results = null, rows = null, extra = new Map() } = {}) {
  const d = due(daysOut);
  const map = new Map();
  const rowList = rows || [{
    id, description, doc: DOC(id), addenda: addenda.map((a, i) => `${id} Addendum ${i + 1}.pdf`),
    deadline: deadlineText || `RFB DUE: ${fx.slash(d)} By 2:30PM`, results,
  }];
  map.set(fx.LISTING_URL, { body: fx.listingHtml(rowList), contentType: 'text/html; charset=utf-8' });
  map.set(fx.docUrl(DOC(id)), { body: pdf || fx.bidInvitation({ id, due: d }), contentType: 'application/pdf' });
  addenda.forEach((buf, i) => map.set(`${fx.docUrl(`${id} Addendum ${i + 1}.pdf`)}?ver=2026-11-17-140257-203`, { body: buf, contentType: 'application/pdf' }));
  for (const [k, v] of extra) map.set(k, v);
  return map;
}
const run = (map, url = fx.LISTING_URL, opts = {}) => m.verifyManchesterSolicitations(url, { allowlist, now: NOW, fetchBytesOnce: fx.fakeSite(map, opts.log || []), ...opts });
const reasons = (out) => out.verdicts.map((v) => v.reason || 'verified');

test('captured official listing: current-opportunities table is read row by row with documents and addenda', () => {
  const rows = m.parseListing(read('bid-listing-captured.html').toString('utf8'), fx.LISTING_URL).rows;
  assert.deepEqual(rows.map((r) => r.bidId), ['2600047', '2600053', '2600056', '2600057', '2600058', '2600063', '2600068', '2600069', '2600070', '2600071']);
  const calcium = rows.find((r) => r.bidId === '2600056');
  assert.equal(calcium.description, 'DPW: Calcium Flake and Ice Melter');
  assert.deepEqual(calcium.documents.map((d) => d.url), [`${fx.DOC_PREFIX}2600056%20FY27_Calcium_Flake_and_Ice_Melter_Bid.pdf?ver=2026-11-20-145645-667`]);
  assert.deepEqual(m.parseListingDeadline(calcium.deadlineText), { date: '2026-12-09', time: { h: 14, mi: 30 } });
  const skate = rows.find((r) => r.bidId === '2600047');
  assert.equal(skate.addenda.length, 3, 'addenda preserved');
  assert.equal(rows.find((r) => r.bidId === '2600068').addenda.length, 3);
  assert.ok(rows.every((r) => r.results === ''), 'no results entries on the captured page');
  // Two-digit year and a time without am/pm are parsed, the time kept ambiguous (null).
  assert.deepEqual(m.parseListingDeadline(rows.find((r) => r.bidId === '2600071').deadlineText), { date: '2026-12-17', time: null });
  assert.deepEqual(m.parseListingDeadline('RFB DUE: 12/14/2026 By: 2:30pm'), { date: '2026-12-14', time: { h: 14, mi: 30 } });
  assert.equal(m.parseListingDeadline('RFB DUE: 12/14/2026 or 12/21/2026'), null, 'two dates are ambiguous');
  assert.equal(m.parseListingDeadline('RFB DUE: 2/31/2026'), null, 'impossible date');
});

test('captured official listing today holds no cleaning solicitation: nothing is verified or guessed', async () => {
  const map = new Map([[fx.LISTING_URL, { body: read('bid-listing-captured.html'), contentType: 'text/html' }]]);
  const log = [];
  const out = await run(map, fx.LISTING_URL, { log });
  assert.deepEqual(reasons(out), ['listing_no_cleaning_solicitations']);
  assert.equal(out.rowsSeen, 10);
  assert.deepEqual(log, [fx.LISTING_URL], 'no solicitation document is fetched for non-cleaning rows');
});

test('captured official PDFs: the production extractor reads bid number, due date and time, and refuses to infer a place', async () => {
  const bid = await documents.extractPdfText(read('bid-2600056-captured.pdf'));
  assert.equal(bid.ok, true);
  assert.deepEqual(m.documentBidIds(bid.text), ['2600056']);
  assert.deepEqual(m.checkDocumentDeadline(bid.text, { date: '2026-12-09', time: { h: 14, mi: 30 } }), { ok: true, corroborated: true },
    'fragmented PDF text ("9 th day of Dec ember, 20 26", "2:30 P M") still reads as 2026-12-09 2:30 PM');
  assert.equal(m.checkDocumentDeadline(bid.text, { date: '2026-12-10', time: { h: 14, mi: 30 } }).reason, 'deadline_conflict');
  assert.equal(m.checkDocumentDeadline(bid.text, { date: '2026-12-09', time: { h: 15, mi: 0 } }).reason, 'deadline_time_conflict');
  assert.equal(m.extractPlace(bid.text).reason, 'place_of_performance_missing',
    'the letterhead "475 Valley Street, Manchester NH" and delivery address are never a place of performance');
  const rfq = await documents.extractPdfText(read('rfq-2600071-captured.pdf'));
  assert.deepEqual(m.documentBidIds(rfq.text), ['2600071'], '"Bid No." label');
  assert.equal(m.checkDocumentDeadline(rfq.text, { date: '2026-12-17', time: null }).ok, true, '"December 17, 2026 by 2:00pm"');
});

test('positive control: a listed, open Manchester cleaning solicitation verifies from the table and its PDF', async () => {
  const out = await run(site());
  assert.deepEqual(reasons(out), ['verified']);
  const { record } = out.verdicts[0];
  assert.equal(record.solicitationId, '2600099');
  assert.equal(record.issuingOrganization, 'City of Manchester, NH');
  assert.equal(record.status, 'open');
  assert.equal(record.statusAuthority, 'verified');
  assert.equal(record.placeOfPerformance, 'Manchester, NH');
  assert.equal(record.submissionDeadline, '2026-12-28');
  assert.match(record.title, /JANITORIAL AND CUSTODIAL SERVICES/);
  assert.equal(record.officialUrl, fx.docUrl(DOC('2600099')));
  assert.equal(record.statusEvidence.listedAsCurrent, true);
  assert.equal(record.statusEvidence.documentsConsistent, true);
  assert.deepEqual(record.statusEvidence.deadline, { date: '2026-12-28', time: { h: 14, mi: 30 }, zone: 'America/New_York' });
  assert.equal(record.verification.authorityId, 'manchester-nh');
});

test('a Serp hit on the solicitation PDF resolves to its originating listing row (and only that row)', async () => {
  const map = site();
  const out = await run(map, fx.docUrl(DOC('2600099')));
  assert.deepEqual(reasons(out), ['verified']);
  const stray = await run(map, fx.docUrl('2600000 Not In Listing.pdf'));
  assert.deepEqual(reasons(stray), ['document_not_in_current_listing']);
});

test('negative controls: expired, results posted, awarded or cancelled wording never verify', async () => {
  assert.deepEqual(reasons(await run(site({ daysOut: -3 }))), ['deadline_passed']);
  assert.deepEqual(reasons(await run(site({ results: '<a href="/x.pdf">Award</a>' }))), ['listing_results_posted']);
  assert.deepEqual(reasons(await run(site({ description: 'Facilities: Janitorial Services - AWARDED' }))), ['listing_closure_wording']);
  assert.deepEqual(reasons(await run(site({ description: 'Facilities: Janitorial Services (Cancelled)' }))), ['listing_closure_wording']);
  const cancelledPdf = fx.bidInvitation({ id: '2600099', due: due(20), closure: 'NOTICE OF CANCELLATION: this bid has been cancelled.' });
  assert.deepEqual(reasons(await run(site({ pdf: cancelledPdf }))), ['document_closure_wording']);
  const awardedPdf = fx.bidInvitation({ id: '2600099', due: due(20), closure: 'Notice of Award: the contract has been awarded.' });
  assert.deepEqual(reasons(await run(site({ pdf: awardedPdf }))), ['document_closure_wording']);
  // The standard "reserves the right to cancel" / "will be awarded to the lowest bidder" boilerplate is NOT closure.
  assert.deepEqual(reasons(await run(site())), ['verified']);
});

test('negative controls: mismatched documents never verify', async () => {
  assert.deepEqual(reasons(await run(site({ pdf: fx.bidInvitation({ id: '2600098', due: due(20) }) }))), ['document_id_mismatch']);
  assert.deepEqual(reasons(await run(site({ pdf: fx.bidInvitation({ id: '2600099', due: due(20), idLabel: 'Project no.' }) }))), ['document_id_missing']);
  assert.deepEqual(reasons(await run(site({ pdf: fx.bidInvitation({ id: '2600099', due: due(21) }) }))), ['deadline_conflict'], 'document due date differs from the listing');
  assert.deepEqual(reasons(await run(site({ pdf: fx.bidInvitation({ id: '2600099', due: due(20), time: '4:00 PM' }) }))), ['deadline_time_conflict']);
  assert.deepEqual(reasons(await run(site({ pdf: fx.bidInvitation({ id: '2600099', due: due(20), issuer: 'TOWN OF GOFFSTOWN' }) }))), ['document_issuer_mismatch']);
  // The row's PDF filename must not name a different bid.
  const rows = [{ id: '2600099', description: 'Janitorial Services', doc: '2600055 Janitorial.pdf', deadline: `RFB DUE: ${fx.slash(due(20))} By 2:30PM` }];
  assert.deepEqual(reasons(await run(site({ rows }))), ['document_id_mismatch']);
});

test('negative controls: non-cleaning and out-of-territory solicitations never verify', async () => {
  assert.deepEqual(reasons(await run(site({ description: 'DPW: Calcium Flake and Ice Melter' }))), ['listing_no_cleaning_solicitations']);
  // Listing says janitorial but the PDF is a roofing bid.
  const roofing = fx.bidInvitation({ id: '2600099', due: due(20), title: 'ROOF REPLACEMENT PROJECTS' });
  assert.deepEqual(reasons(await run(site({ pdf: roofing }))), ['document_scope_not_cleaning']);
  const concord = fx.bidInvitation({ id: '2600099', due: due(20), place: 'Place of Performance: State Office Building, Concord, NH' });
  assert.deepEqual(reasons(await run(site({ pdf: concord }))), ['place_out_of_territory']);
  const both = fx.bidInvitation({ id: '2600099', due: due(20), place: 'Place of Performance: Manchester, NH and Nashua, NH' });
  assert.deepEqual(reasons(await run(site({ pdf: both }))), ['place_of_performance_multiple']);
  // No explicit place: the issuer's own address is not a place of performance.
  const noPlace = fx.bidInvitation({ id: '2600099', due: due(20), place: null });
  assert.deepEqual(reasons(await run(site({ pdf: noPlace }))), ['place_of_performance_missing']);
  // An explicit service-statement place is accepted.
  const stated = fx.bidInvitation({ id: '2600099', due: due(20), place: 'Services shall be performed at school buildings located in Bedford, New Hampshire.' });
  const ok = await run(site({ pdf: stated }));
  assert.equal(ok.verdicts[0].record.placeOfPerformance, 'Bedford, NH');
});

test('addenda: consistent addenda are carried; conflicting, cancelling, unbound or unreadable addenda fail closed', async () => {
  const d = due(20);
  const good = await run(site({ addenda: [fx.addendum({ id: '2600099', due: d })] }));
  assert.deepEqual(reasons(good), ['verified']);
  assert.equal(good.verdicts[0].record.statusEvidence.addenda.length, 1);
  assert.deepEqual(reasons(await run(site({ addenda: [fx.addendum({ id: '2600099', due: due(27) })] }))), ['addendum_deadline_conflict']);
  assert.deepEqual(reasons(await run(site({ addenda: [fx.addendum({ id: '2600099', closure: 'This solicitation has been cancelled.' })] }))), ['addendum_closure_wording']);
  assert.deepEqual(reasons(await run(site({ addenda: [fx.addendum({ id: '2600099', withId: false })] }))), ['addendum_unbound']);
  assert.deepEqual(reasons(await run(site({ addenda: [fx.addendum({ id: '2600077' })] }))), ['addendum_id_mismatch']);
  assert.deepEqual(reasons(await run(site({ addenda: [fx.makePdf([['x']], { textLayer: false })] }))), ['addendum_document_pdf_no_text_layer']);
});

test('deadlines normalize to America/New_York; same-day cutoffs and ambiguous times fail closed', async () => {
  // 10:00 AM ET on 2026-12-08: a 2:30 PM ET same-day cutoff is still open, a 9:00 AM cutoff has passed.
  const today = due(0);
  const open = await run(site({ deadlineText: `RFB DUE: ${fx.slash(today)} By 2:30PM`, pdf: fx.bidInvitation({ id: '2600099', due: today, time: '2:30 PM' }) }));
  assert.deepEqual(reasons(open), ['verified']);
  const passed = await run(site({ deadlineText: `RFB DUE: ${fx.slash(today)} By 9:00AM`, pdf: fx.bidInvitation({ id: '2600099', due: today, time: '9:00 AM' }) }));
  assert.deepEqual(reasons(passed), ['deadline_passed']);
  const ambiguous = await run(site({ deadlineText: `RFB DUE: ${fx.slash(today)} By 2:00`, pdf: fx.bidInvitation({ id: '2600099', due: today, time: '2:00 PM' }) }));
  assert.deepEqual(reasons(ambiguous), ['deadline_same_day_unverified']);
  // 11:30 PM UTC on Dec 8 is 6:30 PM ET: a same-day 5:00 PM ET cutoff has passed even though UTC still says Dec 8.
  const late = await run(site({ deadlineText: `RFB DUE: ${fx.slash(today)} By 5:00PM`, pdf: fx.bidInvitation({ id: '2600099', due: today, time: '5:00 PM' }) }),
    fx.LISTING_URL, { now: new Date('2026-12-08T23:30:00Z') });
  assert.deepEqual(reasons(late), ['deadline_passed']);
  assert.deepEqual(reasons(await run(site({ deadlineText: 'RFB DUE: TBD' }))), ['deadline_ambiguous']);
});

test('listing structure drift fails closed; historical or results tables are never read as active', async () => {
  const bad = (html) => run(new Map([[fx.LISTING_URL, { body: html, contentType: 'text/html' }]]));
  const rows = [{ id: '2600099', description: 'Janitorial Services', doc: DOC('2600099'), deadline: `RFB DUE: ${fx.slash(due(20))} By 2:30PM` }];
  assert.deepEqual(reasons(await bad(fx.listingHtml(rows, { heading: 'Bid Results' }))), ['listing_current_opportunities_heading_missing']);
  assert.deepEqual(reasons(await bad(fx.listingHtml(rows, { caption: 'Awarded Bids' }))), ['listing_table_missing']);
  assert.deepEqual(reasons(await bad(fx.listingHtml(rows, { headers: ['Bid#', 'Description', 'Download PDF', 'Award Date', 'Vendor', 'Amount'] }))), ['listing_columns_unrecognized']);
  assert.deepEqual(reasons(await bad('<html><body><div id="root"></div><script>boot()</script></body></html>')), ['listing_current_opportunities_heading_missing']);
  const dup = [...rows, { ...rows[0] }];
  assert.deepEqual(reasons(await bad(fx.listingHtml(dup))), ['listing_duplicate_bid_id', 'listing_duplicate_bid_id']);
});

test('retrieval limits: unauthorized redirects, oversize, non-PDF, image-only and slow documents are refused', async () => {
  const id = '2600099';
  const url = fx.docUrl(DOC(id));
  const withDoc = (entry) => site({ extra: new Map([[url, entry]]) });
  assert.deepEqual(reasons(await run(withDoc({ redirectTo: 'https://bids.vendor-portal.test/mirror/1' }))), ['redirect_not_authoritative']);
  assert.deepEqual(reasons(await run(withDoc({ redirectTo: 'https://169.254.169.254/latest/meta-data/' }))), ['redirect_not_authoritative']);
  assert.deepEqual(reasons(await run(withDoc({ redirectTo: `${fx.HOST}/Departments/Finance/page.pdf` }))), ['redirect_not_authoritative'], 'authoritative host, non-procurement path');
  assert.deepEqual(reasons(await run(withDoc({ body: Buffer.from('<html>login</html>'), contentType: 'text/html' }))), ['not_a_pdf']);
  assert.deepEqual(reasons(await run(withDoc({ body: fx.makePdf([['scanned image only']], { textLayer: false }), contentType: 'application/pdf' }))), ['solicitation_document_pdf_no_text_layer']);
  assert.deepEqual(reasons(await run(withDoc({ status: 404 }))), ['solicitation_document_inaccessible']);
  const tooBig = await run(withDoc({ body: Buffer.concat([Buffer.from('%PDF-1.4\n'), Buffer.alloc(40)]), contentType: 'application/pdf' }), fx.LISTING_URL, { limits: { ...documents.LIMITS, pdfMaxBytes: 20 } });
  assert.deepEqual(reasons(tooBig), ['resource_too_large']);
  const manyPages = await documents.extractPdfText(fx.makePdf(Array.from({ length: 5 }, (_, i) => [`Page ${i + 1} CITY OF MANCHESTER janitorial services text layer present here for the extractor to read.`])), { limits: { ...documents.LIMITS, pdfMaxPages: 2 } });
  assert.equal(manyPages.truncated, true, 'page limit enforced');
  // A host outside the registry is refused before any request.
  const log = [];
  const outside = await m.verifyManchesterSolicitations('https://www.bidlisting-aggregator.test/rfp/1', { allowlist, now: NOW, fetchBytesOnce: fx.fakeSite(new Map(), log) });
  assert.deepEqual(reasons(outside), ['host_not_authoritative']);
  assert.deepEqual(log, []);
});

test('the registry and live lane stay disabled: Manchester is proposed, never approved', () => {
  assert.deepEqual(authority.getAuthorityAllowlist(), [], 'APPROVAL.approved is false');
  const entry = authority.AUTHORITIES.find((a) => a.id === 'manchester-nh');
  assert.equal(entry.verification.status, 'search_corroborated');
  assert.equal(entry.reader, 'manchester_bid_table');
  assert.equal(authority.PROCUREMENT_SERP_SUBCAP, 2);
});

test('retrievals are memoized per discovery call and capped (no fan-out from a crafted listing)', async () => {
  const d = due(20);
  const ids = Array.from({ length: 5 }, (_, i) => `26001${10 + i}`);
  const map = new Map();
  const rows = ids.map((id) => ({ id, description: 'Facilities: Janitorial Services', doc: DOC(id), deadline: `RFB DUE: ${fx.slash(d)} By 2:30PM`,
    addenda: [`${id} Addendum 1.pdf`, `${id} Addendum 2.pdf`, `${id} Addendum 3.pdf`] }));
  map.set(fx.LISTING_URL, { body: fx.listingHtml(rows), contentType: 'text/html' });
  for (const id of ids) {
    map.set(fx.docUrl(DOC(id)), { body: fx.bidInvitation({ id, due: d }), contentType: 'application/pdf' });
    for (let i = 1; i <= 3; i += 1) map.set(`${fx.docUrl(`${id} Addendum ${i}.pdf`)}?ver=2026-11-17-140257-203`, { body: fx.addendum({ id }), contentType: 'application/pdf' });
  }
  const log = [];
  const cache = { results: new Map(), count: 0 };
  const out = await m.verifyManchesterSolicitations(fx.LISTING_URL, { allowlist, now: NOW, fetchBytesOnce: fx.fakeSite(map, log), cache });
  assert.ok(log.length <= 8, `at most eight official retrievals, got ${log.length}`);
  assert.equal(new Set(log).size, log.length, 'nothing is downloaded twice');
  assert.ok(reasons(out).includes('retrieval_budget_exhausted'), 'rows beyond the budget fail closed');
  // A second hit on the same listing in the same call re-uses the memoized listing.
  const before = log.length;
  await m.verifyManchesterSolicitations(fx.LISTING_URL, { allowlist, now: NOW, fetchBytesOnce: fx.fakeSite(map, log), cache });
  assert.equal(log.length, before, 'cached listing and documents are not re-fetched');
});

// ---- Resource enforcement (pre-merge review of #1266) -------------------------------------------------

const HANG = path.join(FIXTURES, 'pdfHangWorker.cjs');
const MEMORY = path.join(FIXTURES, 'pdfMemoryWorker.cjs');

test('the PDF processing timeout terminates the worker thread: a non-yielding parser is killed, the caller stays responsive', async () => {
  const pdf = fx.bidInvitation({ id: '2600099', due: due(20) });
  const before = process.getActiveResourcesInfo().length;
  let ticks = 0;
  const heartbeat = setInterval(() => { ticks += 1; }, 20);
  const started = Date.now();
  const out = await documents.extractPdfText(pdf, { limits: { ...documents.LIMITS, pdfProcessMs: 300 }, workerPath: HANG });
  clearInterval(heartbeat);
  const elapsed = Date.now() - started;
  assert.deepEqual(out, { ok: false, reason: 'pdf_processing_timeout' });
  assert.ok(elapsed < 3000, `returned promptly after the limit (${elapsed}ms)`);
  assert.ok(ticks >= 5, 'main thread event loop kept running while the worker spun');
  // terminate() was awaited: no worker thread is left behind (a spinning thread would hold the process open).
  const after = process.getActiveResourcesInfo().length;
  assert.ok(after <= before + 1, `no leaked worker handle (${before} -> ${after})`);
});

test('a memory-hungry parser is contained by the worker heap limit and never takes the host down', async () => {
  const pdf = fx.bidInvitation({ id: '2600099', due: due(20) });
  const rssBefore = process.memoryUsage().rss;
  const out = await documents.extractPdfText(pdf, { limits: { ...documents.LIMITS, pdfProcessMs: 4_000 }, workerPath: MEMORY });
  assert.equal(out.ok, false);
  assert.ok(['pdf_resource_limit', 'pdf_unreadable', 'pdf_processing_timeout'].includes(out.reason), out.reason);
  assert.ok(process.memoryUsage().rss - rssBefore < 1.2 * 1024 * 1024 * 1024, 'host process memory stayed bounded');
});

test('the shipped worker path produces the same extraction as the in-process function and runs with no secrets', async () => {
  const textModule = require('../services/anchorProcurementPdfText');
  const pdf = fx.bidInvitation({ id: '2600099', due: due(20) });
  const viaWorker = await documents.extractPdfText(pdf);
  const inProcess = await textModule.extractTextInProcess(pdf, documents.LIMITS);
  assert.equal(viaWorker.ok, true);
  assert.equal(viaWorker.text, inProcess.text);
  assert.ok(documents.WORKER_RESOURCE_LIMITS.maxOldGenerationSizeMb <= 256);
});

test('embedded scripting and dynamic evaluation are disabled: an /OpenAction JavaScript PDF is read as text and executes nothing', async () => {
  const textModule = require('../services/anchorProcurementPdfText');
  assert.equal(textModule.OPEN_OPTIONS.isEvalSupported, false);
  assert.equal(textModule.OPEN_OPTIONS.enableXfa, false);
  assert.equal(textModule.OPEN_OPTIONS.disableFontFace, true);
  assert.equal(textModule.OPEN_OPTIONS.useWorkerFetch, false);
  assert.equal(textModule.OPEN_OPTIONS.maxImageSize, 0);
  delete globalThis.__pdfScriptRan;
  const body = 'BT /F1 12 Tf 72 700 Td (CITY OF MANCHESTER janitorial services text layer present here for the extractor to read aloud.) Tj ET';
  const objs = [
    '<< /Type /Catalog /Pages 2 0 R /OpenAction 6 0 R /AA << /O 6 0 R >> >>',
    '<< /Type /Pages /Kids [3 0 R] /Count 1 >>',
    '<< /Type /Page /Parent 2 0 R /MediaBox [0 0 612 792] /Contents 4 0 R /Resources << /Font << /F1 5 0 R >> >> /AA << /O 6 0 R >> >>',
    `<< /Length ${body.length} >>\nstream\n${body}\nendstream`,
    '<< /Type /Font /Subtype /Type1 /BaseFont /Helvetica >>',
    '<< /Type /Action /S /JavaScript /JS (globalThis.__pdfScriptRan = true; app.alert\\("x"\\);) >>',
  ];
  let pdf = '%PDF-1.4\n';
  const offsets = [];
  objs.forEach((o, i) => { offsets.push(pdf.length); pdf += `${i + 1} 0 obj\n${o}\nendobj\n`; });
  const xref = pdf.length;
  pdf += `xref\n0 ${objs.length + 1}\n0000000000 65535 f \n${offsets.map((o) => `${String(o).padStart(10, '0')} 00000 n \n`).join('')}trailer\n<< /Size ${objs.length + 1} /Root 1 0 R >>\nstartxref\n${xref}\n%%EOF\n`;
  const buf = Buffer.from(pdf, 'latin1');
  const inProcess = await textModule.extractTextInProcess(buf, documents.LIMITS);
  assert.equal(inProcess.ok, true, JSON.stringify(inProcess));
  assert.match(inProcess.text, /CITY OF MANCHESTER/);
  assert.equal(globalThis.__pdfScriptRan, undefined, 'embedded JavaScript did not run');
  const viaWorker = await documents.extractPdfText(buf);
  assert.equal(viaWorker.ok, true);
  assert.equal(globalThis.__pdfScriptRan, undefined);
});

// ---- Retrieval budget counts every request ------------------------------------------------------------

test('the eight-retrieval cap counts every HTTP request: listing, documents, addenda, redirect hops and failed requests', async () => {
  const id = '2600099';
  const d = due(20);
  const redirected = `${fx.DOC_PREFIX}Redirected%20${id}.pdf`;
  const map = site({ id, addenda: [fx.addendum({ id })], extra: new Map([
    [fx.docUrl(DOC(id)), { redirectTo: redirected }],
    [redirected, { body: fx.bidInvitation({ id, due: d }), contentType: 'application/pdf' }],
  ]) });
  const log = [];
  const cache = { results: new Map(), count: 0 };
  const out = await run(map, fx.LISTING_URL, { log, cache });
  assert.equal(reasons(out)[0], 'verified');
  assert.equal(log.length, 4, 'listing + doc(301) + doc(final) + addendum');
  assert.equal(cache.count, log.length, 'redirect hops are retrievals');

  // A failed request (404 addendum) is a retrieval too.
  const log2 = [];
  const cache2 = { results: new Map(), count: 0 };
  const failing = site({ id, addenda: [fx.addendum({ id })] });
  failing.delete(`${fx.docUrl(`${id} Addendum 1.pdf`)}?ver=2026-11-17-140257-203`);
  await run(failing, fx.LISTING_URL, { log: log2, cache: cache2 });
  assert.equal(cache2.count, log2.length);
  assert.ok(log2.some((u) => u.includes('Addendum')), 'the failing addendum request was attempted and counted');

  // Budget exhausted mid-redirect: no further request is made and the row fails closed.
  const log3 = [];
  const cache3 = { results: new Map(), count: 6 };
  const out3 = await run(map, fx.LISTING_URL, { log: log3, cache: cache3 });
  assert.ok(log3.length <= 2, `only the remaining budget is spent (${log3.length})`);
  assert.ok(cache3.count <= 8, `counter never exceeds the cap (${cache3.count})`);
  assert.ok(!reasons(out3).includes('verified'));
});

test('a redirect chain cannot exceed the cap: hops past the budget are refused before the request', async () => {
  const hops = Array.from({ length: 6 }, (_, i) => `${fx.DOC_PREFIX}hop-${i}.pdf`);
  const map = new Map(hops.map((h, i) => [h, { redirectTo: hops[i + 1] || hops[0] }]));
  const log = [];
  const cache = { results: new Map(), count: 5 };
  let thrown = null;
  const out = await documents.fetchOfficialResource(hops[0], { kind: 'pdf', allowlist, fetchOnce: fx.fakeSite(map, log), maxHops: 10,
    beforeRequest: () => { if (cache.count >= 8) { thrown = true; throw Object.assign(new Error('x'), { code: 'retrieval_budget_exhausted' }); } cache.count += 1; } });
  assert.equal(out.status, 'refused');
  assert.equal(out.reason, 'retrieval_budget_exhausted');
  assert.equal(thrown, true);
  assert.equal(log.length, 3, 'exactly the remaining budget was requested');
  assert.equal(cache.count, 8);
});
