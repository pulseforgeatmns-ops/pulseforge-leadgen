'use strict';

/**
 * SPEC-SCOUT-P0-PROCUREMENT-MANCHESTER-001 — City of Manchester bid listing + PDF solicitation reader.
 *
 * Manchester publishes no per-bid HTML page. Its official Purchasing Division page lists current
 * opportunities in one HTML table (Bid#, Description, Download PDF, Bid Opening, Addenda, Results);
 * every solicitation is a PDF under the same official host. A solicitation is verified only when
 * ALL hold, each read from the official source and failing closed on any gap:
 *   - the row is in the "Current Opportunities" table, has no Results entry and no closure wording;
 *   - the row's deadline (Manchester local time, America/New_York) has not passed;
 *   - the solicitation PDF (same host, registry path pattern) carries the same bid number, is issued
 *     by the City of Manchester, states a consistent due date, and names a cleaning scope;
 *   - the PDF states the place of performance explicitly in an in-territory NH municipality (the
 *     issuer's own address is never used);
 *   - every addendum is a readable official PDF for the same bid with no cancellation and no
 *     conflicting due date.
 * Reuses the existing authority registry, network guard, redirect validation and Eastern-time helpers.
 */

const { parseDocument, DomUtils } = require('htmlparser2');
const { SERVICE_CITIES } = require('../config/anchorTriggerEventTargeting');
const verifier = require('./anchorProcurementPageVerifier');
const documents = require('./anchorProcurementDocuments');

const READER_ID = 'manchester_bid_table';
const MAX_ROWS_VERIFIED = 5; // cleaning-prefiltered rows verified per listing read
const MAX_ADDENDA = 3;
const MAX_RETRIEVALS_PER_DISCOVERY = 8; // listing + documents, shared by every Serp hit of one discovery call
const ISSUER = 'City of Manchester, NH';
const LISTING_COLUMNS = ['bid#', 'description', 'downloadpdf', 'bidopening', 'addenda', 'results'];
const CLEANING_HINT = /\b(?:janitorial|custodial|cleaning)\b/i;
const MONTHS = ['january', 'february', 'march', 'april', 'may', 'june', 'july', 'august', 'september', 'october', 'november', 'december'];
const MONTH_ALT = MONTHS.join('|');
const ROW_CLOSED = /\b(?:cancel+ed|cancellation|rescind\w*|withdrawn|postponed|awarded|award(?:ed)?\s+to|no\s+longer|closed|extended)\b/i;

const fail = (stage, reason, detail) => ({ verified: false, stage, reason, ...(detail ? { detail } : {}) });
const text = (node) => DomUtils.textContent(node).replace(/ /g, ' ').replace(/\s+/g, ' ').trim();
const pad = (n) => String(n).padStart(2, '0');

function isoDate(y, m, d) {
  const date = new Date(Date.UTC(y, m - 1, d));
  if (date.getUTCFullYear() !== y || date.getUTCMonth() !== m - 1 || date.getUTCDate() !== d) return null;
  return `${y}-${pad(m)}-${pad(d)}`;
}

/** "RFB DUE: 12/9/2026 By 2:30PM", "RFQ Due: 12/17/26 By 2:00" → { date, time|null } or null when ambiguous. */
function parseListingDeadline(value) {
  const dates = [...new Set([...String(value || '').matchAll(/\b(\d{1,2})\/(\d{1,2})\/(\d{4}|\d{2})\b/g)]
    .map((m) => isoDate(m[3].length === 2 ? 2000 + Number(m[3]) : Number(m[3]), Number(m[1]), Number(m[2]))))];
  if (dates.length !== 1 || !dates[0]) return null;
  const t = String(value).match(/\bby\s*:?\s*(1[0-2]|0?[1-9])(?::([0-5]\d))?\s*([ap])\.?m\b/i);
  const time = t ? { h: (Number(t[1]) % 12) + (t[3].toLowerCase() === 'p' ? 12 : 0), mi: Number(t[2] || 0) } : null;
  return { date: dates[0], time };
}

function absolute(href, base) {
  try { return new URL(href, base).toString(); } catch { return null; }
}

/**
 * The Current Opportunities table only. Returns { ok, rows[], reason }. Rows carry the bid number,
 * description, document links, deadline text and addenda; structure drift fails closed.
 */
function parseListing(html, listingUrl) {
  const doc = parseDocument(String(html || ''), { withStartIndices: true });
  const headings = DomUtils.findAll((el) => /^h[1-4]$/.test(el.name), doc.children)
    .filter((h) => /current\s+opportunities/i.test(text(h)));
  if (!headings.length) return { ok: false, reason: 'listing_current_opportunities_heading_missing', rows: [] };
  const start = headings[0].startIndex;
  const tables = DomUtils.findAll((el) => el.name === 'table', doc.children)
    .filter((t) => t.startIndex > start && /bid\s*\/\s*rfp\s+information/i.test(text(DomUtils.findAll((c) => c.name === 'caption', t.children)[0] || { children: [] })));
  if (tables.length !== 1) return { ok: false, reason: tables.length ? 'listing_table_ambiguous' : 'listing_table_missing', rows: [] };
  const trs = DomUtils.findAll((el) => el.name === 'tr', tables[0].children);
  const header = trs[0] && DomUtils.findAll((el) => el.name === 'td' || el.name === 'th', trs[0].children).map((c) => text(c).toLowerCase().replace(/[^a-z#]/g, ''));
  if (!header || LISTING_COLUMNS.some((col, i) => header[i] !== col)) return { ok: false, reason: 'listing_columns_unrecognized', rows: [] };

  const rows = [];
  const seen = new Map();
  for (const tr of trs.slice(1)) {
    const cells = DomUtils.findAll((el) => el.name === 'td', tr.children);
    if (cells.length < 6) continue;
    const bidId = text(cells[0]);
    if (!/^\d{7}$/.test(bidId)) continue; // not a solicitation row (never guessed at)
    const paragraphs = DomUtils.findAll((el) => el.name === 'p', cells[1].children).map(text).filter(Boolean);
    const description = (paragraphs[0] || text(cells[1])).replace(/\s*Questions\s*:.*$/i, '').trim();
    const links = (cell) => DomUtils.findAll((el) => el.name === 'a' && el.attribs?.href, cell.children)
      .map((a) => ({ label: text(a), url: absolute(a.attribs.href, listingUrl) })).filter((l) => l.url);
    const row = {
      bidId, description,
      rowText: text(tr),
      documents: links(cells[2]),
      deadlineText: text(cells[3]),
      addenda: links(cells[4]),
      results: text(cells[5]),
    };
    seen.set(bidId, (seen.get(bidId) || 0) + 1);
    rows.push(row);
  }
  return { ok: true, rows: rows.map((r) => ({ ...r, duplicate: seen.get(r.bidId) > 1 })) };
}

// ---- PDF text reading. PDF extraction fragments words ("Dec ember", "20 26"), so matching works on a
// compact (whitespace-free, lowercase) view; display strings come from the spaced text.
const compactOf = (value) => String(value || '').replace(/\s+/g, '').toLowerCase();

function documentBidIds(spaced) {
  // Compact view: real PDF extraction splits digits ("Bid No. 2600 071"), so labels and numbers are
  // matched without whitespace.
  const c = compactOf(spaced);
  const ids = [...c.matchAll(/(?:bid|rfp|rfq|rfb|ifb|itb)(?:db)?(?:#|no\.?|number):?(\d{7})(?!\d)/g)].map((m) => m[1]);
  ids.push(...[...c.matchAll(/project#:?(\d{7})(?!\d)/g)].map((m) => m[1]));
  return [...new Set(ids)];
}

const DATE_PATTERNS = [
  new RegExp(`(?<!\\d)(\\d{1,2})(?:st|nd|rd|th)?dayof(${MONTH_ALT}),?(\\d{4})?`, 'g'),
  new RegExp(`(${MONTH_ALT}),?(\\d{1,2})(?!\\d)(?:st|nd|rd|th)?(?:,?(\\d{4}))?`, 'g'),
  /(?<!\d)(\d{1,2})\/(\d{1,2})\/(\d{4}|\d{2})(?!\d)/g,
];

function dueStatements(spaced) {
  const c = compactOf(spaced);
  const out = [];
  const consider = (month, day, year, index) => {
    const before = c.slice(Math.max(0, index - 60), index);
    const around = c.slice(Math.max(0, index - 120), index + 150);
    // Other schedule milestones (questions, site visits, interviews, issue/selection dates) are not the bid due date.
    if (/question|inquir|sitevisit|walk-?through|prebid|conference|interview|issued|issuedate|publish|posted|anticipated|selection|award/.test(before.slice(-40))) return;
    const due = /due|receivedbefore|onorbefore|nolaterthan|submittedby|beforeorat|prevailingtime|opening|deadline/.test(around);
    const timeOfDay = /\d{1,2}(?::\d{2})?[ap]\.?m/.test(around.slice(60));
    if (!due && !timeOfDay) return;
    // The clock time sits right before ("before or at 2:30 PM ... of the 9th day of December") or
    // right after ("December 17, 2026 by 2:00pm") the date; the nearest distinct one is used.
    const clock = (segment) => [...new Set([...segment.matchAll(/(1[0-2]|0?[1-9])(?::([0-5]\d))?([ap])\.?m/g)].map((x) => `${x[1]}:${x[2] || '00'}${x[3]}`))];
    const near = [...clock(c.slice(Math.max(0, index - 45), index)), ...clock(c.slice(index, index + 70))];
    const parsed = near.length === 1 ? near[0].match(/^(\d+):(\d+)([ap])$/) : null;
    const t = parsed ? [null, parsed[1], parsed[2], parsed[3]] : null;
    out.push({
      month, day, year: year || null,
      time: t ? { h: (Number(t[1]) % 12) + (t[3] === 'p' ? 12 : 0), mi: Number(t[2] || 0) } : null,
    });
  };
  for (const m of c.matchAll(DATE_PATTERNS[0])) consider(MONTHS.indexOf(m[2]) + 1, Number(m[1]), m[3] ? Number(m[3]) : null, m.index);
  for (const m of c.matchAll(DATE_PATTERNS[1])) consider(MONTHS.indexOf(m[1]) + 1, Number(m[2]), m[3] ? Number(m[3]) : null, m.index);
  for (const m of c.matchAll(DATE_PATTERNS[2])) {
    consider(Number(m[1]), Number(m[2]), m[3].length === 2 ? 2000 + Number(m[3]) : Number(m[3]), m.index);
  }
  return out.filter((s) => s.month >= 1 && s.month <= 12 && s.day >= 1 && s.day <= 31);
}

// Closure/cancellation wording that is NOT the standard "reserves the right to cancel" boilerplate.
const DOC_CLOSED = new RegExp([
  'hasbeencancel', 'havebeencancel', 'wascancel', 'iscancel', 'bidcancel', 'solicitationcancel', 'cancellationnotice',
  'noticeofcancel', 'noticeofaward', 'noticeofintenttoaward', 'awardnotice', 'bidresults', 'hasbeenawarded', 'havebeenawarded',
  'wasawarded', 'nolongeraccepting', 'rescinded', 'hasbeenwithdrawn', 'bidsarenowclosed', 'solicitationisclosed',
].join('|'));

function sameDueDate(statement, deadline) {
  const [y, m, d] = deadline.date.split('-').map(Number);
  return statement.month === m && statement.day === d && (statement.year == null || statement.year === y);
}

/** Cross-check one document's due statements against the listing deadline. */
function checkDocumentDeadline(spaced, deadline) {
  const statements = dueStatements(spaced);
  if (!statements.length) return { ok: false, reason: 'document_deadline_missing' };
  const conflicting = statements.find((s) => !sameDueDate(s, deadline));
  if (conflicting) return { ok: false, reason: 'deadline_conflict', detail: `${conflicting.month}/${conflicting.day}${conflicting.year ? `/${conflicting.year}` : ''}` };
  const timed = statements.filter((s) => s.time);
  if (deadline.time && timed.some((s) => s.time.h !== deadline.time.h || s.time.mi !== deadline.time.mi)) {
    return { ok: false, reason: 'deadline_time_conflict' };
  }
  return { ok: true, corroborated: true };
}

const PLACE_LABELLED = /(?:place of performance|performance location|work location|location of (?:work|services)|service locations?|project location|site location)s?\s*[:\-–]\s*([^\n]{3,200})/gi;
const PLACE_STATEMENTS = [
  /\b(?:services?|work)\s+(?:shall|will|are\s+to|is\s+to)\s+be\s+(?:performed|provided|rendered)\s+(?:at|in|within)\s+([^.]{3,200})/gi,
  /\b(?:buildings|facilities|properties|sites|locations|schools)\b[^.]{0,80}?\blocated\s+(?:in|within|at)\s+([^.]{3,160})/gi,
];

/** Explicit place-of-performance statements only; the issuer letterhead/delivery address is never read. */
function extractPlace(spaced) {
  const flat = spaced.replace(/\s+/g, ' ');
  const candidates = [];
  for (const re of [PLACE_LABELLED, ...PLACE_STATEMENTS]) {
    for (const m of (re === PLACE_LABELLED ? spaced : flat).matchAll(re)) candidates.push(m[1]);
  }
  if (!candidates.length) return fail('evidence_extraction', 'place_of_performance_missing');
  const cities = [...new Set(candidates.flatMap((value) => SERVICE_CITIES.filter((city) => (
    new RegExp(`\\b${city}\\b,?\\s*(?:NH|N\\.H\\.|New Hampshire)\\b`, 'i').test(value))).map((c) => c.toLowerCase())))];
  if (cities.length > 1) return fail('evidence_extraction', 'place_of_performance_multiple');
  if (!cities.length) return fail('evidence_extraction', 'place_out_of_territory', candidates[0].slice(0, 80));
  const city = SERVICE_CITIES.find((c) => c.toLowerCase() === cities[0]);
  return { ok: true, place: `${city}, NH` };
}

function deadlineStillOpen(deadline, now) {
  const nowDate = new Date(now);
  const floorDay = [verifier.dayInZone(nowDate, verifier.ET), nowDate.toISOString().slice(0, 10)].sort().pop();
  if (deadline.date < floorDay) return fail('evidence_extraction', 'deadline_passed', deadline.date);
  if (deadline.date === floorDay) {
    if (!deadline.time) return fail('evidence_extraction', 'deadline_same_day_unverified');
    const cutoff = verifier.easternInstant(deadline.date, deadline.time.h, deadline.time.mi);
    if (cutoff <= nowDate.getTime()) return fail('evidence_extraction', 'deadline_passed', 'same_day_cutoff_passed');
  }
  return { ok: true };
}

// Retrievals are memoized per discovery call and capped, so several Serp hits on one listing never
// re-download it and a crafted listing cannot fan out into unbounded fetches.
// The budget counts every HTTP request actually issued — redirect hops, failed requests, listings,
// solicitation documents and addenda alike — not logical retrievals.
function requestBudget(ctx) {
  return () => {
    if (ctx.cache.count >= MAX_RETRIEVALS_PER_DISCOVERY) throw Object.assign(new Error('retrieval budget exhausted'), { code: 'retrieval_budget_exhausted' });
    ctx.cache.count += 1;
  };
}

async function cachedRetrieve(ctx, key, load) {
  const cache = ctx.cache;
  if (cache.results.has(key)) return cache.results.get(key);
  if (cache.count >= MAX_RETRIEVALS_PER_DISCOVERY) return { status: 'refused', reason: 'retrieval_budget_exhausted' };
  const result = await load();
  cache.results.set(key, result);
  return result;
}

async function readPdf(url, ctx, role) {
  const res = await cachedRetrieve(ctx, `pdf:${url}`, async () => {
    const fetched = await documents.fetchOfficialResource(url, { kind: 'pdf', allowlist: ctx.allowlist, fetchOnce: ctx.fetchBytesOnce, beforeRequest: requestBudget(ctx), limits: ctx.limits });
    if (fetched.status !== 'retrieved') return fetched;
    const pdf = await documents.extractPdfText(fetched.buffer, { limits: ctx.limits });
    return { ...fetched, buffer: null, pdf };
  });
  if (res.status === 'refused') return fail('preliminary_screening', res.reason, res.detail);
  if (res.status !== 'retrieved') return fail('source_retrieval', `${role}_document_inaccessible`, res.reason || (res.httpStatus != null ? `http_${res.httpStatus}` : 'no_response'));
  if (!res.pdf.ok) return fail('evidence_extraction', `${role}_document_${res.pdf.reason}`);
  return { ok: true, url: res.finalUrl, text: res.pdf.text, httpStatus: res.httpStatus, observedAt: res.observedAt };
}

/** Verify one listing row against its documents. Pure of listing state; fetches only official PDFs. */
async function verifyRow(row, ctx) {
  if (row.duplicate) return fail('evidence_extraction', 'listing_duplicate_bid_id');
  if (row.results) return fail('evidence_extraction', 'listing_results_posted');
  if (ROW_CLOSED.test(`${row.description} ${row.deadlineText}`)) return fail('evidence_extraction', 'listing_closure_wording');
  if (!CLEANING_HINT.test(row.description)) return fail('preliminary_screening', 'listing_scope_not_cleaning');
  const deadline = parseListingDeadline(row.deadlineText);
  if (!deadline) return fail('evidence_extraction', 'deadline_ambiguous', row.deadlineText.slice(0, 60));
  const open = deadlineStillOpen(deadline, ctx.now);
  if (!open.ok) return open;
  if (row.documents.length !== 1) return fail('evidence_extraction', row.documents.length ? 'solicitation_document_ambiguous' : 'solicitation_document_missing');
  const leading = decodeURIComponent(new URL(row.documents[0].url).pathname.split('/').pop()).match(/^(\d{7})/);
  if (leading && leading[1] !== row.bidId) return fail('evidence_extraction', 'document_id_mismatch', 'filename');

  const doc = await readPdf(row.documents[0].url, ctx, 'solicitation');
  if (!doc.ok) return doc;
  const head = doc.text.slice(0, 3000);
  const letterhead = compactOf(head.slice(0, 700));
  const firstIssuer = letterhead.match(/(?:cityof|townof)([a-z]+)/);
  if (!firstIssuer || !firstIssuer[1].startsWith('manchester')) {
    return fail('evidence_extraction', 'document_issuer_mismatch');
  }
  const ids = documentBidIds(doc.text);
  if (!ids.length) return fail('evidence_extraction', 'document_id_missing');
  if (ids.length > 1 || ids[0] !== row.bidId) return fail('evidence_extraction', 'document_id_mismatch', ids.join(','));
  if (DOC_CLOSED.test(compactOf(doc.text))) return fail('evidence_extraction', 'document_closure_wording');
  const dueCheck = checkDocumentDeadline(doc.text, deadline);
  if (!dueCheck.ok) return fail('evidence_extraction', dueCheck.reason, dueCheck.detail);
  const scopeLine = head.split('\n').find((l) => verifier.CLEANING_SCOPE.test(l));
  if (!scopeLine) return fail('evidence_extraction', 'document_scope_not_cleaning');
  const place = extractPlace(doc.text);
  if (!place.ok) return place;

  const addendaEvidence = [];
  for (const addendum of row.addenda.slice(0, MAX_ADDENDA)) {
    const read = await readPdf(addendum.url, ctx, 'addendum');
    if (!read.ok) return read;
    const addIds = documentBidIds(read.text);
    if (!addIds.length) return fail('evidence_extraction', 'addendum_unbound');
    if (addIds.length > 1 || addIds[0] !== row.bidId) return fail('evidence_extraction', 'addendum_id_mismatch', addIds.join(','));
    if (DOC_CLOSED.test(compactOf(read.text))) return fail('evidence_extraction', 'addendum_closure_wording');
    const statements = dueStatements(read.text);
    if (statements.some((s) => !sameDueDate(s, deadline))) return fail('evidence_extraction', 'addendum_deadline_conflict');
    addendaEvidence.push({ label: addendum.label, url: read.url });
  }
  if (row.addenda.length > MAX_ADDENDA) return fail('evidence_extraction', 'addenda_exceed_review_limit');

  const title = scopeLine.replace(/\s+/g, ' ').trim().slice(0, 140);
  return {
    verified: true,
    record: {
      solicitationId: row.bidId,
      issuingOrganization: ISSUER,
      title,
      placeOfPerformance: place.place,
      publicationDate: null,
      submissionDeadline: deadline.date,
      status: 'open',
      statusAuthority: 'verified',
      officialUrl: doc.url,
      observedFacts: [
        `Solicitation ${row.bidId}: ${title}`,
        `Issued by ${ISSUER}; listed as a current opportunity; submissions due ${deadline.date} (America/New_York); place of performance ${place.place}`,
      ],
      statusEvidence: {
        method: 'listing_membership_deadline_documents',
        listingUrl: ctx.listingUrl,
        listedAsCurrent: true,
        deadline: { date: deadline.date, time: deadline.time, zone: verifier.ET },
        documentsConsistent: true,
        solicitationDocument: doc.url,
        addenda: addendaEvidence,
      },
      verification: {
        host: new URL(doc.url).hostname, authorityKind: ctx.entry.kind, authorityId: ctx.entry.id,
        redirected: verifier.comparableUrl(doc.url) !== verifier.comparableUrl(row.documents[0].url), observedAt: doc.observedAt,
      },
    },
    httpStatus: doc.httpStatus,
  };
}

/**
 * Entry point for a Serp result on a Manchester-reader authority. `url` is either the listing page or
 * a solicitation document; either way the listing is the authority on membership, and a document URL
 * only selects its originating row. Returns { verdicts, listingStatus, rowsSeen }.
 */
async function verifyManchesterSolicitations(url, opts = {}) {
  const allowlist = opts.allowlist;
  const now = opts.now || new Date();
  const first = verifier.authorityFor(url, allowlist);
  if (!first.ok) return { verdicts: [fail('preliminary_screening', first.reason)], rowsSeen: 0 };
  const entry = first.entry;
  if (entry.reader !== READER_ID) return { verdicts: [fail('preliminary_screening', 'reader_not_configured')], rowsSeen: 0 };
  const listingUrl = new URL(entry.listingPath, `https://${first.host}`).toString();
  const ctx = {
    allowlist, entry, now, listingUrl, fetchBytesOnce: opts.fetchBytesOnce || opts.fetchOnce, limits: opts.limits,
    cache: opts.cache || { results: new Map(), count: 0 },
  };

  const listingRes = await cachedRetrieve(ctx, `html:${listingUrl}`, () => documents.fetchOfficialResource(listingUrl, { kind: 'html', allowlist, fetchOnce: ctx.fetchBytesOnce, beforeRequest: requestBudget(ctx), limits: ctx.limits }));
  if (listingRes.status === 'refused') return { verdicts: [fail('preliminary_screening', listingRes.reason, listingRes.detail)], rowsSeen: 0 };
  if (listingRes.status !== 'retrieved') {
    return { verdicts: [fail('source_retrieval', 'listing_inaccessible', listingRes.reason || (listingRes.httpStatus != null ? `http_${listingRes.httpStatus}` : 'no_response'))], rowsSeen: 0 };
  }
  const listing = parseListing(listingRes.buffer.toString('utf8'), listingRes.finalUrl);
  if (!listing.ok) return { verdicts: [fail('evidence_extraction', listing.reason)], rowsSeen: 0 };

  const documentPath = new RegExp(entry.documentPathPattern || '^$');
  const isListingHit = !documentPath.test(new URL(url).pathname);
  let rows = listing.rows;
  if (!isListingHit) {
    // A document hit selects exactly the row that links it (document or addendum), never a guess.
    const target = verifier.comparableUrl(url);
    rows = rows.filter((r) => [...r.documents, ...r.addenda].some((l) => verifier.comparableUrl(l.url) === target));
    if (!rows.length) return { verdicts: [fail('evidence_extraction', 'document_not_in_current_listing')], rowsSeen: listing.rows.length };
  }
  const candidates = rows.filter((r) => CLEANING_HINT.test(r.description) || r.duplicate).slice(0, MAX_ROWS_VERIFIED);
  const verdicts = [];
  for (const row of candidates) verdicts.push({ bidId: row.bidId, ...(await verifyRow(row, ctx)) });
  if (!candidates.length) verdicts.push(fail('preliminary_screening', 'listing_no_cleaning_solicitations'));
  return { verdicts, rowsSeen: listing.rows.length };
}

module.exports = {
  READER_ID,
  ISSUER,
  parseListing,
  parseListingDeadline,
  documentBidIds,
  dueStatements,
  checkDocumentDeadline,
  extractPlace,
  verifyRow,
  verifyManchesterSolicitations,
};
