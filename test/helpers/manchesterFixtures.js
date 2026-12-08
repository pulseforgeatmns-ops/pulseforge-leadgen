'use strict';

/**
 * SPEC-SCOUT-P0-PROCUREMENT-MANCHESTER-001 fixtures. The listing markup mirrors the captured official
 * page (test/fixtures/manchester/bid-listing-captured.html); solicitation PDFs mirror the captured
 * Manchester bid-invitation layout (letterhead, BID INVITATION, "Bid #", prevailing-time due date).
 * PDFs are real text-layer PDFs (Helvetica, no embedded fonts) so the production extractor reads them.
 */

const MONTHS = ['January', 'February', 'March', 'April', 'May', 'June', 'July', 'August', 'September', 'October', 'November', 'December'];
const HOST = 'https://www.manchesternh.gov';
const LISTING_URL = `${HOST}/Departments/Purchasing/Bid-Opportunities-and-Results`;
const DOC_PREFIX = `${HOST}/Portals/2/Departments/purchasing/`;
const docUrl = (name) => `${DOC_PREFIX}${encodeURIComponent(name).replace(/%2F/g, '/')}`;

function dayOffset(days, from = new Date()) {
  const d = new Date(from); d.setUTCDate(d.getUTCDate() + days);
  return { y: d.getUTCFullYear(), m: d.getUTCMonth() + 1, d: d.getUTCDate() };
}
const slash = ({ y, m, d }) => `${m}/${d}/${y}`;
const ordinal = (n) => `${n}${[, 'st', 'nd', 'rd'][(n % 100 >> 3) ^ 1 && n % 10] || 'th'}`;

const esc = (s) => String(s).replace(/\\/g, '\\\\').replace(/\(/g, '\\(').replace(/\)/g, '\\)');

/** A valid one-or-more-page text PDF. `pages` is an array of line arrays. */
function wrapLine(line, width = 88) {
  const words = String(line).split(' ');
  const out = [];
  let cur = '';
  for (const w of words) {
    if ((cur + ' ' + w).trim().length > width) { out.push(cur); cur = w; } else cur = (cur + ' ' + w).trim();
  }
  out.push(cur);
  return out;
}

function makePdf(rawPages, { textLayer = true } = {}) {
  const pages = rawPages.map((lines) => lines.flatMap((l) => wrapLine(l)));
  const objects = [];
  const add = (body) => { objects.push(body); return objects.length; };
  const fontId = add('<< /Type /Font /Subtype /Type1 /BaseFont /Helvetica >>');
  const pageIds = [];
  const pagesId = objects.length + 1 + pages.length * 2; // reserved: filled after page objects
  for (const lines of pages) {
    const stream = textLayer
      ? `BT /F1 11 Tf 14 TL 50 740 Td ${lines.map((l) => `(${esc(l)}) Tj T*`).join(' ')} ET`
      : '0.8 g 50 50 400 600 re f'; // image-only stand-in: no text operators
    const contentId = add(`<< /Length ${Buffer.byteLength(stream)} >>\nstream\n${stream}\nendstream`);
    const pageId = add(`<< /Type /Page /Parent ${pagesId} 0 R /MediaBox [0 0 612 792] /Contents ${contentId} 0 R /Resources << /Font << /F1 ${fontId} 0 R >> >> >>`);
    pageIds.push(pageId);
  }
  const realPagesId = add(`<< /Type /Pages /Kids [${pageIds.map((i) => `${i} 0 R`).join(' ')}] /Count ${pageIds.length} >>`);
  if (realPagesId !== pagesId) throw new Error('pdf fixture object numbering');
  const catalogId = add(`<< /Type /Catalog /Pages ${pagesId} 0 R >>`);
  let out = '%PDF-1.4\n';
  const offsets = [];
  objects.forEach((body, i) => { offsets.push(out.length); out += `${i + 1} 0 obj\n${body}\nendobj\n`; });
  const xref = out.length;
  out += `xref\n0 ${objects.length + 1}\n0000000000 65535 f \n${offsets.map((o) => `${String(o).padStart(10, '0')} 00000 n \n`).join('')}`;
  out += `trailer\n<< /Size ${objects.length + 1} /Root ${catalogId} 0 R >>\nstartxref\n${xref}\n%%EOF\n`;
  return Buffer.from(out, 'latin1');
}

/**
 * A Manchester bid invitation. `id` appears as "Bid #". `due` {y,m,d}; `time` e.g. '2:30 PM'.
 * `place` is an explicit statement line (null omits it); `title` the solicitation title line.
 */
function bidInvitation({
  id, title = 'JANITORIAL AND CUSTODIAL SERVICES FOR MUNICIPAL BUILDINGS', due, time = '2:30 PM',
  place = 'Place of Performance: municipal buildings, Manchester, NH', issuer = 'CITY OF MANCHESTER',
  closure = null, idLabel = 'Bid #:', extra = [],
}) {
  const lines = [
    issuer, 'Department of Public Works', 'Purchasing Division', '475 Valley Street, Manchester NH 03103', '(603) 624-6444', '',
    'BID INVITATION', '',
    `Sealed bids will be received at the Department of Public Works, 475 Valley Street, Manchester,`,
    `New Hampshire, before or at ${time} prevailing time of the ${ordinal(due.d)} day of ${MONTHS[due.m - 1]}, ${due.y} for the`,
    'following items:', '', title, `${idLabel} ${id}`, '',
    ...(place ? [place, ''] : []),
    'Questions regarding this request should be directed to Purchasing via email at Purchasing@manchesternh.gov.',
    'The Public Works Director reserves the right to waive any irregularities, reject any or all bids, cancel this solicitation,',
    'and to accept the bid that appears to be in the best interest of the City. The contract will be awarded to the lowest responsible bidder.',
    ...(closure ? ['', closure] : []), ...extra,
  ];
  return makePdf([lines]);
}

function addendum({ id, due = null, time = '2:30 PM', body = 'This addendum clarifies the scope of services.', closure = null, withId = true }) {
  const lines = ['CITY OF MANCHESTER', 'Purchasing Division', 'ADDENDUM NO. 1', ...(withId ? [`Bid #: ${id}`] : []), '', body,
    ...(due ? [`The bid due date is ${MONTHS[due.m - 1]} ${due.d}, ${due.y} by ${time}.`] : []), ...(closure ? ['', closure] : [])];
  return makePdf([lines]);
}

/** Listing HTML in the captured structure. */
function listingHtml(rows, { heading = 'Bids - Current Opportunities', caption = 'Bid/RFP Information', headers = null } = {}) {
  const head = headers || ['Bid#', 'Description', 'Download PDF', 'Bid Opening', 'Addenda', '&nbsp;Results'];
  const body = rows.map((r) => `  <tr>
   <td>${r.id}</td>
   <td>
   <p>${r.description}</p>
   <p>Questions: purchasing@manchesternh.gov</p>
   </td>
   <td>${r.doc ? `<p><a href="/Portals/2/Departments/purchasing/${r.doc}">RFB</a></p>` : ''}</td>
   <td>
   <p>${r.deadline}</p>
   </td>
   <td style="text-align: center;">${(r.addenda || []).map((a, i) => `<p><a href="/Portals/2/Departments/purchasing/${a}?ver=2026-11-17-140257-203">Addendum ${i + 1}</a></p>`).join('')}</td>
   <td>${r.results || '&nbsp;'}</td>
  </tr>`).join('\n');
  return `<!DOCTYPE html><html><head><title>Bid Opportunities and Results</title></head><body>
<div id="dnn_ContentPane"><div class="MHIContainer"><div class="ContainerHeader"><h1><span class="Head">${heading}</span></h1></div>
<div class="ContainerContent"><div class="Normal"><p>Note: If a vendor downloads a Bid/RFP from this website, it is the vendor's responsibility to periodically check for addenda.</p>
<table border="1" cellpadding="5" cellspacing="1"><caption>${caption}</caption><tbody>
  <tr>${head.map((h) => `<td>${h}</td>`).join('')}</tr>
${body}
</tbody></table></div></div></div></div></body></html>`;
}

/** A fetchOnce(url) over an in-memory map: url -> { body, contentType } | { redirectTo } | { status }. */
function fakeSite(map, log = []) {
  return async (url) => {
    log.push(url);
    const entry = map.get(url);
    if (!entry) return { status: 404, body: Buffer.alloc(0), contentType: 'text/html' };
    if (entry.redirectTo) return { status: 301, location: entry.redirectTo, body: Buffer.alloc(0), contentType: '' };
    if (entry.status) return { status: entry.status, body: Buffer.alloc(0), contentType: '' };
    return { status: 200, body: Buffer.isBuffer(entry.body) ? entry.body : Buffer.from(entry.body), contentType: entry.contentType };
  };
}

/** The shipped Manchester registry entry, marked verified (TEST ONLY; production stays unapproved). */
function manchesterAllowlist() {
  const { AUTHORITIES } = require('../../config/anchorProcurementAuthority');
  const entry = AUTHORITIES.find((a) => a.id === 'manchester-nh');
  return [{ ...entry, verification: { status: 'verified', evidence: [] } }];
}

module.exports = {
  HOST, LISTING_URL, DOC_PREFIX, docUrl, dayOffset, slash, makePdf, bidInvitation, addendum, listingHtml, fakeSite, manchesterAllowlist,
};
