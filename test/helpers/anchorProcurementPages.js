'use strict';

/**
 * Official-solicitation page fixtures (SPEC-SCOUT-P0-PROCUREMENT-001). Production-shaped HTML:
 * site chrome, a bid-detail table of labelled rows, addenda and boilerplate. Dates are relative
 * so the fixtures never go stale.
 */

const MONTHS = ['January', 'February', 'March', 'April', 'May', 'June', 'July', 'August', 'September', 'October', 'November', 'December'];
function longDate(offsetDays) {
  const d = new Date(); d.setUTCDate(d.getUTCDate() + offsetDays);
  return `${MONTHS[d.getUTCMonth()]} ${d.getUTCDate()}, ${d.getUTCFullYear()}`;
}

function row(label, value) {
  return value == null ? '' : `<tr><th>${label}</th><td>${value}</td></tr>`;
}

// `fields` override defaults; a null value omits the row; arrays repeat the row.
function solicitationPage(site, fields = {}, { extra = '' } = {}) {
  const f = {
    title: 'Custodial Services for Municipal Buildings',
    id: 'RFP-2026-14',
    issuer: 'City of Manchester, Finance Department',
    status: 'Open',
    deadline: longDate(25),
    posted: longDate(-9),
    place: 'Manchester, NH',
    ...fields,
  };
  const rows = (label, value) => (Array.isArray(value) ? value.map(v => row(label, v)).join('') : row(label, value));
  return `<!doctype html><html lang="en"><head><title>${f.title} | ${site}</title>
<script>window.dataLayer=[];</script><style>.nav{display:none}</style></head><body>
<header><nav><ul><li>Home</li><li>Departments</li><li>Bids &amp; RFPs</li><li>Contact</li></ul></nav></header>
<main><h1>Bid Detail</h1>
<table>${rows('Title', f.title)}${rows('Solicitation Number', f.id)}${rows('Issuing Organization', f.issuer)}
${rows('Status', f.status)}${rows('Date Posted', f.posted)}${rows('Submission Deadline', f.deadline)}
${rows('Place of Performance', f.place)}</table>
<p>Vendors must register with the purchasing office. Questions are accepted in writing until three business days before the deadline.</p>
${extra}</main><footer><p>&copy; 2026 ${site}. All rights reserved.</p></footer></body></html>`;
}

// Test-only registry shaped like config/anchorProcurementAuthority entries (all 'verified'). Production
// entries are not used by tests; the shipped registry has no verified entry.
const TEST_ALLOWLIST = Object.freeze([
  { id: 't-das', tier: 1, kind: 'state', entity: 'NH DAS (test)', hosts: ['das.nh.gov'], pathPatterns: ['^/purchasing/bids/'], issuerPattern: null,
    verification: { status: 'verified', evidence: [] } },
  { id: 't-manchester', tier: 2, kind: 'municipal', entity: 'City of Manchester (test)', hosts: ['www.manchesternh.gov', 'manchesternh.gov'],
    pathPatterns: ['^/Bids/'], issuerPattern: 'manchester', verification: { status: 'verified', evidence: [] } },
  { id: 't-school', tier: 3, kind: 'school_district', entity: 'Manchester School District (test)', hosts: ['www.mansd.org'],
    pathPatterns: ['^/bids/'], issuerPattern: 'manchester', verification: { status: 'verified', evidence: [] } },
]);

module.exports = { longDate, solicitationPage, TEST_ALLOWLIST };
