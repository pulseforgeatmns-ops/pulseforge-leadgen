'use strict';

/**
 * SPEC-SCOUT-P0-PROCUREMENT-001 — authoritative issuer domains for Anchor
 * procurement verification.
 *
 * This list is a PROPOSAL for operator approval. Until `approval.approved` is
 * set to true in a reviewed change, `getAuthorityAllowlist()` returns an empty
 * list and the verifier refuses every page (`authority_allowlist_not_approved`),
 * so nothing can reach `statusAuthority: 'verified'`. A host is never inferred
 * from a search result: it must appear here.
 *
 * `issuerPattern` (optional) is a case-insensitive pattern the page's labelled
 * issuing organization must match, so a page on a municipal domain cannot
 * assert a different organization as the buyer.
 */

const PROPOSED_AUTHORITIES = Object.freeze([
  { host: 'nh.gov', kind: 'state', note: 'State of New Hampshire agencies (subdomains included).', issuerPattern: null },
  { host: 'sam.gov', kind: 'federal', note: 'Federal opportunities. Pages are largely script-rendered; only statically served notices can verify.', issuerPattern: null },
  { host: 'manchesternh.gov', kind: 'municipal', note: 'City of Manchester.', issuerPattern: 'manchester' },
  { host: 'nashuanh.gov', kind: 'municipal', note: 'City of Nashua.', issuerPattern: 'nashua' },
  { host: 'mansd.org', kind: 'school_district', note: 'Manchester School District.', issuerPattern: 'manchester' },
]);

const APPROVAL = Object.freeze({
  approved: false,
  approvedBy: null,
  approvedAt: null,
});

// Initial per-cycle procurement query sub-cap. It lives INSIDE the shared eight
// Serp queries and the $2 cycle ceiling; it never adds to either.
const PROCUREMENT_SERP_SUBCAP = 2;

function getAuthorityAllowlist() {
  return APPROVAL.approved ? PROPOSED_AUTHORITIES : [];
}

function authorityStatus() {
  return {
    approved: APPROVAL.approved,
    approvedBy: APPROVAL.approvedBy,
    approvedAt: APPROVAL.approvedAt,
    proposedHosts: PROPOSED_AUTHORITIES.map((row) => row.host),
    subcap: PROCUREMENT_SERP_SUBCAP,
  };
}

module.exports = {
  PROPOSED_AUTHORITIES,
  PROCUREMENT_SERP_SUBCAP,
  getAuthorityAllowlist,
  authorityStatus,
};
