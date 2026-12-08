'use strict';

/**
 * SPEC-SCOUT-P0-PROCUREMENT-001 — authoritative issuer registry for Anchor procurement.
 *
 * A host can verify a solicitation only if ALL hold:
 *   - the operator has approved the registry (`APPROVAL.approved`, set in a reviewed change);
 *   - the entry's `verification.status` is 'verified' (issuer ownership, canonical host and the
 *     procurement URL pattern each confirmed from the issuer's own site AND an independent source);
 *   - the URL's host is one of the entry's exact `hosts` and its path matches a `pathPatterns` entry.
 *
 * Exact hostnames only: no wildcard, no parent domain, and no third-party bidding or hosting
 * platform (BidNet, BidExpress, OpenGov, CivicPlus-hosted shared domains, ConstructConnect, ...).
 * An issuer that posts only on such a platform is listed under PENDING_ENTITIES, not approved.
 *
 * Status vocabulary:
 *   verified              both sources confirmed -> eligible once approved
 *   search_corroborated   one search-engine observation of the issuer's own host; NOT eligible
 *   unverified            candidate host not confirmed; NOT eligible
 *
 * Tiers (query priority, lowest first): 1 NH state, 2 municipal, 3 school district / institutional.
 */

const T = Object.freeze({ STATE: 1, MUNICIPAL: 2, SCHOOL: 3 });

// Procurement URL shapes only (never the site root or news/agenda areas).
const PATHS = Object.freeze({
  manchester: ['^/Departments/Purchasing/', '^/Portals/2/Departments/purchasing/[^/]+\\.pdf$'],
  londonderry: ['^/(?:[a-z0-9-]+/)*bids(?:/|\\.aspx|$)'],
  goffstown: ['^/[Bb]ids\\.aspx$'],
});

const AUTHORITIES = Object.freeze([
  // ---- Tier 1: State of New Hampshire (Department of Administrative Services) ----
  { id: 'nh-das-purchasing', tier: T.STATE, kind: 'state', entity: 'NH Department of Administrative Services, Bureau of Purchase and Property',
    hosts: ['das.nh.gov'], pathPatterns: ['^/purchasing/'], issuerPattern: null,
    verification: { status: 'unverified', evidence: ['Search results name DAS Bureau of Purchase and Property as the state bid authority; das.nh.gov was not fetched (egress blocked in the verification session).'] } },
  { id: 'nh-das-bids', tier: T.STATE, kind: 'state', entity: 'NH Department of Administrative Services (bids and contracts application)',
    hosts: ['apps.das.nh.gov'], pathPatterns: ['^/bidscontracts/'], issuerPattern: null,
    verification: { status: 'unverified', evidence: ['Host named by the state purchasing site per DAS documentation; not fetched.'] } },

  // ---- Tier 2: municipalities ----
  { id: 'manchester-nh', tier: T.MUNICIPAL, kind: 'municipal', entity: 'City of Manchester, NH (Purchasing Division)',
    hosts: ['www.manchesternh.gov', 'manchesternh.gov'], pathPatterns: PATHS.manchester, issuerPattern: 'manchester',
    // Manchester publishes no per-bid page: one HTML listing table + PDF solicitation documents.
    reader: 'manchester_bid_table',
    listingPath: '/Departments/Purchasing/Bid-Opportunities-and-Results',
    documentPathPattern: '^/Portals/2/Departments/purchasing/[^/]+\\.pdf$',
    verification: { status: 'search_corroborated', evidence: [
      'Search result: www.manchesternh.gov/Departments/Purchasing/Bid-Opportunities-and-Results, Purchasing Division, 475 Valley Street, Manchester NH 03103. Single source; page not fetched.',
      'Dec 2026 read-only retrieval (SPEC-SCOUT-P0-PROCUREMENT-MANCHESTER-001): the listing returns 200 server-rendered HTML ("Bids - Current Opportunities", table Bid/RFP Information); solicitation documents are text-layer PDFs under /Portals/2/Departments/purchasing/. Ownership corroborated by independent search results for the same Purchasing Division address and phone. Not approved.',
    ] } },
  { id: 'londonderry-nh', tier: T.MUNICIPAL, kind: 'municipal', entity: 'Town of Londonderry, NH',
    hosts: ['www.londonderrynh.gov', 'londonderrynh.gov'], pathPatterns: PATHS.londonderry, issuerPattern: 'londonderry',
    verification: { status: 'search_corroborated', evidence: ['Search results: londonderrynh.gov/bids.aspx and /<department>/bids/<slug> pages; finance dept 268B Mammoth Road. Single source; not fetched.'] } },
  { id: 'goffstown-nh', tier: T.MUNICIPAL, kind: 'municipal', entity: 'Town of Goffstown, NH',
    hosts: ['www.goffstownnh.gov', 'goffstownnh.gov'], pathPatterns: PATHS.goffstown, issuerPattern: 'goffstown',
    verification: { status: 'search_corroborated', evidence: ['Search results: www.goffstownnh.gov/Bids.aspx (Town Hall, 16 Main Street, Goffstown NH 03045). Single source; not fetched.'] } },
  { id: 'merrimack-nh', tier: T.MUNICIPAL, kind: 'municipal', entity: 'Town of Merrimack, NH',
    hosts: ['www.merrimacknh.gov', 'merrimacknh.gov'], pathPatterns: [], issuerPattern: 'merrimack',
    verification: { status: 'unverified', evidence: ['Search results show bid PDFs under /sites/g/files/vyhlif3456/f/pages/ (a shared CivicPlus file path); no HTML solicitation page pattern confirmed.'] } },
  { id: 'auburn-nh', tier: T.MUNICIPAL, kind: 'municipal', entity: 'Town of Auburn, NH',
    hosts: ['www.auburnnh.us', 'auburnnh.us'], pathPatterns: [], issuerPattern: 'auburn',
    verification: { status: 'unverified', evidence: ['Search results identify auburnnh.us (note .us, not .gov) with RFP PDFs under /sites/g/files/vyhlif2751/; no HTML solicitation page pattern confirmed.'] } },
  { id: 'hooksett-nh', tier: T.MUNICIPAL, kind: 'municipal', entity: 'Town of Hooksett, NH',
    hosts: ['www.hooksett.org', 'hooksett.org'], pathPatterns: [], issuerPattern: 'hooksett',
    verification: { status: 'unverified', evidence: ['Town bid documents cite www.hooksett.org; current canonical host and bids page not confirmed (older bids are archived on cmsarchive.civicplus.com, a third-party host that is NOT approved).'] } },
]);

// Eight service municipalities and their districts that have no confirmed canonical host / page
// pattern yet. Nothing here can verify; each needs the stated check before an entry is added.
const PENDING_ENTITIES = Object.freeze([
  { entity: 'Town of Bedford, NH', tier: T.MUNICIPAL, needs: 'Official host not confirmed (search surfaced only aggregators and nhmunicipal.org).' },
  { entity: 'City of Nashua, NH', tier: T.MUNICIPAL, needs: 'Official host not confirmed; bids are listed on bidexpress.com, a third-party platform that is not approved.' },
  { entity: 'Manchester School District', tier: T.SCHOOL, needs: 'Host and bids page not confirmed (mansd.org is a candidate only).' },
  { entity: 'Bedford School District (SAU 25)', tier: T.SCHOOL, needs: 'Host and SAU membership not confirmed.' },
  { entity: 'Londonderry School District (SAU 12)', tier: T.SCHOOL, needs: 'Host and SAU membership not confirmed.' },
  { entity: 'Hooksett and Auburn School Districts (SAU 15)', tier: T.SCHOOL, needs: 'Host and SAU membership not confirmed; Auburn School District bids seen only on aggregators.' },
  { entity: 'Goffstown School District (SAU 19)', tier: T.SCHOOL, needs: 'Host and SAU membership not confirmed.' },
  { entity: 'Nashua School District', tier: T.SCHOOL, needs: 'Host and bids page not confirmed.' },
  { entity: 'Merrimack School District (SAU 26)', tier: T.SCHOOL, needs: 'Host and SAU membership not confirmed.' },
]);

// Deferred by operator decision: not part of the initial activation.
const DEFERRED_HOSTS = Object.freeze(['sam.gov']);

const APPROVAL = Object.freeze({ approved: false, approvedBy: null, approvedAt: null });

// Initial per-cycle procurement query sub-cap (approved). Inside the shared eight Serp queries and
// the $2 cycle ceiling; it never adds to either.
const PROCUREMENT_SERP_SUBCAP = 2;

function getAuthorityAllowlist() {
  return APPROVAL.approved ? AUTHORITIES.filter((row) => row.verification.status === 'verified') : [];
}

function authorityStatus() {
  const byStatus = {};
  for (const row of AUTHORITIES) byStatus[row.verification.status] = (byStatus[row.verification.status] || 0) + 1;
  return {
    approved: APPROVAL.approved,
    approvedBy: APPROVAL.approvedBy,
    approvedAt: APPROVAL.approvedAt,
    entries: AUTHORITIES.length,
    byStatus,
    verifiedHosts: AUTHORITIES.filter((r) => r.verification.status === 'verified').flatMap((r) => r.hosts),
    pendingEntities: PENDING_ENTITIES.length,
    deferredHosts: DEFERRED_HOSTS,
    subcap: PROCUREMENT_SERP_SUBCAP,
  };
}

module.exports = {
  TIERS: T, AUTHORITIES, PENDING_ENTITIES, DEFERRED_HOSTS, PROCUREMENT_SERP_SUBCAP,
  getAuthorityAllowlist, authorityStatus,
};
