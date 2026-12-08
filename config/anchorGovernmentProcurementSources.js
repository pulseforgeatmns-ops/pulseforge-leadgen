'use strict';

// Documented public discovery queries (search-backed). No fabricated API endpoints.

const { SERVICE_CITIES } = require('./anchorTriggerEventTargeting');

const PROCUREMENT_QUERY_TEMPLATES = Object.freeze([
  {
    id: 'nh_state',
    label: 'New Hampshire state procurement',
    query: 'site:nh.gov (janitorial OR custodial OR "cleaning services") (RFP OR solicitation OR bid)',
  },
  ...SERVICE_CITIES.map(city => ({
    id: `municipal_${city.toLowerCase().replace(/\s+/g, '_')}`,
    label: `${city} municipal procurement`,
    query: `"${city}" "New Hampshire" (janitorial OR custodial OR cleaning) (RFP OR bid OR solicitation)`,
  })),
  {
    id: 'school_districts',
    label: 'NH public school custodial solicitations',
    query: '"school district" "New Hampshire" (custodial OR janitorial) (RFP OR bid)',
  },
]);

// Initial procurement sub-cap: inside the shared eight Serp queries, never in addition.
const MAX_QUERIES_PER_CYCLE = require('./anchorProcurementAuthority').PROCUREMENT_SERP_SUBCAP;
const SEARCH_TIMEOUT_MS = 12_000;

// Registry-derived queries, in the approved priority: 1 NH state, 2 municipal, 3 school districts /
// institutional. Each is restricted to the verified issuer hosts of its tier, so results can only come
// from approved issuers; a tier with no verified host produces no query (and spends nothing).
const TIER_LABELS = Object.freeze({ 1: 'nh_state', 2: 'municipal', 3: 'school_district' });
function buildProcurementTemplates(allowlist = []) {
  const out = [];
  for (const tier of [1, 2, 3]) {
    const hosts = [...new Set(allowlist.filter((row) => row.tier === tier).flatMap((row) => row.hosts || []))];
    if (!hosts.length) continue;
    out.push({
      id: `tier${tier}_${TIER_LABELS[tier]}`,
      label: `Verified ${TIER_LABELS[tier].replace('_', ' ')} issuers`,
      tier,
      query: `(${hosts.map((h) => `site:${h}`).join(' OR ')}) (janitorial OR custodial) (RFP OR bid OR solicitation)`,
    });
  }
  return out;
}

module.exports = {
  buildProcurementTemplates,
  PROCUREMENT_QUERY_TEMPLATES,
  MAX_QUERIES_PER_CYCLE,
  SEARCH_TIMEOUT_MS,
};