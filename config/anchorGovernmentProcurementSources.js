'use strict';

// Documented public discovery queries (search-backed). No fabricated API endpoints.

const { SERVICE_CITIES } = require('./anchorTriggerEventTargeting');

const PROCUREMENT_QUERY_TEMPLATES = Object.freeze([
  {
    id: 'nh_state',
    label: 'New Hampshire state procurement',
    query: 'site:nh.gov (janitorial OR custodial OR "cleaning services") (RFP OR solicitation OR bid)',
  },
  {
    id: 'sam_local_pop',
    label: 'Federal SAM opportunities — NH place of performance',
    query: 'site:sam.gov (janitorial OR custodial) ("New Hampshire" OR NH) open',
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

module.exports = {
  PROCUREMENT_QUERY_TEMPLATES,
  MAX_QUERIES_PER_CYCLE,
  SEARCH_TIMEOUT_MS,
};