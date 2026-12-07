require('dotenv').config();

const axios = require('axios');
const { awaitProspeoSlot } = require('./utils/prospeoThrottle');
const { checkProspeoQuota, recordProspeoCall, trip429 } = require('./utils/prospeoBreaker');
const { PLACES_FEATURES } = require('./utils/placesCostAttribution');
const { v1SearchText, v1PlaceDetails } = require('./utils/placesApi');
const { withResearchProviderScope, hasResearchProviderScope, assertResearchProviderAllowed,
  rethrowResearchProviderControl } = require('./utils/anchorResearchProviderPause');

const GOOGLE_PLACES_ENDPOINT = 'https://places.googleapis.com/v1/places:searchText';
const GOOGLE_PLACE_DETAILS_ENDPOINT = 'https://places.googleapis.com/v1/places';
const APOLLO_CONTACTS_SEARCH_ENDPOINT = 'https://api.apollo.io/api/v1/contacts/search';
const PROSPEO_SEARCH_ENDPOINT = 'https://api.prospeo.io/search-person';
const DEFAULT_TITLES = ['owner'];

function envStatus() {
  return {
    GOOGLE_PLACES_KEY: Boolean(process.env.GOOGLE_PLACES_KEY),
    APOLLO_API_KEY: {
      present: Boolean(process.env.APOLLO_API_KEY),
      length: process.env.APOLLO_API_KEY ? process.env.APOLLO_API_KEY.length : 0,
    },
    PROSPEO_API_KEY: Boolean(process.env.PROSPEO_API_KEY),
    PROSPEO_ENABLED: process.env.PROSPEO_ENABLED === 'true',
  };
}

function logVerbose(enabled, label, value) {
  if (!enabled) return;
  console.log(`[phoneEnrich] ${label}:`, JSON.stringify(value, null, 2));
}

function baseNotes(notes) {
  return String(notes || '').split('\n\n--- setter notes ---\n')[0].trim();
}

function leadName(lead) {
  return lead.business_name ||
    baseNotes(lead.notes).split('—')[0].trim() ||
    `${lead.first_name || ''} ${lead.last_name || ''}`.trim() ||
    lead.email ||
    'Unknown Lead';
}

function leadWebsite(lead) {
  return lead.website || ((baseNotes(lead.notes) || '').split('—')[1] || '').trim();
}

function normalizeDomain(value) {
  const raw = String(value || '').trim();
  if (!raw) return '';
  try {
    return new URL(raw.startsWith('http') ? raw : `https://${raw}`).hostname.replace(/^www\./, '');
  } catch (err) {
    return raw.replace(/^https?:\/\//, '').replace(/^www\./, '').split('/')[0];
  }
}

function queryFor(lead) {
  const city = lead.city || 'Manchester NH';
  return [leadName(lead), city].filter(Boolean).join(' ');
}

function pickGooglePhone(place) {
  return place?.nationalPhoneNumber || place?.internationalPhoneNumber || null;
}

function pickApolloPhone(contact) {
  return contact?.phone ||
    contact?.sanitized_phone ||
    contact?.direct_phone ||
    contact?.mobile_phone ||
    contact?.organization?.phone ||
    contact?.account?.phone ||
    contact?.phone_numbers?.find(Boolean)?.raw_number ||
    contact?.phone_numbers?.find(Boolean)?.sanitized_number ||
    null;
}

function pickProspeoPhone(data) {
  const person = data?.person || {};
  const company = data?.company || {};
  return person.mobile?.mobile_international ||
    person.mobile?.mobile_national ||
    person.mobile?.mobile ||
    company.phone_hq?.phone_hq_international ||
    company.phone_hq?.phone_hq_national ||
    company.phone_hq?.phone_hq ||
    null;
}

function responsePayload(err) {
  return err.response?.data || { message: err.message };
}

async function googlePlacesAttempt(lead, options) {
  const verbose = Boolean(options.verbose);
  const key = process.env.GOOGLE_PLACES_KEY;
  if (!key) return { source: 'google_places', phone: null, skipped: 'missing_google_places_key' };

  const query = queryFor(lead);
  const searchRes = await v1SearchText({
    body: {
      textQuery: query,
      maxResultCount: 3,
    },
    fieldMask:
      'places.displayName,places.websiteUri,places.nationalPhoneNumber,places.internationalPhoneNumber,places.formattedAddress,places.id',
    apiKey: key,
    record: {
      caller: 'phoneEnrich.js',
      feature: PLACES_FEATURES.CANDIDATE_REFRESH,
    },
  });

  logVerbose(verbose, 'Google Places text search raw response', searchRes.data);
  const places = searchRes.data?.places || [];
  logVerbose(verbose, 'Google Places text search result count', { query, count: places.length });

  if (!places.length) return { source: 'google_places', phone: null, raw: searchRes.data };

  const directPhone = pickGooglePhone(places[0]);
  if (directPhone) return { source: 'google_places', phone: directPhone, raw: searchRes.data };

  const placeId = places[0].id;
  if (!placeId) return { source: 'google_places', phone: null, raw: searchRes.data };

  const detailsRes = await v1PlaceDetails({
    placeId,
    fieldMask:
      'displayName,websiteUri,nationalPhoneNumber,internationalPhoneNumber,formattedAddress,id',
    apiKey: key,
    record: {
      caller: 'phoneEnrich.js',
      feature: PLACES_FEATURES.CANDIDATE_REFRESH,
    },
  });
  logVerbose(verbose, 'Google Places details raw response', detailsRes.data);
  return { source: 'google_places', phone: pickGooglePhone(detailsRes.data), raw: detailsRes.data };
}

async function apolloAttempt(lead, options) {
  const verbose = Boolean(options.verbose);
  const key = process.env.APOLLO_API_KEY;
  logVerbose(verbose, 'Apollo env check', envStatus().APOLLO_API_KEY);
  logVerbose(verbose, 'Apollo endpoint', { endpoint: APOLLO_CONTACTS_SEARCH_ENDPOINT });
  if (!key) return { source: 'apollo', phone: null, skipped: 'missing_apollo_key' };

  const domain = normalizeDomain(leadWebsite(lead));
  const payload = {
    page: 1,
    per_page: 5,
    person_titles: DEFAULT_TITLES,
    q_keywords: leadName(lead),
    ...(domain ? { q_organization_domains: domain } : {}),
  };

  assertResearchProviderAllowed('apollo');
  const res = await axios.post(APOLLO_CONTACTS_SEARCH_ENDPOINT, payload, {
    headers: {
      'Content-Type': 'application/json',
      'Cache-Control': 'no-cache',
      'X-Api-Key': key,
    },
    timeout: 30000,
  });

  logVerbose(verbose, 'Apollo contacts search raw response', res.data);
  const contacts = res.data?.contacts || [];
  for (const contact of contacts) {
    const phone = pickApolloPhone(contact);
    if (phone) return { source: 'apollo', phone, raw: res.data };
  }
  return { source: 'apollo', phone: null, raw: res.data };
}

async function prospeoAttempt(lead, options) {
  const verbose = Boolean(options.verbose);
  const key = process.env.PROSPEO_API_KEY;
  if (process.env.PROSPEO_ENABLED !== 'true') return { source: 'prospeo', phone: null, skipped: 'prospeo_disabled' };
  if (!key) return { source: 'prospeo', phone: null, skipped: 'missing_prospeo_key' };

  const domain = normalizeDomain(leadWebsite(lead));
  if (!domain) return { source: 'prospeo', phone: null, skipped: 'missing_domain' };

  const quota = await checkProspeoQuota();
  if (!quota.ok) {
    return { source: 'prospeo', phone: null, skipped: quota.reason };
  }

  await awaitProspeoSlot();
  assertResearchProviderAllowed('prospeo');
  require('./services/anchorTriggerEventResearchBudget').assertContactEnrichmentProviderAllowed('prospeo');
  await recordProspeoCall();

  let res;
  try {
    assertResearchProviderAllowed('prospeo');
    require('./services/anchorTriggerEventResearchBudget').assertContactEnrichmentProviderAllowed('prospeo');
    res = await axios.post(PROSPEO_SEARCH_ENDPOINT, {
      page: 1,
      filters: {
        company: {
          websites: { include: [domain] },
        },
        person_job_title: {
          include: DEFAULT_TITLES,
        },
      },
    }, {
      headers: {
        'Content-Type': 'application/json',
        'X-KEY': key,
      },
      timeout: 30000,
    });
  } catch (err) {
    rethrowResearchProviderControl(err);
    if (err.response?.status === 429) {
      trip429();
      return { source: 'prospeo', phone: null, skipped: 'rate_limited' };
    }
    throw err;
  }

  logVerbose(verbose, 'Prospeo search-person raw response', res.data);
  const results = res.data?.results || [];
  for (const result of results) {
    const phone = pickProspeoPhone(result);
    if (phone) return { source: 'prospeo', phone, raw: res.data };
  }
  return { source: 'prospeo', phone: null, raw: res.data };
}

async function safeAttempt(name, fn, lead, options) {
  try {
    assertResearchProviderAllowed(name);
    const result = await fn(lead, options);
    logVerbose(options.verbose, `${name} normalized result`, result);
    return result;
  } catch (err) {
    rethrowResearchProviderControl(err);
    const payload = responsePayload(err);
    logVerbose(options.verbose, `${name} raw error response`, payload);
    return { source: name, phone: null, error: payload };
  }
}

async function enrichPhoneWaterfall(lead, options = {}) {
  // Database row identity is trusted by the setter route; Places attribution is not.
  const tenants = [lead.client_id, options.client_id, options.clientId, options.tenantId]
    .filter(value => value != null);
  if (!tenants.length && hasResearchProviderScope()) {
    assertResearchProviderAllowed('phone_enrichment');
    return enrichPhoneWaterfallScoped(lead, options);
  }
  if (!tenants.length) tenants.push(undefined);
  const run = tenants.reduceRight((next, tenant) => () => withResearchProviderScope(tenant, next),
    () => enrichPhoneWaterfallScoped(lead, options));
  return run();
}

async function enrichPhoneWaterfallScoped(lead, options) {
  const verbose = Boolean(options.verbose);
  const continueAfterFound = Boolean(options.continueAfterFound || verbose);
  let firstHit = null;
  logVerbose(verbose, 'Env status', envStatus());
  logVerbose(verbose, 'Lead input', {
    id: lead.id,
    name: leadName(lead),
    query: queryFor(lead),
    website: leadWebsite(lead),
    normalized_domain: normalizeDomain(leadWebsite(lead)),
  });

  const chain = [];
  for (const [name, fn] of [
    ['google_places', googlePlacesAttempt],
    ['apollo', apolloAttempt],
    ['prospeo', prospeoAttempt],
  ]) {
    const result = await safeAttempt(name, fn, lead, { verbose });
    chain.push(result);
    if (result.phone) {
      firstHit ||= { phone: result.phone, source: result.source };
      if (!continueAfterFound) return { ...firstHit, chain };
    }
  }
  return { phone: firstHit?.phone || null, source: firstHit?.source || null, chain };
}

async function runCli() {
  const args = process.argv.slice(2);
  const queryArgs = [];
  let client_id;
  const tenantIds = [];
  // --client_id is required while paused; positional business text is not scope.
  for (let index = 0; index < args.length; index++) {
    if (args[index].startsWith('--client_id=')) {
      client_id = args[index].slice('--client_id='.length);
      tenantIds.push(client_id);
    } else if (args[index] === '--client_id') {
      client_id = args[++index] ?? '';
      tenantIds.push(client_id);
    }
    else queryArgs.push(args[index]);
  }
  const query = queryArgs.join(' ') || 'All Clean Cleaners LLC Manchester NH';
  const lead = {
    client_id,
    business_name: query.replace(/\s+Manchester\s+NH$/i, ''),
    city: 'Manchester NH',
    notes: `${query.replace(/\s+Manchester\s+NH$/i, '')} — allcleancleaners.com`,
  };
  const run = tenantIds.reduceRight((next, tenant) => () => withResearchProviderScope(tenant, next),
    () => enrichPhoneWaterfall(lead, { verbose: true, continueAfterFound: true }));
  const result = await run();
  console.log('[phoneEnrich] Final result:', JSON.stringify(result, null, 2));
}

if (require.main === module) {
  runCli().catch(err => {
    console.error(err);
    process.exit(1);
  });
}

module.exports = {
  APOLLO_CONTACTS_SEARCH_ENDPOINT,
  enrichPhoneWaterfall,
  envStatus,
};
