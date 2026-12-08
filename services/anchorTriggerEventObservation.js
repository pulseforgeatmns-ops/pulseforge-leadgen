'use strict';

const { SERVICE_CITIES, TRIGGER_CATEGORIES: C } = require('../config/anchorTriggerEventTargeting');
const { buildIdentityKey } = require('../packages/scout/identity/BusinessIdentity');
const { extractDatesFromText, classifyFreshness } = require('./anchorTriggerEventSourcePage');

// Parse attributable event statements. Discovery terms alone never establish
// an event: the source must link the actor, action, facility, and date.
const actions = {
  [C.opening_or_expansion]: /^(?<buyer>.+?) (?:opened|expanded|will open) (?<event>.+)$/i,
  [C.regulatory_or_compliance]: /^(?<buyer>.+?) (?:was cited for|was ordered to correct) (?<event>.+)$/i,
  [C.construction_turnover_or_occupancy]: /^(?<buyer>.+?) (?:completed|will complete|took occupancy of) (?<event>.+)$/i,
  [C.hiring_shortage]: /^(?<buyer>.+?) (?:reported|has) (?<event>unfilled custodial (?:positions|vacancies).+)$/i,
  [C.active_purchasing_or_renewal]: /^(?<buyer>.+?) (?:is accepting bids for|invites bids for) (?<event>.+)$/i,
};

const locationPattern = new RegExp(`\\b(?:in|at)\\s+(${SERVICE_CITIES.join('|')}),?\\s+(NH|New Hampshire)(?=\\b)`, 'gi');
const facility = /^(?:its |a |the )?(?:new |existing )?(?:warehouse|factory|manufacturing plant|medical center|school|commercial office|dealership|distribution center|data center|high-performance computing facility)\b/i;
const scope = {
  [C.opening_or_expansion]: facility,
  [C.construction_turnover_or_occupancy]: facility,
  [C.regulatory_or_compliance]: /^(?:facility sanitation violations|unsanitary conditions|sanitation remediation)\b/i,
  [C.hiring_shortage]: /^unfilled custodial (?:positions|vacancies)\b/i,
  [C.active_purchasing_or_renewal]: /^(?:a |the )?(?:janitorial services|custodial services|commercial cleaning services|post-construction cleaning services)\b/i,
};

function canonicalBuyerKey(name) {
  const normalized = String(name || '').normalize('NFKC').trim().toLowerCase()
    .replace(/[^\p{L}\p{N}\s]/gu, ' ')
    .replace(/\s+(?:incorporated|inc|llc|corporation|corp|ltd)\s*$/, '')
    .replace(/\s+/g, ' ').trim();
  return normalized ? buildIdentityKey([{ type: 'name', value: normalized }]) : null;
}

function exactServiceLocation(value, cities = SERVICE_CITIES) {
  return SERVICE_CITIES.find(city => cities.some(approved => approved.toLowerCase() === city.toLowerCase())
    && [`${city}, NH`, `${city}, New Hampshire`].some(location => (
      location.toLowerCase() === String(value || '').trim().toLowerCase()
    ))) || null;
}

// Sentence boundary: terminal punctuation followed by a capitalised start.
// Corporate and street abbreviations ("Granite Distribution Inc. opened ...",
// "100 Commerce Dr. in Nashua") are not boundaries.
const ABBREVIATION_BEFORE_PERIOD = /(?<!\b(?:Inc|Corp|Co|Ltd|LLC|LLP|St|Dr|Rd|Ave|Blvd|Mt|Ste|No|Jr|Sr|Jan|Feb|Mar|Apr|Jun|Jul|Aug|Sep|Sept|Oct|Nov|Dec)\.)/;
const SENTENCE_BOUNDARY = new RegExp(`${ABBREVIATION_BEFORE_PERIOD.source}(?<=[.!?])\\s+(?=[\\p{Lu}"“(])`, 'u');

const DATELINE = /^\p{Lu}[\p{Lu}.,' ]{2,40}\s+[—–]\s+/u;

// A street address may separate the facility from its municipality
// ("a new warehouse at 100 Commerce Dr. in Nashua, NH"). It adds no authority:
// the facility, single in-territory municipality, buyer and date are still required.
const FACILITY_STREET_ADDRESS = /^\s*(?:at|on)\s+\d{1,6}\s+[\p{L}\p{N} .,'#-]{2,60}$/u;

// Why a page yielded no attributable event, ordered by how far the statement
// progressed. The furthest stage reached by any statement is the reported reason.
const EXTRACTION_STAGES = Object.freeze([
  'no_event_statement',
  'facility_or_scope_unsupported',
  'buyer_not_named',
  'no_service_territory_location',
  'multiple_locations',
  'date_not_attached_to_event',
  'event_date_missing',
  'event_date_ambiguous',
  'event_date_stale',
  'event_date_not_current',
]);

function diagnoseTriggerEvent(pageText, category, freshnessOptions = {}) {
  let furthest = 0;
  const reached = (reason) => { furthest = Math.max(furthest, EXTRACTION_STAGES.indexOf(reason)); };
  for (const raw of String(pageText || '').split(/\n+/).flatMap(line => line.split(SENTENCE_BOUNDARY))) {
    // A press-release dateline ("NASHUA, N.H. — ") is not part of the buyer's name.
    const statement = raw.replace(DATELINE, '').trim();
    const observation = actions[category]?.exec(statement)?.groups;
    if (!observation) continue;
    if (!scope[category].test(observation.event)) { reached('facility_or_scope_unsupported'); continue; }
    // An explicit, named subject. Pronouns and generic subjects leave identity unresolved.
    if (!/^\p{Lu}[\p{L}\p{N} &'’.-]*(?:\s+[\p{Lu}\p{N}][\p{L}\p{N} &'’.-]*)+$/u.test(observation.buyer)
      || /^(?:The|Our|This|Your|Any)\b/.test(observation.buyer)) { reached('buyer_not_named'); continue; }
    const locations = [...observation.event.matchAll(locationPattern)];
    if (locations.length !== 1) { reached(locations.length ? 'multiple_locations' : 'no_service_territory_location'); continue; }
    const [match] = locations;
    const eventObject = observation.event.slice(0, match.index).trim();
    if (scope[category] === facility) {
      const object = facility.exec(eventObject)?.[0];
      if (object !== eventObject && !(object && FACILITY_STREET_ADDRESS.test(eventObject.slice(object.length)))) {
        reached('facility_or_scope_unsupported');
        continue;
      }
    }
    const tail = observation.event.slice(match.index + match[0].length);
    const isPurchasing = category === C.active_purchasing_or_renewal;
    const dateConnector = isPurchasing ? /^\s+(?:through|until|by)\s+/i : /^\s+(?:on|as of)\s+/i;
    if (!dateConnector.test(tail)) { reached('date_not_attached_to_event'); continue; }
    const facilityLocation = `${locations[0][1]}, NH`;
    const freshness = classifyFreshness(extractDatesFromText(tail), freshnessOptions);
    if (freshness.status !== 'fresh') {
      reached(freshness.status === 'ambiguous_date' ? 'event_date_ambiguous'
        : freshness.status === 'stale' ? 'event_date_stale' : 'event_date_missing');
      continue;
    }
    const today = (freshnessOptions.now || new Date()).toISOString().slice(0, 10);
    // A bid window must be demonstrably live. A future event is supported only
    // by an explicit announcement, not by a future-dated claim of completion.
    if (isPurchasing) {
      if (freshness.eventDate < today) { reached('event_date_not_current'); continue; }
    } else if (freshness.eventDate > today && !/\bwill (?:open|complete)\b/i.test(statement)) {
      reached('event_date_not_current');
      continue;
    }
    return {
      observation: {
        organizationName: observation.buyer,
        facilityLocation,
        eventDate: freshness.eventDate,
        excerpt: statement,
        purchasingStatus: isPurchasing ? 'open' : null,
      },
      reason: null,
    };
  }
  return { observation: null, reason: EXTRACTION_STAGES[furthest] };
}

function observeTriggerEvent(pageText, category, freshnessOptions = {}) {
  return diagnoseTriggerEvent(pageText, category, freshnessOptions).observation;
}

module.exports = {
  EXTRACTION_STAGES, canonicalBuyerKey, diagnoseTriggerEvent, exactServiceLocation, observeTriggerEvent,
};
