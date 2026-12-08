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

function observeTriggerEvent(pageText, category, freshnessOptions = {}) {
  for (const statement of String(pageText || '').split(/(?<=[.!?])\s+/)) {
    const observation = actions[category]?.exec(statement)?.groups;
    if (!observation || !scope[category].test(observation.event)) continue;
    // An explicit, named subject. Pronouns and generic subjects leave identity unresolved.
    if (!/^\p{Lu}[\p{L}\p{N} &'’.-]*(?:\s+[\p{Lu}\p{N}][\p{L}\p{N} &'’.-]*)+$/u.test(observation.buyer)
      || /^(?:The|Our|This|Your|Any)\b/.test(observation.buyer)) continue;
    const locations = [...observation.event.matchAll(locationPattern)];
    if (locations.length !== 1) continue;
    const [match] = locations;
    const eventObject = observation.event.slice(0, match.index).trim();
    if (scope[category] === facility && facility.exec(eventObject)?.[0] !== eventObject) continue;
    const tail = observation.event.slice(match.index + match[0].length);
    const isPurchasing = category === C.active_purchasing_or_renewal;
    const dateConnector = isPurchasing ? /^\s+(?:through|until|by)\s+/i : /^\s+(?:on|as of)\s+/i;
    if (!dateConnector.test(tail)) continue;
    const facilityLocation = `${locations[0][1]}, NH`;
    const freshness = classifyFreshness(extractDatesFromText(tail), freshnessOptions);
    if (freshness.status !== 'fresh') continue;
    const today = (freshnessOptions.now || new Date()).toISOString().slice(0, 10);
    // A bid window must be demonstrably live. A future event is supported only
    // by an explicit announcement, not by a future-dated claim of completion.
    if (isPurchasing) {
      if (freshness.eventDate < today) continue;
    } else if (freshness.eventDate > today && !/\bwill (?:open|complete)\b/i.test(statement)) continue;
    return {
      organizationName: observation.buyer,
      facilityLocation,
      eventDate: freshness.eventDate,
      excerpt: statement,
      purchasingStatus: isPurchasing ? 'open' : null,
    };
  }
  return null;
}

module.exports = { canonicalBuyerKey, exactServiceLocation, observeTriggerEvent };
