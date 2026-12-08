'use strict';

const { TRIGGER_CATEGORIES: C } = require('../../config/anchorTriggerEventTargeting');

function fixtureEventDate(category) {
  const date = new Date();
  date.setUTCDate(date.getUTCDate() + (category === C.active_purchasing_or_renewal ? 30 : -5));
  return date.toISOString().slice(0, 10);
}

function pageSentence(category, name, location, date = fixtureEventDate(category)) {
  return {
    [C.opening_or_expansion]: `${name} opened a new warehouse in ${location} on ${date}.`,
    [C.regulatory_or_compliance]: `${name} was cited for facility sanitation violations at its factory in ${location} on ${date}.`,
    [C.construction_turnover_or_occupancy]: `${name} took occupancy of a commercial office in ${location} on ${date}.`,
    [C.hiring_shortage]: `${name} reported unfilled custodial vacancies at its school in ${location} as of ${date}.`,
    [C.active_purchasing_or_renewal]: `${name} is accepting bids for janitorial services at its campus in ${location} until ${date}.`,
  }[category];
}

function pageHtmlForCategory(category, name = 'Acme Manufacturing', city = 'Manchester') {
  const lead = pageSentence(category, name, `${city}, NH`);
  return `<html><body><article><p>${lead}</p><p>Facility operators published this notice for public review.</p></article></body></html>`;
}

function fixtureFetchPage(hits = []) {
  const byLink = new Map(hits.map(hit => [hit.link,
    hit.pageHtml || pageHtmlForCategory(hit.triggerCategory, hit.name)]));
  return async (url) => ({
    ok: byLink.has(url), status: byLink.has(url) ? 200 : 404, url, text: byLink.get(url) || '',
  });
}

module.exports = { fixtureEventDate, pageSentence, pageHtmlForCategory, fixtureFetchPage };
