'use strict';

const { TRIGGER_CATEGORIES } = require('../../config/anchorTriggerEventTargeting');

const FRESH_DATE = '2026-06-15';

const PAGE_SENTENCES = Object.freeze({
  [TRIGGER_CATEGORIES.opening_or_expansion]:
    `Acme announced a new location expansion with ribbon cutting on ${FRESH_DATE}.`,
  [TRIGGER_CATEGORIES.regulatory_or_compliance]:
    `State sanitation inspection identified compliance remediation requirements (${FRESH_DATE}).`,
  [TRIGGER_CATEGORIES.construction_turnover_or_occupancy]:
    `Commercial renovation permit for occupancy build-out approved ${FRESH_DATE}.`,
  [TRIGGER_CATEGORIES.hiring_shortage]:
    `Hospital reports staffing shortage with unfilled custodial vacancies as of ${FRESH_DATE}.`,
  [TRIGGER_CATEGORIES.active_purchasing_or_renewal]:
    `Custodial services solicitation RFP open for bids. Posted ${FRESH_DATE}. Currently open for vendor proposals.`,
});

function pageHtmlForCategory(category) {
  const lead = PAGE_SENTENCES[category] || 'Facility event notice for local organizations.';
  const pad = 'Facility operators documented this update for the Greater Manchester NH service area and regional business press.';
  return `<html><body><article><p>${lead}</p><p>${pad}</p></article></body></html>`;
}

function fixtureFetchPage(hits = []) {
  const byLink = Object.create(null);
  for (const hit of hits) {
    if (hit.link && hit.pageHtml) byLink[hit.link] = hit.pageHtml;
    else if (hit.link && hit.triggerCategory) byLink[hit.link] = pageHtmlForCategory(hit.triggerCategory);
  }
  return async (url) => {
    const text = byLink[url];
    if (!text) {
      return { ok: false, status: 404, url, text: '' };
    }
    return { ok: true, status: 200, url, text };
  };
}

module.exports = {
  FRESH_DATE,
  PAGE_SENTENCES,
  pageHtmlForCategory,
  fixtureFetchPage,
};