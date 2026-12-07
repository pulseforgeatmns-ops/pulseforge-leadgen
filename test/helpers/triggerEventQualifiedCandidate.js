'use strict';

const { fixtureEventDate, pageSentence } = require('./triggerEventFixturePages');

function pageBackedTriggerEvidence({ name, location, evidenceUrl, category }) {
  const eventDate = fixtureEventDate(category);
  const pageFact = pageSentence(category, name, location, eventDate);
  const triggerEvidence = {
    organizationName: name,
    eventDate,
    facilityLocation: location,
    discoveryChannel: 'trigger_event_public_web',
    evidenceUrl,
    evidenceSummary: pageFact,
    observedFacts: [pageFact],
    sourceInvestigation: {
      status: 'retrieved',
      evidenceAuthority: 'source_page_excerpt',
      freshness: 'fresh',
      finalUrl: evidenceUrl,
    },
  };
  return triggerEvidence;
}

function buildQualifiedTriggerCandidate(id, category, city = 'Manchester') {
  const name = `Org ${id}`;
  const location = `${city}, NH`;
  const evidenceUrl = `https://example.test/${category}/${id}`;
  const triggerEvidence = pageBackedTriggerEvidence({ name, location, evidenceUrl, category });
  return {
    name,
    location,
    vertical: category === 'hiring_shortage' ? 'school' : 'manufacturer',
    primaryTriggerCategory: category,
    evidenceUrl,
    evidenceSummary: triggerEvidence.evidenceSummary,
    triggerEvidence,
    observedFacts: triggerEvidence.observedFacts,
    discoveryChannel: 'trigger_event_public_web',
  };
}

module.exports = {
  pageBackedTriggerEvidence,
  buildQualifiedTriggerCandidate,
};