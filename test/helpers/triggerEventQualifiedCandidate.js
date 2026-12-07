'use strict';

const { PAGE_SENTENCES } = require('./triggerEventFixturePages');

function pageBackedTriggerEvidence({ name, location, evidenceUrl, category }) {
  const pageFact = PAGE_SENTENCES[category] || `Verified ${category} facility signal on source page.`;
  const triggerEvidence = {
    organizationName: name,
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
  if (category === 'active_purchasing_or_renewal') {
    triggerEvidence.opportunityStatus = 'open';
    triggerEvidence.procurement = {
      officialUrl: evidenceUrl,
      status: 'open',
      statusAuthority: 'source_page_excerpt',
    };
  }
  if (category === 'hiring_shortage') {
    triggerEvidence.observedFacts = [
      'Hospital reports staffing shortage with unfilled custodial vacancies as of 2026-06-15.',
    ];
  }
  return triggerEvidence;
}

function buildQualifiedTriggerCandidate(id, category, city = 'Manchester') {
  const name = `Org ${id}`;
  const organizationKey = `org-${id}`;
  const location = `${city}, NH`;
  const evidenceUrl = `https://example.test/${category}/${id}`;
  const triggerEvidence = pageBackedTriggerEvidence({ name, location, evidenceUrl, category });
  return {
    name,
    organizationKey,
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