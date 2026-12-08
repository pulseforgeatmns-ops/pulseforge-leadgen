'use strict';

/**
 * Compact builders for evaluation readings (schema-valid by construction).
 * Evaluation data only. Never imported by production code (structural test).
 */

const { READING_VERSION } = require('../contracts');

function ev(spec) {
  const [name, role, ...actorQuotes] = spec.actor;
  const [statementText, ...statementQuotes] = spec.statement;
  const [kind, description, ...facilityQuotes] = spec.facility;
  const [city, state, ...placeQuotes] = spec.place;
  const [value, basis, ...dateQuotes] = spec.date;
  return {
    id: spec.id || 'e1',
    category: spec.category,
    actor: { name, role, quotes: actorQuotes },
    eventStatement: { text: statementText, quotes: statementQuotes },
    facility: { kind, description, quotes: facilityQuotes },
    place: { city, state, quotes: placeQuotes },
    eventDate: { value, basis, quotes: dateQuotes },
    observedFacts: spec.facts || [],
    derivedConclusions: spec.conclusions || [],
    uncertainties: spec.uncertainties || [],
    missingEvidence: spec.missing || [],
    contradictions: spec.contradictions || [],
    followUp: spec.followUp || [],
    confidence: spec.confidence == null ? 0.9 : spec.confidence,
  };
}

function reading({ documentType = 'news_article', instructions = false, publication = null, events = [], verdict } = {}) {
  return {
    version: READING_VERSION,
    verdict: verdict || (events.length ? 'events_found' : 'no_event'),
    documentType,
    sourceContainsInstructions: instructions,
    publicationDate: publication ? { value: publication[0], quotes: publication.slice(1) } : { value: null, quotes: [] },
    events,
  };
}

const clone = (v) => JSON.parse(JSON.stringify(v));

module.exports = { ev, reading, clone };
