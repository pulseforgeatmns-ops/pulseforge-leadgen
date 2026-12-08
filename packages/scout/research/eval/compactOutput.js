'use strict';

// Evaluation-only wire format. The canonical reading and EvidenceVerifier are
// unchanged. Anthropic compiles this shallow grammar; the local validator
// still checks every nested evidence field and every quote after normalization.
const { createAnthropicReaderProvider } = require('../providers');
const { READING_VERSION, VERDICTS, DOCUMENT_TYPES, READER_CATEGORIES, ACTOR_ROLES, FACILITY_KINDS,
  DATE_BASES, UNCERTAINTY_KINDS, MISSING_EVIDENCE_KINDS, FOLLOW_UP_ACTIONS } = require('../contracts');

const eventFields = ['id', 'category', 'actorName', 'actorRole', 'eventStatement',
  'facilityKind', 'facilityDescription', 'city', 'state', 'eventDate', 'evidenceJson', 'confidence'];
const rootFields = ['version', 'verdict', 'documentType', 'sourceContainsInstructions', 'publicationDateJson', 'events'];
const scalar = { type: 'string' };
const evidenceDescription = `JSON object string with exactly actorQuotes, eventStatementQuotes, facilityQuotes, placeQuotes, eventDateBasis, eventDateQuotes, observedFacts, derivedConclusions, uncertainties, missingEvidence, contradictions, followUp. Quotes are arrays of verbatim page strings. eventDateBasis: ${DATE_BASES.join(', ')}. observedFacts: [{id,statement,quotes}]. derivedConclusions: [{statement,basisFactIds}]. uncertainties: [{kind,note,blocking}], kind: ${UNCERTAINTY_KINDS.join(', ')}. missingEvidence: ${MISSING_EVIDENCE_KINDS.join(', ')} (array). contradictions: [{note,quotes}]. followUp: [{action,target,reason}], action: ${FOLLOW_UP_ACTIONS.join(', ')}. Use empty arrays when none. Never omit a key or invent support; local verification checks every claim.`;
const COMPACT_OUTPUT_SCHEMA = Object.freeze({
  type: 'object', additionalProperties: false, required: rootFields,
  properties: {
    version: { type: 'string', enum: [READING_VERSION] },
    verdict: { type: 'string', enum: [...VERDICTS] },
    documentType: { type: 'string', enum: [...DOCUMENT_TYPES] },
    sourceContainsInstructions: { type: 'boolean' },
    publicationDateJson: { type: 'string', description: 'JSON object string with exactly value (ISO date or null) and quotes (array of verbatim source strings). Use {"value":null,"quotes":[]} if no publication date.' },
    events: { type: 'array', items: { type: 'object', additionalProperties: false, required: eventFields,
      properties: {
        id: scalar, category: { type: 'string', enum: [...READER_CATEGORIES] }, actorName: scalar,
        actorRole: { type: 'string', enum: [...ACTOR_ROLES] }, eventStatement: scalar,
        facilityKind: { type: 'string', enum: [...FACILITY_KINDS] }, facilityDescription: scalar,
        city: scalar, state: scalar, eventDate: { type: 'string', description: 'ISO event date, or empty string when not stated.' },
        evidenceJson: { type: 'string', description: evidenceDescription },
        confidence: { type: 'number' },
      } } },
  },
});

function exactKeys(value, keys) {
  return value && typeof value === 'object' && !Array.isArray(value)
    && Object.keys(value).length === keys.length && keys.every((key) => Object.hasOwn(value, key));
}
const evidenceFields = ['actorQuotes', 'eventStatementQuotes', 'facilityQuotes', 'placeQuotes',
  'eventDateBasis', 'eventDateQuotes', 'observedFacts', 'derivedConclusions', 'uncertainties',
  'missingEvidence', 'contradictions', 'followUp'];

function normalizeCompactReading(raw) {
  if (!exactKeys(raw, rootFields) || !Array.isArray(raw.events)) throw new Error('incomplete_wire_reading');
  const publicationDate = JSON.parse(raw.publicationDateJson);
  const events = raw.events.map((event) => {
    if (!exactKeys(event, eventFields)) throw new Error('incomplete_wire_event');
    const evidence = JSON.parse(event.evidenceJson);
    if (!exactKeys(evidence, evidenceFields)) throw new Error('incomplete_wire_evidence');
    return {
      id: event.id, category: event.category,
      actor: { name: event.actorName, role: event.actorRole, quotes: evidence.actorQuotes },
      eventStatement: { text: event.eventStatement, quotes: evidence.eventStatementQuotes },
      facility: { kind: event.facilityKind, description: event.facilityDescription, quotes: evidence.facilityQuotes },
      place: { city: event.city, state: event.state, quotes: evidence.placeQuotes },
      eventDate: { value: event.eventDate === '' ? null : event.eventDate, basis: evidence.eventDateBasis,
        quotes: evidence.eventDateQuotes },
      observedFacts: evidence.observedFacts, derivedConclusions: evidence.derivedConclusions,
      uncertainties: evidence.uncertainties, missingEvidence: evidence.missingEvidence,
      contradictions: evidence.contradictions, followUp: evidence.followUp, confidence: event.confidence,
    };
  });
  return { version: raw.version, verdict: raw.verdict, documentType: raw.documentType,
    sourceContainsInstructions: raw.sourceContainsInstructions, publicationDate, events };
}

function createCompactEvalProvider({ client }) {
  const base = createAnthropicReaderProvider({ client });
  return {
    ...base,
    buildRequest(input) {
      const params = base.buildRequest(input);
      return { ...params, output_config: { ...params.output_config,
        format: { type: 'json_schema', schema: COMPACT_OUTPUT_SCHEMA } } };
    },
    async complete(params, options) {
      const result = await base.complete(params, options);
      if (result.finish !== 'complete' || typeof result.text !== 'string') return result;
      try {
        const raw = JSON.parse(result.text);
        // Existing offline fixtures can remain canonical. Live constrained
        // output uses the compact wire schema and always passes local checks.
        if (raw && raw.publicationDateJson !== undefined) {
          return { ...result, text: JSON.stringify(normalizeCompactReading(raw)) };
        }
      } catch { /* Pass the original text to the strict reader, which degrades closed. */ }
      return result;
    },
  };
}

module.exports = { COMPACT_OUTPUT_SCHEMA, normalizeCompactReading, createCompactEvalProvider };
