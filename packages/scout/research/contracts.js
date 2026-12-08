'use strict';

/**
 * SPEC-SCOUT-P0-INTELLIGENCE-FOUNDATION-001 — Scout research intelligence contracts.
 *
 * A model may READ source material and PROPOSE structured observations. A
 * reading is never evidence by itself: every material claim carries verbatim
 * source quotes that EvidenceVerifier re-locates in the retrieved text, and a
 * reading can never authorize execution, spend, qualification or persistence.
 *
 * This file owns the closed vocabularies and the strict, fail-closed validator
 * for model output. Anything outside the contract is rejected whole
 * (ReadingContractError), never repaired.
 */

const READING_VERSION = 'scout_evidence_reading_v1';

const VERDICTS = Object.freeze(['events_found', 'no_event', 'insufficient_evidence']);

// The reader never produces active_purchasing_or_renewal: purchasing qualifies
// only through the authoritative procurement lane (anchorProcurementPageVerifier).
const READER_CATEGORIES = Object.freeze([
  'opening_or_expansion',
  'regulatory_or_compliance',
  'construction_turnover_or_occupancy',
  'hiring_shortage',
]);

// Who the actor is relative to the facility. Only the first two can be the buyer
// of a commercial cleaning service; the rest exist so the model can say
// "this is a contractor / the regulator / the publisher" instead of guessing.
const ACTOR_ROLES = Object.freeze([
  'facility_owner_or_operator',
  'tenant_or_occupant',
  'contractor_or_vendor',
  'regulator_or_authority',
  'reporter_or_publisher',
  'other',
]);
const BUYER_ROLES = Object.freeze(['facility_owner_or_operator', 'tenant_or_occupant']);

const FACILITY_KINDS = Object.freeze([
  'warehouse', 'distribution_center', 'manufacturing_plant', 'medical_center',
  'school', 'commercial_office', 'dealership', 'data_center', 'other',
]);

const DATE_BASES = Object.freeze([
  'stated_in_source',            // a full date appears in the quoted text
  'month_day_with_publication',  // month/day quoted; year taken from a verified publication date
  'relative_to_publication',     // "last week" — never admissible, recorded for follow-up
  'not_stated',
]);

const DOCUMENT_TYPES = Object.freeze([
  'news_article', 'press_release', 'government_notice', 'government_record',
  'meeting_minutes', 'vendor_marketing', 'job_or_directory_listing', 'blog_or_opinion', 'other',
]);

const UNCERTAINTY_KINDS = Object.freeze([
  'event_date', 'event_location', 'actor_identity', 'actor_role', 'facility', 'event_occurred', 'other',
]);

const MISSING_EVIDENCE_KINDS = Object.freeze([
  'event_date', 'actor_identity', 'facility', 'event_location', 'source_attribution', 'other',
]);

const FOLLOW_UP_ACTIONS = Object.freeze([
  'open_linked_page', 'search_for_event_date', 'search_for_location', 'search_for_operator', 'none',
]);

const LIMITS = Object.freeze({
  maxEvents: 5,
  maxQuotesPerField: 4,
  maxQuoteChars: 600,
  maxStringChars: 600,
  maxFacts: 8,
  maxConclusions: 5,
  maxList: 8,
});

class ReadingContractError extends Error {
  constructor(code, detail = null) {
    super(detail ? `${code}: ${detail}` : code);
    this.code = code;
    this.detail = detail;
  }
}

const fail = (code, detail) => { throw new ReadingContractError(code, detail); };
const isObj = (v) => v !== null && typeof v === 'object' && !Array.isArray(v);

function exactKeys(obj, allowed, where) {
  if (!isObj(obj)) fail('reading_not_object', where);
  for (const key of Object.keys(obj)) {
    if (!allowed.includes(key)) fail('reading_unknown_field', `${where}.${key}`);
  }
}
function str(v, where, { max = LIMITS.maxStringChars, allowEmpty = false } = {}) {
  if (typeof v !== 'string') fail('reading_bad_type', where);
  const t = v.trim();
  if (!allowEmpty && !t) fail('reading_empty_string', where);
  if (t.length > max) fail('reading_string_too_long', where);
  return t;
}
function oneOf(v, list, where) {
  if (!list.includes(v)) fail('reading_bad_enum', `${where}=${String(v).slice(0, 40)}`);
  return v;
}
function quotes(v, where, { required = true } = {}) {
  if (!Array.isArray(v)) fail('reading_bad_type', where);
  if (required && v.length === 0) fail('reading_quotes_required', where);
  if (v.length > LIMITS.maxQuotesPerField) fail('reading_too_many_quotes', where);
  return v.map((q, i) => str(q, `${where}[${i}]`, { max: LIMITS.maxQuoteChars }));
}
function isoOrNull(v, where) {
  if (v === null) return null;
  if (typeof v !== 'string' || !/^\d{4}-\d{2}-\d{2}$/.test(v)) fail('reading_bad_date', where);
  const d = new Date(`${v}T00:00:00Z`);
  if (Number.isNaN(d.getTime()) || d.toISOString().slice(0, 10) !== v) fail('reading_bad_date', where);
  return v;
}
function list(v, where, max = LIMITS.maxList) {
  if (!Array.isArray(v)) fail('reading_bad_type', where);
  if (v.length > max) fail('reading_list_too_long', where);
  return v;
}

function validateEvent(e, i) {
  const w = `events[${i}]`;
  exactKeys(e, ['id', 'category', 'actor', 'eventStatement', 'facility', 'place', 'eventDate',
    'observedFacts', 'derivedConclusions', 'uncertainties', 'missingEvidence', 'contradictions',
    'followUp', 'confidence'], w);
  const out = { id: str(e.id, `${w}.id`, { max: 40 }) };
  out.category = oneOf(e.category, READER_CATEGORIES, `${w}.category`);

  exactKeys(e.actor, ['name', 'role', 'quotes'], `${w}.actor`);
  out.actor = {
    name: str(e.actor.name, `${w}.actor.name`, { max: 200 }),
    role: oneOf(e.actor.role, ACTOR_ROLES, `${w}.actor.role`),
    quotes: quotes(e.actor.quotes, `${w}.actor.quotes`),
  };
  exactKeys(e.eventStatement, ['text', 'quotes'], `${w}.eventStatement`);
  out.eventStatement = {
    text: str(e.eventStatement.text, `${w}.eventStatement.text`),
    quotes: quotes(e.eventStatement.quotes, `${w}.eventStatement.quotes`),
  };
  exactKeys(e.facility, ['kind', 'description', 'quotes'], `${w}.facility`);
  out.facility = {
    kind: oneOf(e.facility.kind, FACILITY_KINDS, `${w}.facility.kind`),
    description: str(e.facility.description, `${w}.facility.description`, { max: 200 }),
    quotes: quotes(e.facility.quotes, `${w}.facility.quotes`),
  };
  exactKeys(e.place, ['city', 'state', 'quotes'], `${w}.place`);
  out.place = {
    city: str(e.place.city, `${w}.place.city`, { max: 80 }),
    state: str(e.place.state, `${w}.place.state`, { max: 40 }),
    quotes: quotes(e.place.quotes, `${w}.place.quotes`),
  };
  exactKeys(e.eventDate, ['value', 'basis', 'quotes'], `${w}.eventDate`);
  out.eventDate = {
    value: isoOrNull(e.eventDate.value, `${w}.eventDate.value`),
    basis: oneOf(e.eventDate.basis, DATE_BASES, `${w}.eventDate.basis`),
    quotes: quotes(e.eventDate.quotes, `${w}.eventDate.quotes`, { required: e.eventDate.basis !== 'not_stated' }),
  };

  out.observedFacts = list(e.observedFacts, `${w}.observedFacts`, LIMITS.maxFacts).map((f, j) => {
    exactKeys(f, ['id', 'statement', 'quotes'], `${w}.observedFacts[${j}]`);
    return {
      id: str(f.id, `${w}.observedFacts[${j}].id`, { max: 40 }),
      statement: str(f.statement, `${w}.observedFacts[${j}].statement`),
      quotes: quotes(f.quotes, `${w}.observedFacts[${j}].quotes`),
    };
  });
  const factIds = new Set(out.observedFacts.map((f) => f.id));
  if (factIds.size !== out.observedFacts.length) fail('reading_duplicate_fact_id', w);

  out.derivedConclusions = list(e.derivedConclusions, `${w}.derivedConclusions`, LIMITS.maxConclusions).map((c, j) => {
    exactKeys(c, ['statement', 'basisFactIds'], `${w}.derivedConclusions[${j}]`);
    const basis = list(c.basisFactIds, `${w}.derivedConclusions[${j}].basisFactIds`).map((id, k) =>
      str(id, `${w}.derivedConclusions[${j}].basisFactIds[${k}]`, { max: 40 }));
    return { statement: str(c.statement, `${w}.derivedConclusions[${j}].statement`), basisFactIds: basis };
  });
  out.uncertainties = list(e.uncertainties, `${w}.uncertainties`).map((u, j) => {
    exactKeys(u, ['kind', 'note', 'blocking'], `${w}.uncertainties[${j}]`);
    if (typeof u.blocking !== 'boolean') fail('reading_bad_type', `${w}.uncertainties[${j}].blocking`);
    return { kind: oneOf(u.kind, UNCERTAINTY_KINDS, `${w}.uncertainties[${j}].kind`),
      note: str(u.note, `${w}.uncertainties[${j}].note`), blocking: u.blocking };
  });
  out.missingEvidence = list(e.missingEvidence, `${w}.missingEvidence`).map((m, j) =>
    oneOf(m, MISSING_EVIDENCE_KINDS, `${w}.missingEvidence[${j}]`));
  out.contradictions = list(e.contradictions, `${w}.contradictions`).map((c, j) => {
    exactKeys(c, ['note', 'quotes'], `${w}.contradictions[${j}]`);
    return { note: str(c.note, `${w}.contradictions[${j}].note`),
      quotes: quotes(c.quotes, `${w}.contradictions[${j}].quotes`, { required: false }) };
  });
  out.followUp = list(e.followUp, `${w}.followUp`).map((f, j) => {
    exactKeys(f, ['action', 'target', 'reason'], `${w}.followUp[${j}]`);
    return { action: oneOf(f.action, FOLLOW_UP_ACTIONS, `${w}.followUp[${j}].action`),
      target: str(f.target, `${w}.followUp[${j}].target`, { allowEmpty: true }),
      reason: str(f.reason, `${w}.followUp[${j}].reason`, { allowEmpty: true }) };
  });
  if (typeof e.confidence !== 'number' || !Number.isFinite(e.confidence) || e.confidence < 0 || e.confidence > 1) {
    fail('reading_bad_confidence', w);
  }
  out.confidence = e.confidence;
  return out;
}

/**
 * Validate and normalize a parsed model reading. Throws ReadingContractError.
 * @returns {object} normalized reading (fresh object; input is never retained)
 */
function validateReading(raw) {
  exactKeys(raw, ['version', 'verdict', 'documentType', 'sourceContainsInstructions', 'publicationDate', 'events'], 'reading');
  if (raw.version !== READING_VERSION) fail('reading_bad_version');
  const verdict = oneOf(raw.verdict, VERDICTS, 'verdict');
  const documentType = oneOf(raw.documentType, DOCUMENT_TYPES, 'documentType');
  if (typeof raw.sourceContainsInstructions !== 'boolean') fail('reading_bad_type', 'sourceContainsInstructions');
  exactKeys(raw.publicationDate, ['value', 'quotes'], 'publicationDate');
  const publicationDate = {
    value: isoOrNull(raw.publicationDate.value, 'publicationDate.value'),
    quotes: quotes(raw.publicationDate.quotes, 'publicationDate.quotes', { required: false }),
  };
  if (publicationDate.value && publicationDate.quotes.length === 0) fail('reading_quotes_required', 'publicationDate');
  const events = list(raw.events, 'events', LIMITS.maxEvents).map(validateEvent);
  if (verdict === 'events_found' && events.length === 0) fail('reading_verdict_without_events');
  if (verdict !== 'events_found' && events.length > 0) fail('reading_events_without_verdict');
  const ids = new Set(events.map((e) => e.id));
  if (ids.size !== events.length) fail('reading_duplicate_event_id');
  return { version: READING_VERSION, verdict, documentType,
    sourceContainsInstructions: raw.sourceContainsInstructions, publicationDate, events };
}

// JSON Schema handed to the provider for constrained output. It mirrors the
// validator's shape; the validator, not the schema, is the authority.
const quoteArray = { type: 'array', items: { type: 'string' } };
const READING_OUTPUT_SCHEMA = Object.freeze({
  type: 'object',
  additionalProperties: false,
  required: ['version', 'verdict', 'documentType', 'sourceContainsInstructions', 'publicationDate', 'events'],
  properties: {
    version: { type: 'string', enum: [READING_VERSION] },
    verdict: { type: 'string', enum: [...VERDICTS] },
    documentType: { type: 'string', enum: [...DOCUMENT_TYPES] },
    sourceContainsInstructions: { type: 'boolean' },
    publicationDate: {
      type: 'object', additionalProperties: false, required: ['value', 'quotes'],
      properties: { value: { type: ['string', 'null'] }, quotes: quoteArray },
    },
    events: {
      type: 'array',
      items: {
        type: 'object', additionalProperties: false,
        required: ['id', 'category', 'actor', 'eventStatement', 'facility', 'place', 'eventDate', 'observedFacts',
          'derivedConclusions', 'uncertainties', 'missingEvidence', 'contradictions', 'followUp', 'confidence'],
        properties: {
          id: { type: 'string' },
          category: { type: 'string', enum: [...READER_CATEGORIES] },
          actor: { type: 'object', additionalProperties: false, required: ['name', 'role', 'quotes'],
            properties: { name: { type: 'string' }, role: { type: 'string', enum: [...ACTOR_ROLES] }, quotes: quoteArray } },
          eventStatement: { type: 'object', additionalProperties: false, required: ['text', 'quotes'],
            properties: { text: { type: 'string' }, quotes: quoteArray } },
          facility: { type: 'object', additionalProperties: false, required: ['kind', 'description', 'quotes'],
            properties: { kind: { type: 'string', enum: [...FACILITY_KINDS] }, description: { type: 'string' }, quotes: quoteArray } },
          place: { type: 'object', additionalProperties: false, required: ['city', 'state', 'quotes'],
            properties: { city: { type: 'string' }, state: { type: 'string' }, quotes: quoteArray } },
          eventDate: { type: 'object', additionalProperties: false, required: ['value', 'basis', 'quotes'],
            properties: { value: { type: ['string', 'null'] }, basis: { type: 'string', enum: [...DATE_BASES] }, quotes: quoteArray } },
          observedFacts: { type: 'array', items: { type: 'object', additionalProperties: false,
            required: ['id', 'statement', 'quotes'],
            properties: { id: { type: 'string' }, statement: { type: 'string' }, quotes: quoteArray } } },
          derivedConclusions: { type: 'array', items: { type: 'object', additionalProperties: false,
            required: ['statement', 'basisFactIds'],
            properties: { statement: { type: 'string' }, basisFactIds: { type: 'array', items: { type: 'string' } } } } },
          uncertainties: { type: 'array', items: { type: 'object', additionalProperties: false,
            required: ['kind', 'note', 'blocking'],
            properties: { kind: { type: 'string', enum: [...UNCERTAINTY_KINDS] }, note: { type: 'string' }, blocking: { type: 'boolean' } } } },
          missingEvidence: { type: 'array', items: { type: 'string', enum: [...MISSING_EVIDENCE_KINDS] } },
          contradictions: { type: 'array', items: { type: 'object', additionalProperties: false,
            required: ['note', 'quotes'], properties: { note: { type: 'string' }, quotes: quoteArray } } },
          followUp: { type: 'array', items: { type: 'object', additionalProperties: false,
            required: ['action', 'target', 'reason'],
            properties: { action: { type: 'string', enum: [...FOLLOW_UP_ACTIONS] }, target: { type: 'string' }, reason: { type: 'string' } } } },
          confidence: { type: 'number' },
        },
      },
    },
  },
});

module.exports = {
  READING_VERSION, VERDICTS, READER_CATEGORIES, ACTOR_ROLES, BUYER_ROLES, FACILITY_KINDS, DATE_BASES,
  DOCUMENT_TYPES, UNCERTAINTY_KINDS, MISSING_EVIDENCE_KINDS, FOLLOW_UP_ACTIONS, LIMITS,
  READING_OUTPUT_SCHEMA, ReadingContractError, validateReading,
};
