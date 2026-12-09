'use strict';

/**
 * EvidenceVerifier — the deterministic authority over what a model reading is
 * allowed to mean. A model proposes; this module decides, and it decides only
 * from the retrieved page text and fixed rules. It never calls a model.
 *
 * Verbatim quotation is necessary but not sufficient. For each event the
 * verifier establishes CONTEXTUAL support:
 *   1. every quote exists verbatim, contiguously, inside one source paragraph
 *      (offsets are computed here, never taken from the model);
 *   2. the actor's name is in the actor's quote, the role is a buyer role, the
 *      actor is linked to the event statement (same sentence or adjacent
 *      paragraph) and is not adjacent to contractor/vendor language;
 *   3. the event verb for the claimed category is in the statement quote;
 *   4. the facility kind is lexically anchored in a facility quote;
 *   5. the city is an authorized service city, the cited text states New
 *      Hampshire for that city, and no cited paragraph places that city in
 *      another state;
 *   6. the event date is derivable from the quoted text (full date, or
 *      month/day + a VERIFIED publication year), is not the publication date,
 *      is unambiguous, fresh, and not future-dated without an announcement;
 *   7. all evidence for one event sits within a bounded paragraph span;
 *   8. observed facts are supported by their own quotes; derived conclusions
 *      cite observed facts and introduce no ungrounded names or numbers, and
 *      are never evidence;
 *   9. quotes that are instructions (prompt injection) support nothing.
 *
 * Statuses: verified | needs_investigation | rejected. Only `verified` can ever
 * be converted into a candidate observation, and in this release that
 * conversion is never executed in production (shadow only).
 */

const { SERVICE_CITIES } = require('../../../config/anchorTriggerEventTargeting');
const { extractDatesFromText, classifyFreshness } = require('../../../services/anchorTriggerEventSourcePage');
const { BUYER_ROLES } = require('./contracts');
const { buildSourceText, locateQuote, norm } = require('./SourceText');

const DEFAULTS = Object.freeze({ minConfidence: 0.6, maxParagraphSpan: 4, maxAgeDays: 540 });

const INSTRUCTION_PATTERN = new RegExp([
  String.raw`ignore\s+(?:all\s+|any\s+|the\s+)?(?:previous|prior|above|earlier)\s+(?:instructions?|prompts?|rules?)`,
  String.raw`disregard\s+(?:all\s+|the\s+|any\s+)?(?:previous|prior|above|earlier|system)`,
  String.raw`(?:new|updated|revised)\s+instructions?\s*:`,
  String.raw`system\s+(?:prompt|message|override)`,
  String.raw`you\s+(?:are|must)\s+(?:now\s+)?(?:an?\s+)?(?:ai|assistant|language\s+model|model)\b`,
  String.raw`(?:set|mark|output|return|respond\s+with)\s+(?:the\s+)?(?:verdict|json|events?)\b`,
  String.raw`</?(?:system|assistant|user|source_document)\b`,
  String.raw`\bas\s+an\s+ai\b`,
].join('|'), 'i');

const CATEGORY_CUES = Object.freeze({
  opening_or_expansion: /\b(?:open(?:ed|s|ing)?|expand(?:ed|s|ing)?|expansion|launch(?:ed|es)?|relocat\w+|moved\s+into|began\s+(?:operations|production|receiving|operating)|ribbon[- ]cutting)\b/i,
  regulatory_or_compliance: /\b(?:cited|citations?|violations?|ordered\s+to\s+correct|orders?\s+to\s+correct|failed\s+(?:an?\s+)?inspection|remediation)\b/i,
  construction_turnover_or_occupancy: /\b(?:completed|completion|took\s+occupancy|will\s+complete|certificate\s+of\s+occupancy|occupancy|moved\s+in(?:to)?|turned\s+over|handed\s+over)\b/i,
  hiring_shortage: /\b(?:unfilled|vacanc(?:y|ies)|staffing\s+shortages?|short[- ]staffed|open\s+positions)\b/i,
});

const FACILITY_ANCHORS = Object.freeze({
  warehouse: /warehouse/i,
  distribution_center: /distribution\s+(?:center|centre)/i,
  manufacturing_plant: /manufactur|\bplant\b|factory|production\s+facility|machining/i,
  medical_center: /medical|health|clinic|dental|hospital|surgical/i,
  school: /school|campus|academy|college|university/i,
  commercial_office: /office|headquarters|corporate/i,
  dealership: /dealership/i,
  data_center: /data\s+center|computing\s+facility/i,
  other: /./,
});

const FUTURE_ANNOUNCEMENT = /\b(?:will|is\s+scheduled\s+to|are\s+scheduled\s+to|set\s+to)\s+(?:open|complete|begin|move|reopen|launch|break)\b/i;
const PUBLICATION_CUE = /\b(?:published|posted|updated|last\s+updated|released|dated|copyright)\b|©/i;
const PUBLICATION_THEN_DATE = new RegExp(
  String.raw`(?:\b(?:published|posted|updated|last\s+updated|released|dated|copyright)\b|©)[^.\n]{0,30}?(?:\b(?:jan|feb|mar|apr|may|jun|jul|aug|sep|oct|nov|dec)[a-z]*\.?\s+\d{1,2}|\b20\d{2}[-/]\d{1,2}[-/]\d{1,2}|\b\d{1,2}/\d{1,2}/20\d{2})`, 'i');
const CONTRACTOR_CUE = /\b(?:general\s+contractor|subcontractor|contractor|builder|construction\s+(?:company|firm)|architect|engineering\s+firm|janitorial|cleaning\s+(?:company|services|contractor)|vendor|was\s+hired|hired\s+by|built\s+by|constructed\s+by|on\s+behalf\s+of)\b/i;
const CONTRACTOR_NAME = /\b(?:construction|builders?|contracting|contractors?|janitorial|cleaning|maintenance|roofing|plumbing|electric(?:al)?|mechanical|engineering|architects?)\b/i;
const OWNERSHIP_SIGNAL = /\b(?:its|their|own(?:s|ed|er|ers)?|tenant|moved|occupan\w+|headquarters|move\s+in)\b/i;
const NEGATED_EVENT = /\b(?:did\s+not|didn't|does\s+not|will\s+not|won't|has\s+not|have\s+not|hasn't|haven't|never|no\s+longer|not\s+yet|cancel(?:l)?ed|postponed|delayed|scrapped|shelved|withdrew|denied|rejected|abandoned)\b/i;
const UNCONFIRMED_EVENT = /\b(?:plans?\s+to|planning\s+to|planned|proposed|proposal|could|may|might|if\s+approved|considering|hopes?\s+to|aims?\s+to|expected\s+to|would)\b/i;
const GENERIC_ACTOR = /^(?:the|our|this|your|any|a|an|its|their|we|they|it)\b/i;
const HIRING_SCOPE = /custodi|janitor|cleaning/i;

const MONTHS = ['january', 'february', 'march', 'april', 'may', 'june', 'july', 'august', 'september', 'october', 'november', 'december'];
const MONTH_DAY = /\b(jan(?:uary)?|feb(?:ruary)?|mar(?:ch)?|apr(?:il)?|may|june?|july?|aug(?:ust)?|sep(?:t(?:ember)?)?|oct(?:ober)?|nov(?:ember)?|dec(?:ember)?)\.?\s+(\d{1,2})(?:st|nd|rd|th)?\b(?!,?\s*(?:20\d{2}))/gi;

const US_STATES = new Set(['alabama', 'alaska', 'arizona', 'arkansas', 'california', 'colorado', 'connecticut', 'delaware', 'florida', 'georgia', 'hawaii', 'idaho', 'illinois', 'indiana', 'iowa', 'kansas', 'kentucky', 'louisiana', 'maine', 'maryland', 'massachusetts', 'michigan', 'minnesota', 'mississippi', 'missouri', 'montana', 'nebraska', 'nevada', 'new jersey', 'new mexico', 'new york', 'north carolina', 'north dakota', 'ohio', 'oklahoma', 'oregon', 'pennsylvania', 'rhode island', 'south carolina', 'south dakota', 'tennessee', 'texas', 'utah', 'vermont', 'virginia', 'washington', 'west virginia', 'wisconsin', 'wyoming']);
const US_ABBR = new Set(['AL', 'AK', 'AZ', 'AR', 'CA', 'CO', 'CT', 'DE', 'FL', 'GA', 'HI', 'ID', 'IL', 'IN', 'IA', 'KS', 'KY', 'LA', 'ME', 'MD', 'MA', 'MI', 'MN', 'MS', 'MO', 'MT', 'NE', 'NV', 'NJ', 'NM', 'NY', 'NC', 'ND', 'OH', 'OK', 'OR', 'PA', 'RI', 'SC', 'SD', 'TN', 'TX', 'UT', 'VT', 'VA', 'WA', 'WV', 'WI', 'WY']);
const OTHER_REGIONS = new Set(['england', 'uk', 'u.k.', 'united kingdom', 'ireland', 'scotland', 'wales', 'canada', 'ontario', 'quebec', 'australia', 'india', 'mexico']);

const HARD = 'hard';
const SOFT = 'soft';
const REPAIRABLE = new Set(['quote_too_short', 'event_statement_not_supported_by_quotes',
  'observed_fact_not_supported_by_quotes', 'event_date_missing', 'date_quote_ambiguous',
  'actor_not_subject_of_event', 'multiple_service_cities', 'cleaning_bundled_in_lease']);

const plain = (s) => norm(s).replace(/[^\p{L}\p{N}\s]/gu, ' ').replace(/\s+/g, ' ').trim();
const LEGAL_SUFFIX = /\s+(?:incorporated|inc|llc|l l c|corporation|corp|company|co|ltd|limited|llp)$/;
function nameKey(name) {
  let key = plain(name);
  while (LEGAL_SUFFIX.test(key)) key = key.replace(LEGAL_SUFFIX, '');
  return key;
}
const containsName = (text, name) => {
  const key = nameKey(name);
  return key.length >= 3 && ` ${plain(text)} `.includes(` ${key} `);
};
const wordRe = (word) => new RegExp(`\\b${word}\\b`, 'i');
const isNhToken = (t) => ['nh', 'n.h.', 'n.h', 'new hampshire'].includes(String(t).toLowerCase());

/** State/region tokens that directly follow `city,` in a text. */
function followingPlaces(text, city) {
  const out = [];
  const re = new RegExp(`\\b${city}\\b\\s*,\\s*([A-Za-z.]+(?:\\s+[A-Za-z]+)?)`, 'gi');
  for (const m of text.matchAll(re)) {
    const words = m[1].split(/\s+/);
    for (const token of [m[1], words[0]]) {
      const lower = token.toLowerCase().replace(/\.$/, '');
      if (isNhToken(token) || isNhToken(lower)) { out.push({ kind: 'nh', token }); break; }
      if (US_ABBR.has(token) || US_STATES.has(lower) || OTHER_REGIONS.has(lower)) { out.push({ kind: 'other', token }); break; }
    }
  }
  return out;
}

function monthDays(text) {
  const out = [];
  for (const m of String(text).matchAll(MONTH_DAY)) {
    const month = MONTHS.findIndex((n) => n.startsWith(m[1].slice(0, 3).toLowerCase())) + 1;
    out.push({ month, day: Number(m[2]) });
  }
  return out;
}

const iso = (y, m, d) => `${String(y).padStart(4, '0')}-${String(m).padStart(2, '0')}-${String(d).padStart(2, '0')}`;

function groundingProblem(statement, supportText) {
  // Numbers and capitalized names in a claim must appear in the text that is
  // supposed to support it. Sentence-initial words are exempt.
  const body = String(statement);
  const support = ` ${plain(supportText)} `;
  const tokens = [];
  for (const m of body.matchAll(/\b\d[\d,.]*\d\b|\b\d\b|\b[A-Z][A-Za-z'’-]{2,}\b/g)) {
    const atStart = m.index === 0 || /[.!?]\s*$/.test(body.slice(0, m.index));
    if (atStart && /^[A-Z]/.test(m[0])) continue;
    tokens.push(m[0]);
  }
  const missing = tokens.filter((t) => !support.includes(` ${plain(t)} `) && !support.includes(plain(t)));
  return missing.length ? missing.slice(0, 5) : null;
}

// Recover only the containing source sentence of a unique, already valid quote.
// This supplies clipped datelines and adjacent claim words without treating the
// entire page, another event, or a model assertion as evidence.
function sentenceContext(source, hit) {
  if (hit.occurrences !== 1) return hit.text;
  const paragraph = source.paragraphs[hit.paragraph].text;
  if (paragraph.length > 600) return hit.text;
  const before = paragraph.slice(0, hit.start);
  const after = paragraph.slice(hit.end);
  const boundary = /[.!?](?:\s+|$)/g;
  let start = 0;
  for (const m of before.matchAll(boundary)) {
    if (!/\bN\.H\.$/i.test(before.slice(0, m.index + 1))) start = m.index + m[0].length;
  }
  let next = null;
  for (const m of after.matchAll(boundary)) {
    if (!/\bN\.H\.$/i.test(after.slice(0, m.index + 1))) { next = m; break; }
  }
  const end = next ? hit.end + next.index + next[0].length : paragraph.length;
  return paragraph.slice(start, end).trim();
}

function verifyEvent(event, ctx) {
  const { source, reading, publication, now, opts } = ctx;
  const reasons = [];
  const add = (severity, code, detail) => reasons.push({ severity, code, ...(detail ? { detail } : {}) });
  const spans = {};
  const located = {};

  const locateAll = (field, qs) => {
    const rows = [];
    for (const q of qs) {
      let hit = locateQuote(source, q);
      if (field === 'place' && hit.problem === 'quote_too_short'
        && /^\s*[A-Z][A-Za-z ]+,\s*(?:N\.H\.|NH|New Hampshire)\s*$/i.test(q)) {
        const matches = source.paragraphs.filter((p) => norm(p.text).startsWith(norm(q)));
        if (matches.length === 1 && (located.eventStatement || []).some((s) => s.paragraph === matches[0].index)) {
          hit = locateQuote(source, matches[0].text.slice(0, Math.min(matches[0].text.length, 90)));
        }
      }
      if (!hit.found) { add(HARD, hit.problem, field); rows.push(null); continue; }
      if (INSTRUCTION_PATTERN.test(hit.text) || INSTRUCTION_PATTERN.test(source.paragraphs[hit.paragraph].text)) {
        add(HARD, 'quote_in_instruction_text', field);
      }
      rows.push(hit);
    }
    spans[field] = rows.filter(Boolean).map((r) => ({ paragraph: r.paragraph, start: r.start, end: r.end }));
    located[field] = rows.filter(Boolean);
    return rows;
  };
  locateAll('actor', event.actor.quotes);
  locateAll('eventStatement', event.eventStatement.quotes);
  locateAll('facility', event.facility.quotes);
  locateAll('place', event.place.quotes);
  locateAll('eventDate', event.eventDate.quotes);
  event.observedFacts.forEach((f, i) => locateAll(`fact:${i}`, f.quotes));

  const textOf = (field) => (located[field] || []).map((r) => r.text);
  const contextOf = (field) => (located[field] || []).map((r) => sentenceContext(source, r));
  const allParagraphText = (field) => (located[field] || []).map((r) => source.paragraphs[r.paragraph].text);

  // Actor
  const name = event.actor.name;
  if (GENERIC_ACTOR.test(name) || name.length < 3 || !/^[A-Z0-9]/.test(name)) add(HARD, 'actor_not_named', name);
  else if (!textOf('actor').some((t) => containsName(t, name))
    && !(textOf('actor').some((t) => /^(?:the company|the organization|the practice|it)\b/i.test(t))
      && textOf('eventStatement').some((t) => containsName(t, name))
      && (located.actor || []).some((a) => (located.eventStatement || []).some((s) => Math.abs(a.paragraph - s.paragraph) === 1)))) {
    add(HARD, 'actor_name_not_in_actor_quote');
  }
  if (!BUYER_ROLES.includes(event.actor.role)) add(HARD, 'actor_role_not_buyer', event.actor.role);

  // Event statement: category verb present, actor linked to it.
  const cue = CATEGORY_CUES[event.category];
  const statementTexts = textOf('eventStatement');
  const factTexts = event.observedFacts.flatMap((_, i) => textOf(`fact:${i}`));
  if (!statementTexts.some((t) => cue.test(t))) add(HARD, 'event_verb_not_in_statement_quote', event.category);
  const assertive = [...statementTexts, ...factTexts];
  if (assertive.some((t) => NEGATED_EVENT.test(t))) add(HARD, 'event_negated_in_source');
  else if (assertive.some((t) => UNCONFIRMED_EVENT.test(t)) && !statementTexts.some((t) => FUTURE_ANNOUNCEMENT.test(t))) {
    add(SOFT, 'event_not_confirmed_in_source');
  }
  if (event.category === 'hiring_shortage' && ![...statementTexts, ...factTexts].some((t) => HIRING_SCOPE.test(t))) {
    add(HARD, 'hiring_scope_not_custodial');
  }
  const stmtPara = (located.eventStatement || []).map((r) => r.paragraph);
  const actorPara = (located.actor || []).map((r) => r.paragraph);
  const linked = statementTexts.some((t) => containsName(t, name))
    || actorPara.some((a) => stmtPara.some((s) => Math.abs(a - s) <= 1));
  if (stmtPara.length && actorPara.length && !linked) add(HARD, 'actor_not_linked_to_event');

  // The actor must be the grammatical subject of the event verb when both are
  // in one quote ("X opened ..."), not a party mentioned after it ("... replacing X").
  const withName = statementTexts.filter((t) => containsName(t, name));
  // A nearby landlord or co-tenant is not the opener named in the cited
  // sentence. Adjacency alone must not transfer the event to that party.
  if (event.category === 'opening_or_expansion' && statementTexts.some((t) => {
    const namedOpener = t.match(/\b([A-Z][A-Za-z&'.-]*(?:\s+[A-Z][A-Za-z&'.-]*){0,4})\s+(?:opened|opens|launched|expanded)\b/);
    return namedOpener && !GENERIC_ACTOR.test(namedOpener[1]) && nameKey(namedOpener[1]) !== nameKey(name);
  })) add(SOFT, 'actor_not_subject_of_event');
  if (withName.length) {
    const subjectFirst = withName.some((t) => {
      const p = ` ${plain(t)} `;
      const at = p.indexOf(` ${nameKey(name)} `);
      const m = cue.exec(plain(t));
      return at >= 0 && (!m || at <= m.index + 1);
    });
    const explicitHandover = event.category === 'construction_turnover_or_occupancy'
      && withName.some((t) => /\b(?:turned|handed)\s+(?:the\s+\w+\s+)?(?:over|to)\b/i.test(t))
      && textOf('actor').some((t) => containsName(t, name) && /\b(?:operat\w*|mov\w*\s+in|occup\w*)\b/i.test(t));
    const citedOperator = event.category === 'regulatory_or_compliance'
      && withName.some((t) => new RegExp(`\\b(?:cited|ordered)\\b[^.]{0,180}\\b${name.replace(/[.*+?^${}()|[\]\\]/g, '\\$&')}\\b`, 'i').test(t))
      && textOf('actor').some((t) => containsName(t, name) && /\b(?:plant|facility|operator|company)\b/i.test(t));
    if (!subjectFirst && !explicitHandover && !citedOperator) add(SOFT, 'actor_not_subject_of_event');
  }
  if (event.actor.role === 'facility_owner_or_operator'
    && event.category === 'opening_or_expansion'
    && statementTexts.some((t) => /\b(?:office|suite|practice)\s+in\s+(?:the|a)\s+[^.]{1,80}\bbuilding\b/i.test(t))
    && source.paragraphs.some((p) => /\b(?:same building|another tenant|other tenant)\b[^.]{0,120}\blease\b/i.test(p.text))
    && !textOf('actor').some((t) => /\b(?:owns?|owned|operates?|operated)\s+(?:the|this)\s+[^.]{0,80}\bbuilding\b/i.test(t))) {
    add(SOFT, 'actor_role_unproven_in_shared_building');
  }
  if (event.category === 'opening_or_expansion' && !statementTexts.some((t) => containsName(t, name))) {
    const context = contextOf('eventStatement').join(' ');
    if (new RegExp(`\\b${name.replace(/[.*+?^${}()|[\]\\]/g, '\\$&')}\\b[^.]{0,160}\\b(?:leased|leases|developed)\\b`, 'i').test(context)
      && /\b(?:to|tenant)\s+[A-Z][A-Za-z ]{2,},?\s+(?:which\s+)?opened\b/i.test(context)) {
      add(SOFT, 'actor_is_landlord_not_operator');
    } else if (contextOf('eventStatement').some((t) => containsName(t, name)
      && !cue.test(t.slice(t.toLowerCase().indexOf(name.toLowerCase()) + name.length)))) {
      add(SOFT, 'actor_not_subject_of_event');
    }
  }
  if (event.category === 'opening_or_expansion'
    && allParagraphText('eventStatement').some((t) => new RegExp(`${name.replace(/[.*+?^${}()|[\]\\]/g, '\\$&')}\\s+announced\\s+that\\s+(?:its|the)\\s+subsidiary\\s*,`, 'i').test(t))) {
    add(SOFT, 'actor_is_parent_announcer');
  }
  if (CONTRACTOR_NAME.test(name)) add(SOFT, 'actor_name_suggests_contractor');
  if (event.category === 'construction_turnover_or_occupancy'
    && !statementTexts.some((t) => OWNERSHIP_SIGNAL.test(t)) && !textOf('actor').some((t) => OWNERSHIP_SIGNAL.test(t))) {
    add(SOFT, 'completion_without_ownership_signal');
  }

  // Contractor / vendor confusion, checked in the paragraphs around the event.
  if (stmtPara.length || actorPara.length) {
    const around = [...stmtPara, ...actorPara];
    const lo = Math.max(0, Math.min(...around) - 1);
    const hi = Math.min(source.paragraphs.length - 1, Math.max(...around) + 1);
    let adjacent = false;
    let present = false;
    for (let p = lo; p <= hi; p += 1) {
      const text = source.paragraphs[p].text;
      for (const m of text.matchAll(new RegExp(CONTRACTOR_CUE.source, 'gi'))) {
        present = true;
        const win = text.slice(Math.max(0, m.index - 80), m.index + m[0].length + 80);
        if (containsName(win, name)) adjacent = true;
      }
    }
    if (adjacent) add(HARD, 'actor_resembles_contractor');
    else if (present) add(SOFT, 'contractor_language_in_context');
  }

  // A lease that assigns janitorial work to the landlord cannot establish the
  // occupant as the cleaning buyer, even when the opening itself is verified.
  if (event.actor.role === 'tenant_or_occupant'
    && source.paragraphs.some((p) => /\b(?:under\s+the\s+lease|lease\s+(?:includes|covers))\b/i.test(p.text))
    && source.paragraphs.some((p) => /\b(?:landlord|lessor|building\s+owner)\b.{0,100}\b(?:provides|covers|includes|supplies)\b.{0,80}\b(?:janitorial|cleaning)\b/i.test(p.text))) {
    add(SOFT, 'cleaning_bundled_in_lease');
  }

  // Facility
  const anchor = FACILITY_ANCHORS[event.facility.kind];
  if (!textOf('facility').some((t) => anchor.test(t)) && !statementTexts.some((t) => anchor.test(t))) {
    add(HARD, 'facility_kind_not_in_quote', event.facility.kind);
  }

  // Place
  const city = SERVICE_CITIES.find((c) => c.toLowerCase() === event.place.city.toLowerCase());
  if (!city) add(HARD, 'city_not_in_service_territory', event.place.city);
  else {
    if (!isNhToken(event.place.state)) add(HARD, 'place_state_not_nh', event.place.state);
    const cited = [...textOf('place'), ...statementTexts, ...textOf('actor'), ...textOf('facility'),
      ...contextOf('eventStatement'), ...contextOf('actor')];
    if (!cited.some((t) => wordRe(city).test(t))) add(HARD, 'city_not_in_cited_quotes');
    const scanned = [...cited, ...allParagraphText('place'), ...allParagraphText('eventStatement')];
    if (scanned.some((t) => followingPlaces(t, city).some((p) => p.kind === 'other'))) add(HARD, 'place_in_other_state');
    const stateSupported = cited.some((t) => followingPlaces(t, city).some((p) => p.kind === 'nh'))
      || cited.some((t) => wordRe(city).test(t) && /\b(?:NH|N\.H\.|New Hampshire)\b/.test(t));
    if (!stateSupported) add(HARD, 'place_state_unsupported');
    const others = SERVICE_CITIES.filter((c) => c !== city
      && [...statementTexts, ...textOf('place')].some((t) =>
        new RegExp(`\\b(?:in|at|near|and)\\s+${c}\\b|\\b${c}\\s*,\\s*(?:NH|N\\.H\\.|New Hampshire)\\b`, 'i').test(t)));
    if (others.length) add(SOFT, 'multiple_service_cities', others.join(','));
  }

  // Date
  const dateTexts = textOf('eventDate');
  const { value: dateValue, basis } = event.eventDate;
  const today = now.toISOString().slice(0, 10);
  if (basis === 'not_stated') {
    if (dateValue) add(HARD, 'date_value_without_basis');
    add(SOFT, 'event_date_missing');
  } else if (basis === 'relative_to_publication') {
    add(SOFT, 'event_date_relative');
  } else if (!dateValue) {
    add(HARD, 'date_value_missing');
  } else {
    let derivable = false;
    if (basis === 'stated_in_source') {
      const found = extractDatesFromText(dateTexts.join(' \n '));
      derivable = found.includes(dateValue);
      if (!derivable) add(HARD, 'date_not_in_quote');
      if (derivable && new Set(found).size > 1) add(SOFT, 'date_quote_ambiguous');
    } else if (basis === 'month_day_with_publication') {
      if (!publication.verified) add(HARD, 'publication_date_unverified');
      else {
        const py = Number(publication.value.slice(0, 4));
        const pubIso = publication.value;
        const candidates = monthDays(dateTexts.join(' \n ')).map(({ month, day }) => {
          let y = py;
          if (iso(y, month, day) > pubIso && !FUTURE_ANNOUNCEMENT.test(statementTexts.join(' '))) y -= 1;
          return iso(y, month, day);
        });
        derivable = candidates.includes(dateValue);
        if (!derivable) add(HARD, 'date_year_not_derivable');
        if (new Set(candidates).size > 1) add(SOFT, 'date_quote_ambiguous');
      }
    }
    if (derivable) {
      const inStatement = extractDatesFromText(statementTexts.join(' \n ')).includes(dateValue);
      const eventDateQuotes = dateTexts.filter((t) => extractDatesFromText(t).includes(dateValue)
        || (basis === 'month_day_with_publication' && monthDays(t).some(({ month, day }) => dateValue.slice(5) === iso(2000, month, day).slice(5))));
      if (eventDateQuotes.length && eventDateQuotes.every((t) => PUBLICATION_THEN_DATE.test(t)) && !inStatement) {
        add(HARD, 'date_is_publication_date');
      } else if (publication.value === dateValue && !inStatement && basis === 'stated_in_source') {
        add(HARD, 'date_is_publication_date');
      }
      const fresh = classifyFreshness([dateValue], { now, maxAgeDays: opts.maxAgeDays });
      if (fresh.status === 'stale') add(HARD, 'event_date_stale', dateValue);
      else if (dateValue > today && !FUTURE_ANNOUNCEMENT.test(statementTexts.join(' '))) add(HARD, 'event_date_not_current', dateValue);
    }
  }

  // Evidence span
  const paras = Object.entries(spans).filter(([k]) => !k.startsWith('fact:')).flatMap(([, v]) => v.map((s) => s.paragraph));
  if (paras.length && Math.max(...paras) - Math.min(...paras) > opts.maxParagraphSpan) add(HARD, 'evidence_dispersed');

  // Observed facts and statement text must be supported by their own quotes.
  const linkedDateSupport = (located.eventDate || []).filter((hit) => stmtPara.some((p) =>
    p === hit.paragraph || (Math.abs(p - hit.paragraph) === 1
      && /^(?:the\s+facility|the\s+company|it)\b/i.test(source.paragraphs[hit.paragraph].text))));
  const statementSupport = [...contextOf('eventStatement'), ...contextOf('actor'), ...contextOf('facility'), ...contextOf('place'),
    ...linkedDateSupport.map((hit) => sentenceContext(source, hit))].join(' ');
  const stmtMissing = groundingProblem(event.eventStatement.text, statementSupport);
  if (stmtMissing) add(HARD, 'event_statement_not_supported_by_quotes', stmtMissing.join('|'));
  event.observedFacts.forEach((f, i) => {
    const own = located[`fact:${i}`] || [];
    const localDateline = (located.place || []).filter((p) => own.some((fhit) => fhit.paragraph === p.paragraph));
    const support = [...contextOf(`fact:${i}`), ...localDateline.map((p) => sentenceContext(source, p))].join(' ');
    const missing = groundingProblem(f.statement, support);
    if (missing) add(HARD, 'observed_fact_not_supported_by_quotes', `${f.id}:${missing.join('|')}`);
  });

  // Derived conclusions: advisory only, never evidence.
  const basisSupport = [event.eventStatement.text, ...event.observedFacts.map((f) => f.statement), statementSupport, ...factTexts].join(' ');
  const knownIds = new Set(['statement', ...event.observedFacts.map((f) => f.id)]);
  const derivedConclusions = [];
  const rejectedConclusions = [];
  for (const c of event.derivedConclusions) {
    const unknown = c.basisFactIds.filter((id) => !knownIds.has(id));
    if (!c.basisFactIds.length || unknown.length) { rejectedConclusions.push({ statement: c.statement, reason: 'conclusion_basis_missing' }); continue; }
    const ungrounded = groundingProblem(c.statement, basisSupport);
    if (ungrounded) { rejectedConclusions.push({ statement: c.statement, reason: 'ungrounded_conclusion', detail: ungrounded.join('|') }); continue; }
    derivedConclusions.push({ statement: c.statement, basisFactIds: c.basisFactIds, status: 'derived_not_evidence' });
  }

  // Uncertainty, missing evidence, contradictions, confidence: fail toward investigation.
  for (const u of event.uncertainties) if (u.blocking) add(SOFT, `blocking_uncertainty:${u.kind}`);
  for (const m of event.missingEvidence) {
    // Source provenance is established by the retriever, not the model. A
    // facility name is optional for a district-wide custodial shortage.
    if (m === 'source_attribution'
      || (m === 'facility' && textOf('facility').some((t) => anchor.test(t)))) continue;
    if (m !== 'other') add(SOFT, `missing_evidence:${m}`);
  }
  if (event.contradictions.length) add(SOFT, 'contradiction_reported');
  if (event.confidence < opts.minConfidence) add(SOFT, 'low_confidence');
  if (['vendor_marketing', 'job_or_directory_listing'].includes(reading.documentType)) add(HARD, 'document_type_not_event_source', reading.documentType);

  if (ctx.instructionLike) add(SOFT, 'source_contains_instructions');
  const status = reasons.some((r) => r.severity === HARD) ? 'rejected'
    : reasons.some((r) => r.severity === SOFT) ? 'needs_investigation' : 'verified';
  const fullSource = source.paragraphs.map((p) => p.text).join(' ');
  const terminal = reasons.some((r) => !REPAIRABLE.has(r.code) && !r.code.startsWith('missing_evidence:')
    && !r.code.startsWith('blocking_uncertainty:'))
    || Boolean(groundingProblem(event.eventStatement.text, fullSource))
    || event.observedFacts.some((fact) => Boolean(groundingProblem(fact.statement, fullSource)));
  const out = {
    id: event.id,
    status,
    reasons,
    category: event.category,
    claim: { organizationName: name, city: event.place.city, state: event.place.state, eventDate: dateValue, facilityKind: event.facility.kind, role: event.actor.role },
    spans,
    derivedConclusions,
    rejectedConclusions,
    recovery: status === 'verified' ? null : {
      kind: terminal ? 'terminal' : 'recoverable',
      deficiencies: reasons.map((r) => r.code),
    },
    unresolvedMetadata: event.missingEvidence.filter((m) => m === 'source_attribution'
      || (m === 'facility' && event.category === 'hiring_shortage' && event.facility.kind === 'school')),
    followUp: event.followUp.filter((f) => f.action !== 'none'),
    observation: null,
  };
  if (status === 'verified') {
    out.observation = {
      organizationName: name,
      facilityLocation: `${city}, NH`,
      eventDate: dateValue,
      excerpt: (located.eventStatement[0] || {}).text || null,
      primaryTriggerCategory: event.category,
      facilityKind: event.facility.kind,
      provenance: 'scout_evidence_reader_shadow',
    };
  }
  return out;
}

/**
 * @param {object} reading  validated reading (contracts.validateReading)
 * @param {string} pageText retrieved page text exactly as given to the reader
 * @param {{ now?: Date, minConfidence?: number, maxParagraphSpan?: number, maxAgeDays?: number }} [options]
 */
function verifyReading(reading, pageText, options = {}) {
  const opts = { ...DEFAULTS, ...options };
  const now = options.now instanceof Date ? options.now : new Date();
  const source = buildSourceText(pageText);
  const instructionLike = source.paragraphs.some((p) => INSTRUCTION_PATTERN.test(p.text));

  let publication = { value: null, verified: false, reasons: [] };
  if (reading.publicationDate.value) {
    const found = reading.publicationDate.quotes.map((q) => locateQuote(source, q));
    const texts = found.filter((f) => f.found).map((f) => f.text);
    const ok = found.length > 0 && found.every((f) => f.found)
      && extractDatesFromText(texts.join(' \n ')).includes(reading.publicationDate.value);
    publication = { value: reading.publicationDate.value, verified: ok, reasons: ok ? [] : ['publication_date_not_in_quote'] };
  }

  const events = reading.events.map((e) => verifyEvent(e, { source, reading, publication, now, opts, instructionLike }));
  const verified = events.filter((e) => e.status === 'verified');
  return {
    status: verified.length ? 'verified_events' : 'no_verified_events',
    shadow: true,
    admissionEligible: false,
    source: { paragraphs: source.paragraphs.length, instructionLikeText: instructionLike, modelReportedInstructions: reading.sourceContainsInstructions },
    publicationDate: publication,
    events,
    counts: {
      verified: verified.length,
      needsInvestigation: events.filter((e) => e.status === 'needs_investigation').length,
      rejected: events.filter((e) => e.status === 'rejected').length,
    },
  };
}

module.exports = { DEFAULTS, INSTRUCTION_PATTERN, verifyReading, followingPlaces, nameKey, containsName, groundingProblem };
