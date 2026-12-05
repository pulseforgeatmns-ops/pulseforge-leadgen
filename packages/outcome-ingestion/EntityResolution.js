'use strict';

/**
 * Deterministic tenant-scoped subject resolution.
 * AMBIGUOUS / NOT_FOUND never mutate. No fuzzy authoritative match.
 */

const {
  RESOLUTION_STATUS,
  SUBJECT_KIND,
  ENTITY_TYPE,
} = require('./types');

function asText(value) {
  return value == null ? '' : String(value).trim();
}

function normalizeKey(value) {
  return asText(value).toLowerCase().replace(/\s+/g, ' ');
}

function candidateKey(candidate) {
  return `${candidate.entityType}:${candidate.entityId}`;
}

function uniqueCandidates(list) {
  const out = [];
  const seen = new Set();
  for (const item of list || []) {
    const key = candidateKey(item);
    if (!item?.entityId || seen.has(key)) continue;
    seen.add(key);
    out.push(item);
  }
  return out;
}

function buildCandidate({
  entityType,
  entityId,
  label,
  evidence = [],
  attribution = null,
  currentLifecycle = null,
  prospectId = null,
  opportunityId = null,
  companyId = null,
  walkthroughActionId = null,
  jobId = null,
  location = null,
  source = null,
}) {
  return {
    entityType,
    entityId: asText(entityId),
    label: asText(label) || asText(entityId),
    evidence: [...evidence],
    attribution,
    currentLifecycle,
    prospectId: prospectId || null,
    opportunityId: opportunityId || null,
    companyId: companyId || null,
    walkthroughActionId: walkthroughActionId || null,
    jobId: jobId || null,
    location: location || null,
    source: source || null,
  };
}

function textTokens(text) {
  return normalizeKey(text).split(/[^a-z0-9]+/).filter(Boolean);
}

/**
 * Exact / deterministic match helpers — never score-fuzzy.
 * A text reference matches when every significant token appears as an
 * exact token in the candidate label/location/source fields, AND at least
 * one distinctive token (≥3 chars or a known location word) matches a
 * dedicated field (label or location). Multiple remaining matches → AMBIGUOUS.
 */
function candidateMatchesText(candidate, subject) {
  const query = normalizeKey(subject.text);
  if (!query) return false;

  const haystacks = [
    normalizeKey(candidate.label),
    normalizeKey(candidate.location),
    normalizeKey(candidate.source),
    normalizeKey(candidate.evidence?.map((e) => e.value).join(' ')),
  ].filter(Boolean);

  // Exact full-string equality on label or location is always deterministic.
  if (haystacks.some((h) => h === query)) return true;

  const queryTokens = textTokens(query);
  if (!queryTokens.length) return false;

  const allTokens = new Set(
    haystacks.flatMap((h) => textTokens(h))
  );

  // Every query token must appear exactly in the candidate token set.
  if (!queryTokens.every((t) => allTokens.has(t))) return false;

  // Require at least one distinctive token match against label or location
  // so generic words alone cannot authoritatively resolve.
  const distinctive = queryTokens.filter((t) => t.length >= 3);
  if (!distinctive.length) return false;

  const labelLoc = new Set([
    ...textTokens(candidate.label),
    ...textTokens(candidate.location),
  ]);
  return distinctive.some((t) => labelLoc.has(t));
}

function filterByHints(candidates, hints = {}) {
  let list = candidates;
  if (hints.location) {
    const loc = normalizeKey(hints.location);
    const narrowed = list.filter((c) => normalizeKey(c.location).includes(loc)
      || normalizeKey(c.label).includes(loc));
    // Only narrow when it still leaves ≥1; empty after hint means keep prior set
    // so NOT_FOUND is decided by the primary query, not a contradictory hint.
    if (narrowed.length) list = narrowed;
  }
  if (hints.source) {
    const src = normalizeKey(hints.source);
    const narrowed = list.filter((c) => normalizeKey(c.source).includes(src)
      || (c.attribution && normalizeKey(c.attribution.leadSource).includes(src))
      || (c.attribution && normalizeKey(c.attribution.source).includes(src)));
    if (narrowed.length) list = narrowed;
  }
  if (hints.companyName) {
    const name = normalizeKey(hints.companyName);
    const narrowed = list.filter((c) => normalizeKey(c.label).includes(name));
    if (narrowed.length) list = narrowed;
  }
  if (hints.contactName) {
    const name = normalizeKey(hints.contactName);
    const narrowed = list.filter((c) => normalizeKey(c.label).includes(name));
    if (narrowed.length) list = narrowed;
  }
  return list;
}

function canonicalTypeForSubjectKind(kind) {
  if (kind === SUBJECT_KIND.PROSPECT_ID || kind === SUBJECT_KIND.LEAD) {
    return ENTITY_TYPE.PROSPECT;
  }
  if (kind === SUBJECT_KIND.OPPORTUNITY_ID) return ENTITY_TYPE.OPPORTUNITY;
  if (kind === SUBJECT_KIND.WALKTHROUGH_ACTION_ID) return ENTITY_TYPE.WALKTHROUGH_REQUEST;
  if (kind === SUBJECT_KIND.COMPANY_ID) return ENTITY_TYPE.COMPANY;
  if (kind === SUBJECT_KIND.JOB_ID) return ENTITY_TYPE.JOB;
  return null;
}

/**
 * When an exact id matches both the canonical row and linked satellites
 * (e.g. prospect_id hits the prospect AND a walkthrough that references it),
 * keep the canonical entity type. Satellite-only matches remain when the
 * canonical row is absent from the catalog.
 */
function preferCanonicalIdMatches(matches, subject) {
  if (!matches || matches.length <= 1) return matches || [];
  const preferredType = canonicalTypeForSubjectKind(subject.kind);
  if (!preferredType) return matches;
  const preferred = matches.filter((entity) => entity.entityType === preferredType);
  return preferred.length ? preferred : matches;
}

function resolveById(catalog, subject) {
  const id = asText(subject.id);
  if (!id) return [];

  const kind = subject.kind;
  const matches = (catalog.entities || []).filter((entity) => {
    if (asText(entity.entityId) !== id
      && asText(entity.prospectId) !== id
      && asText(entity.opportunityId) !== id
      && asText(entity.walkthroughActionId) !== id
      && asText(entity.jobId) !== id
      && asText(entity.companyId) !== id) {
      return false;
    }
    if (kind === SUBJECT_KIND.PROSPECT_ID || kind === SUBJECT_KIND.LEAD) {
      return entity.entityType === ENTITY_TYPE.PROSPECT || entity.prospectId === id;
    }
    if (kind === SUBJECT_KIND.OPPORTUNITY_ID) {
      return entity.entityType === ENTITY_TYPE.OPPORTUNITY || entity.opportunityId === id;
    }
    if (kind === SUBJECT_KIND.WALKTHROUGH_ACTION_ID) {
      return entity.entityType === ENTITY_TYPE.WALKTHROUGH_REQUEST
        || entity.walkthroughActionId === id;
    }
    if (kind === SUBJECT_KIND.COMPANY_ID) {
      return entity.entityType === ENTITY_TYPE.COMPANY || entity.companyId === id;
    }
    if (kind === SUBJECT_KIND.JOB_ID) {
      return entity.entityType === ENTITY_TYPE.JOB || entity.jobId === id;
    }
    return true;
  });
  return preferCanonicalIdMatches(matches, subject);
}

/**
 * @param {object} intent normalized OutcomeIntent
 * @param {object} catalog tenant-scoped entity catalog
 *   { tenantId, entities: Candidate[] }
 */
function resolveSubject(intent, catalog = {}) {
  const tenantId = Number(catalog.tenantId ?? intent.tenantId);
  if (Number(intent.tenantId) !== tenantId) {
    return {
      status: RESOLUTION_STATUS.NOT_FOUND,
      tenantId: intent.tenantId,
      candidates: [],
      matched: null,
      reason: 'tenant_catalog_mismatch',
    };
  }

  const entities = uniqueCandidates(catalog.entities || []);
  const subject = intent.subjectReference;
  let matches = [];

  if (subject.id) {
    matches = resolveById({ entities }, subject);
  } else if (subject.text) {
    matches = entities.filter((c) => candidateMatchesText(c, subject));
  }

  matches = filterByHints(matches, subject.hints || {});
  matches = uniqueCandidates(matches);

  if (matches.length === 0) {
    return {
      status: RESOLUTION_STATUS.NOT_FOUND,
      tenantId: intent.tenantId,
      candidates: [],
      matched: null,
      reason: 'no_deterministic_match',
    };
  }

  if (matches.length > 1) {
    return {
      status: RESOLUTION_STATUS.AMBIGUOUS,
      tenantId: intent.tenantId,
      candidates: matches,
      matched: null,
      reason: 'multiple_deterministic_candidates',
      operatorPrompt: 'Multiple records match this reference. Choose one candidate to continue.',
    };
  }

  return {
    status: RESOLUTION_STATUS.RESOLVED,
    tenantId: intent.tenantId,
    candidates: matches,
    matched: matches[0],
    reason: subject.id ? 'exact_id' : 'unique_deterministic_text',
  };
}

module.exports = {
  buildCandidate,
  candidateMatchesText,
  resolveSubject,
  uniqueCandidates,
  normalizeKey,
  preferCanonicalIdMatches,
  canonicalTypeForSubjectKind,
};
