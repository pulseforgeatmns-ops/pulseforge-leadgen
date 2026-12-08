'use strict';

/**
 * SPEC-SCOUT-P0-PROCUREMENT-001 — authoritative procurement page verifier.
 *
 * Turns one retrieved official solicitation page into a procurement record
 * with `statusAuthority: 'verified'` — or a bounded rejection. It reuses the
 * existing page retrieval (`fetchTriggerSourcePage`) and adds no provider. The
 * final qualification gate (`qualifiesActivePurchasing` /
 * `qualifiesByCategory`) is untouched and still decides; this module can only
 * decline to verify. Every field is read from an explicit label on the page;
 * nothing is inferred from a search snippet, a title, a URL or the host.
 */

const { SERVICE_CITIES } = require('../config/anchorTriggerEventTargeting');
const authorityConfig = require('../config/anchorProcurementAuthority');
const { fetchTriggerSourcePage, extractDatesFromText } = require('./anchorTriggerEventSourcePage');

// Same scope wording the final gate requires of `procurement.title`.
const CLEANING_SCOPE = /\b(?:janitorial|custodial|commercial cleaning)\b/i;
const OPEN_STATUS = /^(open|active|posted)(?:\s+for\s+(?:bids?|proposals?|submissions?|responses?|quotes?))?$/i;
const CLOSED_MARKER = new RegExp([
  '\\b(?:has|have)\\s+been\\s+(?:awarded|cancell?ed|closed|withdrawn|rescinded)\\b',
  '\\b(?:is|was)\\s+(?:now\\s+)?(?:awarded|cancell?ed|closed|expired|withdrawn)\\b',
  '\\bno\\s+longer\\s+(?:accepting|open|available)\\b',
  '\\bnotice\\s+of\\s+(?:award|intent\\s+to\\s+award|cancell?ation)\\b',
  '\\bawarded\\s+to\\b',
  '\\b(?:bid|proposal|submission)s?\\s+(?:period\\s+)?(?:has\\s+)?(?:closed|ended|expired)\\b',
].join('|'), 'i');

const LABELS = Object.freeze({
  solicitationId: ['solicitation (?:number|no\\.?|#|id)', '(?:bid|rfp|rfq|ifb|itb) (?:number|no\\.?|#)', 'reference (?:number|no\\.?)'],
  issuingOrganization: ['issuing (?:organization|agency|entity|department)', 'issued by', 'issuer', 'agency', 'buyer'],
  title: ['solicitation title', 'project title', 'title'],
  status: ['solicitation status', 'bid status', 'status'],
  deadline: ['submission deadline', 'proposals? due(?: date)?', 'bids? due(?: date)?', 'due date', 'closing date', 'response (?:due|deadline)', 'offers? due'],
  place: ['place of performance', 'performance location', 'work location', 'service location', 'location of (?:work|services)'],
  publication: ['(?:date )?(?:posted|published|issue date|issued)'],
});

function norm(value) {
  return String(value ?? '').replace(/\s+/g, ' ').trim();
}

function labelPattern(names) {
  return new RegExp(`^(?:${names.join('|')})\\s*[:\\-–]\\s*(.+)$`, 'i');
}

// Values after "Label: value" on one line, or a bare label line followed by its
// value on the next line (table layouts flatten to that).
function labelledValues(lines, names) {
  const inline = labelPattern(names);
  const bare = new RegExp(`^(?:${names.join('|')})\\s*:?$`, 'i');
  const out = [];
  lines.forEach((line, i) => {
    const m = line.match(inline);
    if (m && norm(m[1])) out.push(norm(m[1]));
    else if (bare.test(line) && lines[i + 1] && !labelPattern(Object.values(LABELS).flat()).test(lines[i + 1])) {
      out.push(norm(lines[i + 1]));
    }
  });
  return out;
}

function distinct(values) {
  return [...new Set(values.map((v) => v.toLowerCase()))];
}

function hostOf(url) {
  try {
    const parsed = new URL(url);
    return parsed.protocol === 'https:' ? parsed.hostname.toLowerCase() : null;
  } catch { return null; }
}

function comparableUrl(url) {
  try {
    const u = new URL(url);
    u.hash = '';
    return `${u.protocol}//${u.hostname.toLowerCase()}${u.pathname.replace(/\/+$/, '')}${u.search}`;
  } catch { return null; }
}

function authorityFor(url, allowlist = authorityConfig.getAuthorityAllowlist()) {
  const host = hostOf(url);
  if (!allowlist.length) return { ok: false, reason: 'authority_allowlist_not_approved' };
  if (!host) return { ok: false, reason: 'official_url_not_https' };
  const entry = allowlist.find((row) => host === row.host || host.endsWith(`.${row.host}`));
  return entry ? { ok: true, entry, host } : { ok: false, reason: 'host_not_authoritative', host };
}

function today(now) {
  return new Date(now).toISOString().slice(0, 10);
}

function reject(stage, reason, extra = {}) {
  return { verified: false, stage, reason, ...extra };
}

/** Field extraction from retrieved page text. Pure; no network. */
function extractProcurementFields(pageText, { allowlistEntry = null, now = new Date() } = {}) {
  const lines = String(pageText || '').split('\n').map(norm).filter(Boolean);

  const closed = lines.find((line) => CLOSED_MARKER.test(line));
  const statuses = distinct(labelledValues(lines, LABELS.status));
  if (!statuses.length) return reject('evidence_extraction', 'status_not_stated');
  if (statuses.length > 1) return reject('evidence_extraction', 'status_ambiguous');
  const statusMatch = statuses[0].match(OPEN_STATUS);
  if (!statusMatch) {
    return reject('evidence_extraction', /awarded|cancell?ed|closed|expired|withdrawn|rescinded/i.test(statuses[0])
      ? 'status_closed' : 'status_not_explicitly_open');
  }
  if (closed) return reject('evidence_extraction', 'closed_marker_present', { detail: closed.slice(0, 120) });

  const ids = distinct(labelledValues(lines, LABELS.solicitationId))
    .filter((id) => /^[a-z0-9][a-z0-9\-_/.]{3,39}$/i.test(id));
  if (!ids.length) return reject('evidence_extraction', 'solicitation_id_missing');
  if (ids.length > 1) return reject('evidence_extraction', 'solicitation_id_ambiguous');

  const issuers = distinct(labelledValues(lines, LABELS.issuingOrganization))
    .filter((v) => v.length >= 3 && v.length <= 120 && /[a-z]/i.test(v));
  if (!issuers.length) return reject('evidence_extraction', 'issuing_organization_missing');
  if (issuers.length > 1) return reject('evidence_extraction', 'issuing_organization_ambiguous');
  const issuer = labelledValues(lines, LABELS.issuingOrganization).find((v) => v.toLowerCase() === issuers[0]);
  if (allowlistEntry?.issuerPattern && !new RegExp(allowlistEntry.issuerPattern, 'i').test(issuer)) {
    return reject('evidence_extraction', 'issuer_not_consistent_with_domain');
  }

  const titles = labelledValues(lines, LABELS.title);
  const title = titles.find((t) => CLEANING_SCOPE.test(t));
  if (!title) return reject('evidence_extraction', 'scope_not_janitorial_or_custodial');

  const deadlineDates = distinct(labelledValues(lines, LABELS.deadline).flatMap((v) => extractDatesFromText(v)));
  if (!deadlineDates.length) return reject('evidence_extraction', 'deadline_missing');
  if (deadlineDates.length > 1) return reject('evidence_extraction', 'deadline_ambiguous');
  const deadline = deadlineDates[0];
  if (deadline < today(now)) return reject('evidence_extraction', 'deadline_passed', { detail: deadline });

  const places = labelledValues(lines, LABELS.place);
  if (!places.length) return reject('evidence_extraction', 'place_of_performance_missing');
  const cityHits = distinct(places.flatMap((value) => SERVICE_CITIES.filter((city) => (
    new RegExp(`\\b${city}\\b,?\\s*(?:NH|N\\.H\\.|New Hampshire)\\b`, 'i').test(value)))));
  if (cityHits.length > 1) return reject('evidence_extraction', 'place_of_performance_multiple');
  if (!cityHits.length) return reject('evidence_extraction', 'place_out_of_territory', { detail: places[0].slice(0, 80) });
  const city = SERVICE_CITIES.find((c) => c.toLowerCase() === cityHits[0]);

  const published = labelledValues(lines, LABELS.publication).flatMap((v) => extractDatesFromText(v))[0] || null;
  return {
    verified: true,
    fields: {
      solicitationId: labelledValues(lines, LABELS.solicitationId).find((v) => v.toLowerCase() === ids[0]),
      issuingOrganization: issuer,
      title,
      placeOfPerformance: `${city}, NH`,
      publicationDate: published,
      submissionDeadline: deadline,
      status: statusMatch[1].toLowerCase(),
    },
  };
}

/**
 * Verify one official solicitation URL. The authority check runs BEFORE any
 * fetch, so a non-authoritative host is never retrieved.
 */
async function verifyProcurementPage(officialUrl, opts = {}) {
  const allowlist = opts.allowlist || authorityConfig.getAuthorityAllowlist();
  const now = opts.now || new Date();
  const authority = authorityFor(officialUrl, allowlist);
  if (!authority.ok) return reject('preliminary_screening', authority.reason, { host: authority.host || null });

  const page = await fetchTriggerSourcePage(officialUrl, { fetchPage: opts.fetchPage });
  if (page.status !== 'retrieved') {
    return reject('source_retrieval', 'source_page_inaccessible', {
      detail: page.reason || (page.httpStatus != null ? `http_${page.httpStatus}` : 'no_response'),
      httpStatus: page.httpStatus ?? null,
    });
  }
  const finalAuthority = authorityFor(page.finalUrl, allowlist);
  if (!finalAuthority.ok) {
    return reject('evidence_extraction', 'final_url_not_authoritative', { httpStatus: page.httpStatus, detail: finalAuthority.host || null });
  }
  if (comparableUrl(page.finalUrl) !== comparableUrl(officialUrl)) {
    return reject('evidence_extraction', 'final_url_mismatch', { httpStatus: page.httpStatus });
  }

  const extracted = extractProcurementFields(page.pageText, { allowlistEntry: authority.entry, now });
  if (!extracted.verified) return { ...extracted, httpStatus: page.httpStatus };
  const f = extracted.fields;
  return {
    verified: true,
    httpStatus: page.httpStatus,
    record: {
      ...f,
      officialUrl: page.finalUrl,
      statusAuthority: 'verified',
      observedFacts: [
        `Solicitation ${f.solicitationId}: ${f.title}`,
        `Issued by ${f.issuingOrganization}; status ${f.status}; submissions due ${f.submissionDeadline}; place of performance ${f.placeOfPerformance}`,
      ],
      verification: { host: authority.host, authorityKind: authority.entry.kind, observedAt: page.observedAt },
    },
  };
}

module.exports = {
  CLEANING_SCOPE,
  authorityFor,
  extractProcurementFields,
  verifyProcurementPage,
};
