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
const axios = require('axios');
const { stripHtml, extractDatesFromText } = require('./anchorTriggerEventSourcePage');
const guard = require('./anchorProcurementNetworkGuard');

const FETCH_TIMEOUT_MS = 8000;
const MAX_REDIRECT_HOPS = 2;
const REDIRECT_STATUSES = new Set([301, 302, 303, 307, 308]);
const MIN_PAGE_TEXT = 80;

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

function comparableUrl(url) {
  try {
    const u = new URL(url);
    u.hash = '';
    return `${u.protocol}//${u.hostname.toLowerCase()}${u.pathname.replace(/\/+$/, '')}${u.search}`;
  } catch { return null; }
}

/**
 * Is this URL an approved issuer's procurement page? Pure and offline. Registry entries list exact
 * hosts and procurement path patterns; nothing is matched by suffix or parent domain.
 */
function authorityFor(url, allowlist = authorityConfig.getAuthorityAllowlist()) {
  if (!allowlist.length) return { ok: false, reason: 'authority_allowlist_not_approved' };
  const forbidden = guard.forbiddenUrlReason(url);
  if (forbidden) return { ok: false, reason: forbidden };
  const parsed = new URL(url);
  const host = parsed.hostname.toLowerCase();
  const entry = allowlist.find((row) => (row.hosts || []).includes(host));
  if (!entry) return { ok: false, reason: 'host_not_authoritative', host };
  const patterns = entry.pathPatterns || [];
  if (!patterns.some((src) => new RegExp(src).test(parsed.pathname))) {
    return { ok: false, reason: 'path_not_procurement_page', host };
  }
  return { ok: true, entry, host };
}

// Eastern-time handling for same-day cutoffs (New Hampshire).
const ET = 'America/New_York';
function dayInZone(instant, timeZone) {
  return new Intl.DateTimeFormat('en-CA', { timeZone, year: 'numeric', month: '2-digit', day: '2-digit' }).format(instant);
}
function easternInstant(dateIso, hour, minute) {
  const [y, m, d] = dateIso.split('-').map(Number);
  const guess = Date.UTC(y, m - 1, d, hour, minute);
  const parts = new Intl.DateTimeFormat('en-US', { timeZone: ET, timeZoneName: 'shortOffset' }).formatToParts(new Date(guess));
  const off = (parts.find((p) => p.type === 'timeZoneName')?.value || 'GMT-5').match(/GMT([+-]\d+)(?::(\d+))?/);
  const minutes = off ? (Number(off[1]) * 60) + (Math.sign(Number(off[1])) * Number(off[2] || 0)) : -300;
  return guess - (minutes * 60 * 1000);
}

/** Explicit clock time AND Eastern zone in a deadline value, e.g. "3:00 PM ET". Otherwise null. */
function explicitCutoff(value, dateIso) {
  const zone = /\b(?:E[SD]?T|Eastern(?:\s+(?:Standard|Daylight))?\s+Time|Eastern)\b/i.test(value);
  const m = String(value).match(/\b(1[0-2]|0?[1-9])(?::([0-5]\d))?\s*([ap])\.?m\b\.?/i) || null;
  const noon = /\bnoon\b/i.test(value) ? { h: 12, mi: 0 } : null;
  const m24 = String(value).match(/\b([01]\d|2[0-3]):([0-5]\d)\b(?!\s*[ap]\.?m)/i);
  let time = null;
  if (m) time = { h: (Number(m[1]) % 12) + (m[3].toLowerCase() === 'p' ? 12 : 0), mi: Number(m[2] || 0) };
  else if (noon) time = noon;
  else if (m24) time = { h: Number(m24[1]), mi: Number(m24[2]) };
  if (!zone || !time) return null;
  return easternInstant(dateIso, time.h, time.mi);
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

  const deadlineValues = labelledValues(lines, LABELS.deadline);
  const deadlineDates = distinct(deadlineValues.flatMap((v) => extractDatesFromText(v)));
  if (!deadlineDates.length) return reject('evidence_extraction', 'deadline_missing');
  if (deadlineDates.length > 1) return reject('evidence_extraction', 'deadline_ambiguous');
  const deadline = deadlineDates[0];
  // The gate compares against the UTC date; the issuer's day is Eastern. Use the later of the two so a
  // deadline is never accepted on the strength of the earlier calendar day.
  const nowDate = new Date(now);
  const floorDay = [dayInZone(nowDate, ET), nowDate.toISOString().slice(0, 10)].sort().pop();
  if (deadline < floorDay) return reject('evidence_extraction', 'deadline_passed', { detail: deadline });
  if (deadline === floorDay) {
    // A same-day deadline is ambiguous unless the page states an explicit clock time AND zone, and
    // that cutoff has not passed.
    const cutoffs = [...new Set(deadlineValues.filter((v) => extractDatesFromText(v).includes(deadline))
      .map((v) => explicitCutoff(v, deadline)).filter((n) => Number.isFinite(n)))];
    if (cutoffs.length !== 1) return reject('evidence_extraction', 'deadline_same_day_unverified');
    if (cutoffs[0] <= nowDate.getTime()) return reject('evidence_extraction', 'deadline_passed', { detail: 'same_day_cutoff_passed' });
  }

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

async function defaultFetchOnce(url) {
  const response = await axios.get(url, {
    timeout: FETCH_TIMEOUT_MS,
    maxContentLength: 1_500_000,
    maxRedirects: 0, // redirects are followed by us, one validated hop at a time
    httpsAgent: guard.guardedHttpsAgent(), // refuses private addresses at connect time
    headers: { 'User-Agent': 'PulseforgeTriggerResearch/1.0' },
    validateStatus: () => true,
  });
  return {
    status: response.status,
    location: response.headers?.location || null,
    text: typeof response.data === 'string' ? response.data : JSON.stringify(response.data || ''),
  };
}

/**
 * Retrieve an official page, validating EVERY redirect destination against the registry and the
 * network guard BEFORE it is requested. `fetchOnce(url)` performs one request with redirects off and
 * returns `{ status, location?, text }`.
 */
async function fetchOfficialPage(url, { allowlist, fetchOnce = defaultFetchOnce, maxHops = MAX_REDIRECT_HOPS } = {}) {
  const observedAt = new Date().toISOString();
  let current = url;
  const chain = [];
  for (let hop = 0; hop <= maxHops; hop += 1) {
    const authority = authorityFor(current, allowlist);
    if (!authority.ok) {
      return { status: 'refused', reason: hop === 0 ? authority.reason : 'redirect_not_authoritative', detail: authority.reason, host: authority.host || null, chain, observedAt };
    }
    let response;
    try {
      response = await fetchOnce(current);
    } catch (err) {
      return { status: 'inaccessible', httpStatus: null, reason: err.code || 'fetch_failed', chain, observedAt };
    }
    chain.push({ url: current, status: response.status });
    if (REDIRECT_STATUSES.has(Number(response.status))) {
      if (!response.location) return { status: 'inaccessible', httpStatus: response.status, reason: 'redirect_without_location', chain, observedAt };
      try { current = new URL(response.location, current).toString(); } catch {
        return { status: 'refused', reason: 'redirect_not_authoritative', detail: 'location_invalid', chain, observedAt };
      }
      continue;
    }
    if (!(response.status >= 200 && response.status < 300)) {
      return { status: 'inaccessible', httpStatus: response.status, reason: null, chain, observedAt };
    }
    const pageText = stripHtml(response.text || '');
    if (!pageText || pageText.length < MIN_PAGE_TEXT) {
      return { status: 'inaccessible', httpStatus: response.status, reason: 'insufficient_page_text', chain, observedAt };
    }
    return { status: 'retrieved', httpStatus: response.status, pageText: pageText.slice(0, 12000), finalUrl: current, chain, observedAt };
  }
  return { status: 'refused', reason: 'too_many_redirects', chain, observedAt };
}

/**
 * Verify one official solicitation URL. Authority is checked before any fetch and again before every
 * redirect hop; the page actually read (the final URL) becomes the evidence URL.
 */
async function verifyProcurementPage(officialUrl, opts = {}) {
  const allowlist = opts.allowlist || authorityConfig.getAuthorityAllowlist();
  const now = opts.now || new Date();
  const first = authorityFor(officialUrl, allowlist);
  if (!first.ok) return reject('preliminary_screening', first.reason, { host: first.host || null });

  const page = await fetchOfficialPage(officialUrl, { allowlist, fetchOnce: opts.fetchOnce || opts.fetchPage });
  if (page.status === 'refused') {
    return reject('preliminary_screening', page.reason, { host: page.host || null, detail: page.detail || null });
  }
  if (page.status !== 'retrieved') {
    return reject('source_retrieval', 'source_page_inaccessible', {
      detail: page.reason || (page.httpStatus != null ? `http_${page.httpStatus}` : 'no_response'),
      httpStatus: page.httpStatus ?? null,
    });
  }
  const finalAuthority = authorityFor(page.finalUrl, allowlist);
  if (!finalAuthority.ok) {
    return reject('evidence_extraction', 'final_url_not_authoritative', { httpStatus: page.httpStatus, detail: finalAuthority.reason });
  }

  const extracted = extractProcurementFields(page.pageText, { allowlistEntry: finalAuthority.entry, now });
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
      verification: {
        host: finalAuthority.host, authorityKind: finalAuthority.entry.kind, authorityId: finalAuthority.entry.id,
        redirected: comparableUrl(page.finalUrl) !== comparableUrl(officialUrl), observedAt: page.observedAt,
      },
    },
  };
}

module.exports = {
  CLEANING_SCOPE,
  ET,
  MAX_REDIRECT_HOPS,
  REDIRECT_STATUSES,
  dayInZone,
  easternInstant,
  comparableUrl,
  authorityFor,
  fetchOfficialPage,
  extractProcurementFields,
  verifyProcurementPage,
};
