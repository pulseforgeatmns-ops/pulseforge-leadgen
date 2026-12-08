'use strict';

const axios = require('axios');

const DEFAULT_FETCH_TIMEOUT_MS = 8000;
const DEFAULT_MAX_AGE_DAYS = 540;

// Block-level boundaries (headings, paragraphs, list items, table rows, breaks)
// are kept as line breaks. Flattening them into spaces ran an unpunctuated
// headline, dateline or navigation label into the first sentence of the body,
// which then read as part of the buyer's name.
const BLOCK_BOUNDARY = /<\/?(?:p|div|h[1-6]|li|ul|ol|tr|td|th|table|section|article|header|footer|nav|aside|main|blockquote|figcaption|title|br|hr)\b[^>]*>/gi;

function stripHtml(html = '') {
  return String(html)
    .replace(/<script[\s\S]*?<\/script>/gi, ' ')
    .replace(/<style[\s\S]*?<\/style>/gi, ' ')
    .replace(/<!--[\s\S]*?-->/g, ' ')
    .replace(BLOCK_BOUNDARY, '\n')
    .replace(/<[^>]+>/g, ' ')
    .replace(/&nbsp;/gi, ' ')
    .replace(/&(mdash|ndash|rsquo|lsquo|ldquo|rdquo|amp);/gi, (_, name) => ({
      mdash: '—', ndash: '–', rsquo: '’', lsquo: '‘', ldquo: '“', rdquo: '”', amp: '&',
    })[name.toLowerCase()])
    .replace(/&#(\d{2,5});/g, (_, code) => String.fromCodePoint(Number(code)))
    .replace(/[ \t\f\r\v]+/g, ' ')
    .replace(/ ?\n[ \n]*/g, '\n')
    .trim();
}

const MONTHS = [
  'january', 'february', 'march', 'april', 'may', 'june',
  'july', 'august', 'september', 'october', 'november', 'december',
];
// Full or standard abbreviated month names ("June 3, 2026", "Dec. 15, 2026", "Sept 9 2026"),
// optionally with an ordinal day suffix.
const MONTH_TOKEN = 'jan(?:uary)?|feb(?:ruary)?|mar(?:ch)?|apr(?:il)?|may|june?|july?|aug(?:ust)?|sep(?:t(?:ember)?)?|oct(?:ober)?|nov(?:ember)?|dec(?:ember)?';
const NAMED_DATE = new RegExp(`\\b(${MONTH_TOKEN})\\.?\\s+(\\d{1,2})(?:st|nd|rd|th)?,?\\s+(20\\d{2})\\b`, 'gi');

function isoDate(year, month, day) {
  const value = new Date(Date.UTC(Number(year), Number(month) - 1, Number(day)));
  return value.getUTCMonth() + 1 === Number(month) && value.getUTCDate() === Number(day)
    ? value.toISOString().slice(0, 10) : null;
}

function extractDatesFromText(text = '') {
  const dates = new Set();
  for (const [, year, month, day] of String(text).matchAll(/\b(20\d{2})[-/](\d{1,2})[-/](\d{1,2})\b/g)) {
    dates.add(isoDate(year, month, day));
  }
  for (const [, month, day, year] of String(text).matchAll(NAMED_DATE)) {
    dates.add(isoDate(year, MONTHS.findIndex(name => name.startsWith(month.slice(0, 3).toLowerCase())) + 1, day));
  }
  // U.S. numeric dates (month/day/year) on New Hampshire public pages.
  for (const [, month, day, year] of String(text).matchAll(/\b(\d{1,2})\/(\d{1,2})\/(20\d{2})\b/g)) {
    dates.add(isoDate(year, month, day));
  }
  return [...dates].filter(Boolean);
}

function classifyFreshness(dates = [], { maxAgeDays = DEFAULT_MAX_AGE_DAYS, now = new Date() } = {}) {
  if (!dates.length) return { status: 'unknown', eventDate: null, publicationDate: null };
  if (dates.length > 1) {
    const sorted = [...dates].sort();
    if (sorted[0] !== sorted[sorted.length - 1]) {
      return { status: 'ambiguous_date', eventDate: null, publicationDate: null, dates: sorted };
    }
  }
  const eventDate = dates[0];
  const ageMs = now.getTime() - new Date(`${eventDate}T00:00:00Z`).getTime();
  if (ageMs > maxAgeDays * 24 * 60 * 60 * 1000) {
    return { status: 'stale', eventDate, publicationDate: eventDate, dates };
  }
  return { status: 'fresh', eventDate, publicationDate: eventDate, dates };
}

async function defaultFetchPage(url) {
  const response = await axios.get(url, {
    timeout: DEFAULT_FETCH_TIMEOUT_MS,
    maxContentLength: 1_500_000,
    maxRedirects: 3,
    headers: { 'User-Agent': 'PulseforgeTriggerResearch/1.0' },
    validateStatus: () => true,
  });
  const finalUrl = response.request?.res?.responseURL || url;
  return {
    ok: response.status >= 200 && response.status < 400,
    status: response.status,
    url: finalUrl,
    text: typeof response.data === 'string' ? response.data : JSON.stringify(response.data || ''),
  };
}

async function fetchTriggerSourcePage(url, { fetchPage } = {}) {
  const startedAt = new Date().toISOString();
  const fetcher = fetchPage || defaultFetchPage;
  try {
    const response = await fetcher(url);
    if (!response?.ok) {
      return {
        status: 'inaccessible',
        httpStatus: response?.status || null,
        observedAt: startedAt,
        pageText: null,
        finalUrl: response?.url || url,
      };
    }
    const pageText = stripHtml(response.text || '');
    if (!pageText || pageText.length < 80) {
      return {
        status: 'inaccessible',
        httpStatus: response.status,
        reason: 'insufficient_page_text',
        observedAt: startedAt,
        pageText: pageText || null,
        finalUrl: response.url || url,
      };
    }
    const dates = extractDatesFromText(pageText);
    const freshness = classifyFreshness(dates);
    return {
      status: 'retrieved',
      httpStatus: response.status,
      observedAt: startedAt,
      pageText: pageText.slice(0, 12000),
      finalUrl: response.url || url,
      freshness,
    };
  } catch (err) {
    return {
      status: 'inaccessible',
      httpStatus: null,
      reason: err.code || 'fetch_failed',
      observedAt: startedAt,
      pageText: null,
      finalUrl: url,
    };
  }
}

module.exports = {
  DEFAULT_MAX_AGE_DAYS,
  stripHtml,
  extractDatesFromText,
  classifyFreshness,
  fetchTriggerSourcePage,
};