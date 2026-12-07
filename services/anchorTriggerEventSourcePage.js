'use strict';

const axios = require('axios');

const DEFAULT_FETCH_TIMEOUT_MS = 8000;
const DEFAULT_MAX_AGE_DAYS = 540;

function stripHtml(html = '') {
  return String(html)
    .replace(/<script[\s\S]*?<\/script>/gi, ' ')
    .replace(/<style[\s\S]*?<\/style>/gi, ' ')
    .replace(/<[^>]+>/g, ' ')
    .replace(/\s+/g, ' ')
    .trim();
}

function parseIsoDate(token) {
  const m = String(token).match(/\b(20\d{2})[-/](\d{1,2})[-/](\d{1,2})\b/);
  if (!m) return null;
  const d = new Date(Date.UTC(Number(m[1]), Number(m[2]) - 1, Number(m[3])));
  return Number.isNaN(d.getTime()) ? null : d.toISOString().slice(0, 10);
}

function extractDatesFromText(text = '') {
  const iso = [];
  const matches = String(text).match(/\b20\d{2}[-/]\d{1,2}[-/]\d{1,2}\b/g) || [];
  for (const raw of matches) {
    const parsed = parseIsoDate(raw);
    if (parsed && !iso.includes(parsed)) iso.push(parsed);
  }
  return iso;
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