'use strict';

/**
 * Bounded same-site crawl queue for website enrichment (tiered + leadgen scrape).
 * Discovered internal links are prioritized over guessed seed paths.
 */

const { resolveOfficialEnrichmentDomain } = require('./canonicalEmailEligibility');

const RELEVANT_LINK_RE = /\b(?:about|team|staff|attorney|attorneys|people|professionals|contacts?|firm|our-firm|practice|profile|profiles)\b/i;

const GUESSED_SEED_PATHS = Object.freeze([
  '/contact',
  '/contact-us',
  '/about',
  '/about-us',
  '/team',
  '/staff',
  '/attorneys',
  '/our-firm',
]);

// Scout business-classification crawl: prioritize pages that say what the
// business does. Contact/person paths remain available to enrichment callers.
const BUSINESS_CLASSIFICATION_LINK_RE = /\b(?:about|services?|products?|industr(?:y|ies)|compan(?:y|ies)|facilit(?:y|ies)|what[-_ ]?we[-_ ]?do|our[-_ ]?work|solutions?)\b/i;

const BUSINESS_CLASSIFICATION_SEED_PATHS = Object.freeze([
  '/about',
  '/about-us',
  '/services',
  '/products',
  '/industries',
  '/company',
  '/facilities',
  '/what-we-do',
]);

// Facility-buyer substantiation crawl: procurement, operations, and vendor-facing pages.
const FACILITY_BUYER_EVIDENCE_LINK_RE = /\b(?:about|facilit(?:y|ies)|operations?|procurement|purchasing|vendor|supplier|suppliers|rfp|bid|bids|careers?|jobs?|join[-_ ]?us|property[-_ ]?management|maintenance|distribution|warehouse|locations?)\b/i;

const FACILITY_BUYER_EVIDENCE_SEED_PATHS = Object.freeze([
  '/about',
  '/about-us',
  '/facilities',
  '/operations',
  '/procurement',
  '/purchasing',
  '/vendors',
  '/vendor',
  '/suppliers',
  '/rfp',
  '/careers',
  '/jobs',
  '/property-management',
  '/services',
  '/locations',
]);

const CRAWL_PURPOSE = Object.freeze({
  CONTACT_ENRICHMENT: 'contact_enrichment',
  BUSINESS_CLASSIFICATION: 'business_classification',
  FACILITY_BUYER_EVIDENCE: 'facility_buyer_evidence',
});

const CRAWL_PRIORITY = Object.freeze({
  HOMEPAGE: 0,
  DISCOVERED: 1,
  DISCOVERED_NESTED: 2,
  GUESSED: 3,
});

function resolveCrawlProfile(options = {}) {
  if (options.purpose === CRAWL_PURPOSE.FACILITY_BUYER_EVIDENCE
    || options.crawlProfile === CRAWL_PURPOSE.FACILITY_BUYER_EVIDENCE) {
    return {
      purpose: CRAWL_PURPOSE.FACILITY_BUYER_EVIDENCE,
      relevantLinkRe: options.relevantLinkRe || FACILITY_BUYER_EVIDENCE_LINK_RE,
      guessedSeedPaths: options.guessedSeedPaths || FACILITY_BUYER_EVIDENCE_SEED_PATHS,
    };
  }
  if (options.purpose === CRAWL_PURPOSE.BUSINESS_CLASSIFICATION
    || options.crawlProfile === CRAWL_PURPOSE.BUSINESS_CLASSIFICATION) {
    return {
      purpose: CRAWL_PURPOSE.BUSINESS_CLASSIFICATION,
      relevantLinkRe: options.relevantLinkRe || BUSINESS_CLASSIFICATION_LINK_RE,
      guessedSeedPaths: options.guessedSeedPaths || BUSINESS_CLASSIFICATION_SEED_PATHS,
    };
  }
  return {
    purpose: CRAWL_PURPOSE.CONTACT_ENRICHMENT,
    relevantLinkRe: options.relevantLinkRe || RELEVANT_LINK_RE,
    guessedSeedPaths: options.guessedSeedPaths || GUESSED_SEED_PATHS,
  };
}

function normalizeDomain(value) {
  const raw = String(value || '').trim();
  if (!raw) return null;
  try {
    return new URL(raw.includes('://') ? raw : `https://${raw}`)
      .hostname
      .replace(/^www\./i, '')
      .toLowerCase();
  } catch {
    const domain = raw
      .replace(/^https?:\/\//i, '')
      .replace(/^www\./i, '')
      .split(/[/?#\s]/)[0]
      .replace(/[.,;:]+$/g, '')
      .toLowerCase();
    return domain || null;
  }
}

function buildUrl(domain, path = '/') {
  const normalized = normalizeDomain(domain);
  if (!normalized) return null;
  const host = /^www\./i.test(String(domain)) ? `www.${normalized}` : normalized;
  return `https://${host}${path.startsWith('/') ? path : `/${path}`}`;
}

function canonicalizeUrl(url) {
  try {
    const parsed = new URL(url);
    parsed.hash = '';
    let out = parsed.toString();
    if (parsed.pathname !== '/' && out.endsWith('/')) out = out.slice(0, -1);
    return out;
  } catch {
    return null;
  }
}

/**
 * Prefer an official company domain; never use social/directory hosts for enrichment.
 * @param {object|null} row
 * @returns {string|null}
 */
function resolveEnrichmentDomain(row) {
  return resolveOfficialEnrichmentDomain(row);
}

function isSameSiteDomain(hostname, domain) {
  return normalizeDomain(hostname) === normalizeDomain(domain);
}

function isRelevantLink(href, label, relevantLinkRe = RELEVANT_LINK_RE) {
  return relevantLinkRe.test(`${href} ${label}`);
}

function htmlLinkLabel(fragment) {
  return String(fragment || '').replace(/<[^>]+>/g, ' ').replace(/\s+/g, ' ').trim();
}

function decodeHtml(value) {
  return String(value || '')
    .replace(/&nbsp;/gi, ' ')
    .replace(/&amp;/gi, '&')
    .replace(/&lt;/gi, '<')
    .replace(/&gt;/gi, '>')
    .replace(/&#39;/g, "'");
}

function extractRelevantLinks(html, baseUrl, domain, relevantLinkRe = RELEVANT_LINK_RE) {
  const links = [];
  const seen = new Set();
  for (const match of String(html || '').matchAll(/<a\b[^>]*href=["']([^"']+)["'][^>]*>([\s\S]*?)<\/a>/gi)) {
    const href = decodeHtml(match[1]);
    const label = htmlLinkLabel(match[2]);
    if (!isRelevantLink(href, label, relevantLinkRe)) continue;
    try {
      const url = new URL(href, baseUrl);
      if (!isSameSiteDomain(url.hostname, domain)) continue;
      const canonical = canonicalizeUrl(url.toString());
      if (canonical && !seen.has(canonical)) {
        seen.add(canonical);
        links.push(canonical);
      }
    } catch {
      // Ignore malformed links.
    }
  }
  return links.sort();
}

class CrawlQueue {
  constructor() {
    this.items = [];
    this.enqueued = new Set();
    this.visited = new Set();
    this.seq = 0;
  }

  enqueue(url, priority) {
    const canonical = canonicalizeUrl(url);
    if (!canonical || this.enqueued.has(canonical) || this.visited.has(canonical)) return false;
    this.enqueued.add(canonical);
    this.items.push({ url: canonical, priority, seq: this.seq++ });
    return true;
  }

  enqueueReviewed(url) {
    const existing = this.items.find(item => item.url === canonicalizeUrl(url));
    if (!existing) return this.enqueue(url, CRAWL_PRIORITY.DISCOVERED);
    if (existing.priority === CRAWL_PRIORITY.GUESSED) {
      existing.priority = CRAWL_PRIORITY.DISCOVERED;
      existing.seq = this.seq++;
    }
  }

  dequeue() {
    if (!this.items.length) return null;
    this.items.sort((a, b) => a.priority - b.priority || a.seq - b.seq);
    return this.items.shift();
  }

  markVisited(url) {
    const canonical = canonicalizeUrl(url);
    if (canonical) {
      this.visited.add(canonical);
      this.enqueued.delete(canonical);
    }
  }

  hasVisited(url) {
    const canonical = canonicalizeUrl(url);
    return Boolean(canonical && this.visited.has(canonical));
  }
}

function buildSeedUrls(domain, guessedSeedPaths = GUESSED_SEED_PATHS) {
  const urls = [];
  for (const path of guessedSeedPaths) {
    const plain = buildUrl(domain, path);
    const www = buildUrl(`www.${domain}`, path);
    if (plain) urls.push(plain);
    if (www) urls.push(www);
  }
  return urls;
}

/**
 * @param {string} domain
 * @param {(url: string) => Promise<{ ok?: boolean, status?: number, text?: string, url?: string }>} fetchPage
 * @param {object} [options]
 * @param {'contact_enrichment'|'business_classification'} [options.purpose]
 */
async function crawlWebsite(domain, fetchPage, options = {}) {
  const normalizedDomain = normalizeDomain(domain);
  if (!normalizedDomain) {
    return { pages: [], errors: ['no_domain'] };
  }

  const profile = resolveCrawlProfile(options);
  const maxSuccessfulPages = Number.isFinite(Number(options.maxSuccessfulPages))
    ? Number(options.maxSuccessfulPages)
    : 8;
  const fetchDelayMs = Number.isFinite(Number(options.fetchDelayMs)) ? Number(options.fetchDelayMs) : 0;
  const robotsAllows = typeof options.robotsAllows === 'function' ? options.robotsAllows : () => true;

  const queue = new CrawlQueue();
  const homepage = buildUrl(normalizedDomain, '/');
  queue.enqueue(homepage, CRAWL_PRIORITY.HOMEPAGE);
  queue.enqueue(buildUrl(`www.${normalizedDomain}`, '/'), CRAWL_PRIORITY.HOMEPAGE);
  for (const url of buildSeedUrls(normalizedDomain, profile.guessedSeedPaths)) {
    queue.enqueue(url, CRAWL_PRIORITY.GUESSED);
  }

  const pages = [];
  const errors = [];
  const fetchCounts = new Map();
  const successfulPaths = new Set();
  let preferredHost = null;

  const maxRequests = options.maxRequests || 24;
  while (pages.length < maxSuccessfulPages && fetchCounts.size < maxRequests) {
    const next = queue.dequeue();
    if (!next) break;
    if (preferredHost && new URL(next.url).hostname !== preferredHost) continue;
    if (successfulPaths.has(new URL(next.url).pathname + new URL(next.url).search)) continue;
    if (queue.hasVisited(next.url)) continue;
    queue.markVisited(next.url);

    const fetchKey = canonicalizeUrl(next.url);
    fetchCounts.set(fetchKey, (fetchCounts.get(fetchKey) || 0) + 1);

    if (!robotsAllows(next.url)) {
      errors.push(`robots_disallow:${new URL(next.url).pathname}`);
      continue;
    }

    try {
      const response = await fetchPage(next.url);
      const text = response?.text != null ? String(response.text) : '';
      const finalUrl = response?.url || next.url;
      const ok = response?.ok !== false && response?.status !== 404 && (response?.status == null || response.status < 400);

      if (normalizeDomain(finalUrl) !== normalizedDomain || !ok || !/html|text/i.test(text.slice(0, 300))) {
        errors.push(`fetch_${response?.status || 'error'}:${next.url}`);
        continue;
      }

      // Search results are navigation hints only. Keep both original homepage
      // checks and the same request, robots, redirect and page limits.
      if (!preferredHost && options.anchorDeferredTenant === 10 &&
          options.purpose === CRAWL_PURPOSE.FACILITY_BUYER_EVIDENCE &&
          next.priority === CRAWL_PRIORITY.HOMEPAGE) {
        const reviewed = require('../config/anchorReviewedSourcePaths.json');
        const host = new URL(finalUrl).hostname;
        if (Object.hasOwn(reviewed, normalizedDomain) &&
            (host === normalizedDomain || host === 'www.' + normalizedDomain)) {
          for (const { path } of reviewed[normalizedDomain].slice(0, 2)) {
            if (!/^\/[a-z0-9_-]+(?:\/[a-z0-9_-]+)*(?:\.cfm)?$/i.test(path)) continue;
            queue.enqueueReviewed('https://' + host + path);
          }
        }
      }
      preferredHost = new URL(finalUrl).hostname;
      successfulPaths.add(new URL(next.url).pathname + new URL(next.url).search);
      pages.push({ url: finalUrl, text, status: response?.status || 200 });

      const discoverPriority = next.priority === CRAWL_PRIORITY.HOMEPAGE
        ? CRAWL_PRIORITY.DISCOVERED
        : next.priority <= CRAWL_PRIORITY.DISCOVERED
          ? CRAWL_PRIORITY.DISCOVERED_NESTED
          : null;
      if (discoverPriority != null) {
        for (const link of extractRelevantLinks(text, finalUrl, normalizedDomain, profile.relevantLinkRe)) {
          queue.enqueue(link, discoverPriority);
        }
      }

      if (fetchDelayMs > 0) {
        await new Promise((resolve) => setTimeout(resolve, fetchDelayMs));
      }
    } catch (err) {
      errors.push(`${err?.name === 'AbortError' ? 'timeout' : 'fetch_error'}:${next.url}`);
    }
  }

  return { pages, errors, fetchCounts };
}

module.exports = {
  RELEVANT_LINK_RE,
  BUSINESS_CLASSIFICATION_LINK_RE,
  FACILITY_BUYER_EVIDENCE_LINK_RE,
  CRAWL_PRIORITY,
  CRAWL_PURPOSE,
  GUESSED_SEED_PATHS,
  BUSINESS_CLASSIFICATION_SEED_PATHS,
  FACILITY_BUYER_EVIDENCE_SEED_PATHS,
  CrawlQueue,
  buildSeedUrls,
  buildUrl,
  canonicalizeUrl,
  crawlWebsite,
  extractRelevantLinks,
  isRelevantLink,
  resolveCrawlProfile,
  isSameSiteDomain,
  normalizeDomain,
  resolveEnrichmentDomain,
};
