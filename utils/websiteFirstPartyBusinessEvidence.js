'use strict';

// Bounded first-party business observations from official-site pages.
// This layer gathers trustworthy descriptive quotes; it does not classify
// verticals. ReplenishmentVertical remains the sole taxonomy authority.
const { parseDocument } = require('htmlparser2');
const { normalizeDomain } = require('./canonicalEmailEligibility');

const LIMITS = Object.freeze({
  pageChars: 1_000_000,
  nodes: 20_000,
  depth: 40,
  fieldChars: 4096,
  statements: 40,
  quoteChars: 400,
});

const EXCLUDED_TAGS = new Set([
  'script', 'style', 'template', 'noscript', 'nav', 'footer', 'aside',
  'article', 'blockquote', 'q', 'cite', 'form', 'iframe', 'svg',
]);
const EXCLUDED_CONTEXT = /(?:^|[-_\s])(?:testimonials?|reviews?|customers?|clients?|portfolio|case[-_ ]?stud(?:y|ies)|partners?|blog|news|quotes?|comments?|hidden|d-none|sr-only|visually-hidden)(?:$|[-_\s])/i;
const THIRD_PARTY_HEADING = /\b(?:testimonials?|reviews?|customers?|clients?|portfolio|case stud(?:y|ies)|partners?|blog|news)\b/i;
const NEGATED = /\b(?:not|never|no longer|former|formerly|previously|used to)\b/i;
const GENERIC_HEADING = /^(?:home|welcome|about(?:\s+us)?|contact(?:\s+us)?|our\s+team|meet\s+(?:our\s+)?(?:team|staff)|services|products|news|blog|locations?|hours|faq|privacy(?:\s+policy)?|terms(?:\s+of\s+(?:use|service))?)\b/i;
// Vendor/product copy aimed at an industry is not first-party identity of that industry.
const VENDOR_TO_INDUSTRY = /\b(?:to|for)\s+(?:other\s+)?[\w][\w\s&/'’.-]{0,60}\b(?:compan(?:y|ies)|business(?:es)?|managers?|management|owners?|operators?|firms?|practices?|offices?)\b/i;
const SELF_DECLARATION = /^we\s+(?:are|operate|run|provide|offer|specialize\s+in)\s+(?:(?:an?|the)\s+)?(.+)$/i;

function excluded(node) {
  const a = node.attribs || {};
  return EXCLUDED_TAGS.has(node.name) || Object.hasOwn(a, 'hidden')
    || String(a['aria-hidden']).toLowerCase() === 'true'
    || /display\s*:\s*none|visibility\s*:\s*hidden/i.test(a.style || '')
    || /(?:schema\.org\/)?(?:Review|Comment|Quotation|Article|BlogPosting)(?:$|\s)/i.test(a.itemtype || '')
    || EXCLUDED_CONTEXT.test(`${a.class || ''} ${a.id || ''}`);
}

function inlineText(node, depth = 0) {
  if (depth > LIMITS.depth || excluded(node)) return null;
  if (node.type === 'text') return node.data;
  if (node.type === 'comment') return null;
  if (depth && /^(?:div|section|p|h[1-6]|ul|ol|li|table|br|hr)$/.test(node.name)) return null;
  const pieces = (node.children || []).map(child => inlineText(child, depth + 1));
  return pieces.includes(null) ? null : pieces.join(' ');
}

function isUsableObservation(text, { heading = false, self = false } = {}) {
  if (!text || text.length > LIMITS.quoteChars) return false;
  if (NEGATED.test(text)) return false;
  if (VENDOR_TO_INDUSTRY.test(text)) return false;
  if (heading) {
    if (GENERIC_HEADING.test(text)) return false;
    if (text.length < 3) return false;
  }
  if (!heading && !self) return false;
  return true;
}

function pageStatements(page) {
  if (typeof page.text !== 'string' || page.text.length > LIMITS.pageChars) return null;
  const root = parseDocument(page.text);
  const stack = [{ node: root, depth: 0, blocked: false, sectionBlocked: false }];
  const statements = [];
  let count = 0;
  while (stack.length) {
    const { node, depth, blocked, sectionBlocked } = stack.pop();
    if (++count > LIMITS.nodes || depth > LIMITS.depth) return null;
    const unavailable = blocked || sectionBlocked || excluded(node);
    if (!unavailable && /^(?:title|h[12]|p)$/.test(node.name)) {
      const text = inlineText(node)?.replace(/\s+/g, ' ').trim();
      if (text?.length > LIMITS.fieldChars) return null;
      if (text) {
        for (const statement of text.split(/(?<=[.!?])\s+/)) {
          if (statement.length > LIMITS.quoteChars) continue;
          const selfMatch = statement.match(SELF_DECLARATION);
          const heading = /^(?:title|h[12])$/.test(node.name);
          if (!selfMatch && !heading) continue;
          if (!isUsableObservation(statement, { heading, self: Boolean(selfMatch) })) continue;
          statements.push({
            quote: statement,
            source_url: page.url,
            self: Boolean(selfMatch),
            heading,
          });
          if (statements.length > LIMITS.statements) return null;
        }
      }
    }
    let siblingSectionBlocked = false;
    let siblingSectionLevel = 7;
    const children = [];
    for (const child of node.children || []) {
      if (/^h[1-6]$/.test(child.name) && !excluded(child)) {
        const level = Number(child.name[1]);
        if (!siblingSectionBlocked || level <= siblingSectionLevel) {
          siblingSectionBlocked = THIRD_PARTY_HEADING.test(inlineText(child) || '');
          siblingSectionLevel = level;
        }
      }
      children.push({
        node: child,
        depth: depth + 1,
        blocked: blocked || excluded(node),
        sectionBlocked: sectionBlocked || siblingSectionBlocked,
      });
    }
    for (const child of children.reverse()) stack.push(child);
  }
  return statements;
}

function extractLooseSelfDeclarations(page) {
  const text = String(page.text || '')
    .replace(/<(script|style|nav|footer)\b[^>]*>[\s\S]*?<\/\1>/gi, ' ')
    .replace(/<[^>]+>/g, ' ')
    .replace(/&nbsp;|&#160;/gi, ' ')
    .replace(/&amp;/gi, '&')
    .replace(/\s+/g, ' ')
    .trim()
    .slice(0, 20000);
  const out = [];
  // Bare text nodes are often concatenated with headings. Find self-declarations
  // anywhere in the stripped prose, then bound each to a sentence fragment.
  for (const match of text.matchAll(/\bwe\s+(?:are|operate|run|provide|offer|specialize\s+in)\s+(?:(?:an?|the)\s+)?[^.!?]{3,400}/gi)) {
    const statement = String(match[0] || '').replace(/\s+/g, ' ').trim();
    if (!statement || statement.length > LIMITS.quoteChars) continue;
    if (!isUsableObservation(statement, { self: true })) continue;
    out.push({ quote: statement, source_url: page.url, self: true, heading: false });
  }
  return out;
}

/**
 * @param {Array<{url:string,text:string}>} pages
 * @param {string} domain
 * @returns {Array<{quote:string,source_url:string,self?:boolean,heading?:boolean}>|null}
 */
function extractFirstPartyBusinessObservations(pages, domain) {
  if (!Array.isArray(pages) || !pages.length || pages.length > 3) return null;
  const observations = [];
  const seen = new Set();
  const push = (statement) => {
    const key = statement.quote.toLowerCase();
    if (seen.has(key)) return;
    seen.add(key);
    observations.push({
      quote: statement.quote,
      source_url: statement.source_url,
      self: Boolean(statement.self),
      heading: Boolean(statement.heading),
    });
  };
  for (const page of pages) {
    if (typeof page?.url !== 'string' || page.url.length > 2048 || !/^https?:\/\//i.test(page.url)
      || normalizeDomain(page.url) !== domain) return null;
    const statements = pageStatements(page);
    if (!statements) return null;
    for (const statement of statements) {
      push(statement);
      if (observations.length > LIMITS.statements) return null;
    }
    for (const statement of extractLooseSelfDeclarations(page)) {
      push(statement);
      if (observations.length > LIMITS.statements) return null;
    }
  }
  if (!observations.length) return null;
  // Prefer explicit self-declarations ahead of bare headings for the primary quote.
  observations.sort((a, b) => Number(b.self) - Number(a.self) || Number(a.heading) - Number(b.heading));
  return observations;
}

module.exports = {
  extractFirstPartyBusinessObservations,
  _test: { isUsableObservation, pageStatements, extractLooseSelfDeclarations, VENDOR_TO_INDUSTRY },
};
