'use strict';

/**
 * Source text model for evidence verification.
 *
 * The verifier never trusts model-provided offsets. It re-locates each quote
 * in the retrieved page text itself. A quote must be:
 *   - verbatim after typographic normalization only (quotes/dashes/whitespace/case),
 *   - contiguous (no ellipsis splicing),
 *   - contained in ONE paragraph (paragraph = a line of the stripped page text),
 *   - substantial (>= 3 words and >= 15 characters), so a generic fragment
 *     cannot "verify" anything.
 */

const MIN_QUOTE_CHARS = 15;
const MIN_QUOTE_WORDS = 3;

function normalizeTypography(s) {
  return String(s == null ? '' : s)
    .normalize('NFKC')
    .replace(/[‘’‚‛′]/g, "'")
    .replace(/[“”„‟″]/g, '"')
    .replace(/[‐-―−]/g, '-')
    .replace(/ /g, ' ')
    .replace(/[ \t\f\r\v]+/g, ' ')
    .trim();
}

const norm = (s) => normalizeTypography(s).toLowerCase();

function buildSourceText(pageText) {
  const paragraphs = [];
  let cursor = 0;
  for (const raw of String(pageText == null ? '' : pageText).split(/\n+/)) {
    const text = normalizeTypography(raw);
    if (!text) continue;
    paragraphs.push({ index: paragraphs.length, text, lower: text.toLowerCase(), start: cursor, end: cursor + text.length });
    cursor += text.length + 1;
  }
  return Object.freeze({ paragraphs: Object.freeze(paragraphs), length: cursor });
}

function quoteShapeProblem(quote) {
  const q = normalizeTypography(quote);
  if (q.length < MIN_QUOTE_CHARS || q.split(/\s+/).length < MIN_QUOTE_WORDS) return 'quote_too_short';
  if (/…|\.\.\./.test(q)) return 'quote_spliced';
  if (/^\[?P\d+\]/i.test(q)) return 'quote_contains_marker';
  return null;
}

/**
 * Locate a quote. Returns { found, paragraph, start, end, occurrences, problem }.
 * `paragraph` is the paragraph index; offsets are within that paragraph's normalized text.
 */
function locateQuote(source, quote) {
  const problem = quoteShapeProblem(quote);
  if (problem) return { found: false, problem };
  const needle = norm(quote);
  let first = null;
  let occurrences = 0;
  for (const p of source.paragraphs) {
    let from = 0;
    for (;;) {
      const at = p.lower.indexOf(needle, from);
      if (at < 0) break;
      occurrences += 1;
      if (!first) first = { paragraph: p.index, start: at, end: at + needle.length };
      from = at + needle.length;
    }
  }
  if (!first) return { found: false, problem: 'quote_not_in_source' };
  return { found: true, ...first, occurrences, text: source.paragraphs[first.paragraph].text.slice(first.start, first.end) };
}

module.exports = { MIN_QUOTE_CHARS, MIN_QUOTE_WORDS, normalizeTypography, norm, buildSourceText, locateQuote, quoteShapeProblem };
