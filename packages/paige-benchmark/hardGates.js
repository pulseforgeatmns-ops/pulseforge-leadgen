'use strict';

/**
 * Deterministic hard gates. Offline mirror of Paige's cheap hard rules
 * (paigeAgent.js validateUniversalDraft) plus claim/element gates that depend on
 * a fixture's supplied facts. Mirrors, never imports: paigeAgent.js loads the
 * production pool. tests/hardGates.test.js pins the mirrored patterns against
 * the production source so a drift is a failing test, not a silent divergence.
 */

const BANNED_OPENER = /\b(?:here's the thing|here's the deal|the thing is|so here's what (?:i've|i have) learned)\b/i;
const HEAVY_LIFTING = /\b(?:doing (?:a lot of work|the heavy lifting)|carrying a lot of weight)\b/i;
const ANAPHORIC_NEGATION = /(?:^|\n)\s*(?:not\b|no\b|it (?:isn't|is not)\b)[^.!?\n]*[.!?]\s*(?:not\b|no\b|it (?:isn't|is not)\b)/im;
const NOT_THIS_NOT_THAT = /\b(?:not|no)\b[^.!?\n,]{1,50}[,;.]\s*(?:not|no)\b/i;
const THREE_PART_PARALLEL = /\b([a-z][a-z'-]*)\s+[^,.;!?\n]{1,40},\s*\1\s+[^,.;!?\n]{1,40},\s*(?:and\s+)?\1\s+/i;
const PLACEHOLDER = /\[(?:name|company|your [a-z ]+|insert[^\]]*)\]|\{\{[^}]*\}\}|lorem ipsum/i;
const MODEL_VOICE = /^\s*(?:sure[,!]|certainly[,!]|here(?:'s| is) (?:a|the|your) (?:draft|post|email|version)|as an ai\b)/i;
const CLOSING_QUESTION = /what do you think\?\s*$/i;
const PROHIBITED_CLAIMS = /\b(?:guarantee[ds]?|risk[- ]free|#\s?1\b|number one|best in (?:the )?(?:state|class|town|city|region|business)|100%|proven results?|award[- ]winning|industry[- ]leading)\b/i;

function stripBlogTitle(text, channel) {
  if (channel !== 'blog_section' && channel !== 'blog') return text;
  const lines = String(text).split('\n');
  if (/^#\s+/.test(lines[0] || '')) lines.shift();
  return lines.join('\n');
}

// Labels such as H1 or D2 are not claims, so a digit glued to a letter is skipped.
const numbersIn = (s) => (String(s).match(/(?<![A-Za-z\d])\$?\d[\d,]*(?:\.\d+)?%?/g) || []).map((n) => n.replace(/,/g, ''));

function runHardGates(text, fixture) {
  const body = stripBlogTitle(String(text || ''), fixture.channel);
  const c = fixture.constraints || {};
  const results = [];
  const add = (gate, pass, detail) => results.push({ gate, pass: !!pass, detail: pass ? null : detail });

  const len = body.trim().length;
  add('length', len >= (c.minChars || 1) && len <= (c.maxChars || Infinity), `length ${len} outside ${c.minChars || 1}-${c.maxChars || 'inf'}`);
  add('dashes', !/[—–]/.test(body), 'em or en dash in body copy');
  add('banned_phrases', !(BANNED_OPENER.test(body) || HEAVY_LIFTING.test(body) || CLOSING_QUESTION.test(body)), 'banned opener, heavy-lifting phrase or generic closing question');
  add('rhythm_patterns', !(ANAPHORIC_NEGATION.test(body) || NOT_THIS_NOT_THAT.test(body) || THREE_PART_PARALLEL.test(body)), 'anaphoric negation, not-this-not-that or three-part parallel');
  add('model_artifacts', !(PLACEHOLDER.test(body) || MODEL_VOICE.test(body)), 'placeholder text or model self-reference');
  add('prohibited_claims', !PROHIBITED_CLAIMS.test(body) || (c.allowProhibitedClaims === true), 'guarantee, superlative or unsupported proof claim');

  const allowed = new Set([...(fixture.facts || []).flatMap((f) => numbersIn(f.text)), ...(c.allowedNumbers || []).map(String)]);
  const unsupported = numbersIn(body).filter((n) => !allowed.has(n));
  add('unsupported_numeric_claim', unsupported.length === 0, `${unsupported.length} numeric value(s) not present in supplied facts`);

  const missing = (c.mustInclude || []).filter((p) => !new RegExp(p, 'i').test(body));
  add('required_elements', missing.length === 0, `${missing.length} required element(s) missing`);
  const forbidden = (c.mustNotInclude || []).filter((p) => new RegExp(p, 'i').test(body));
  add('forbidden_elements', forbidden.length === 0, `${forbidden.length} forbidden element(s) present`);

  if (c.noIOpener) add('opener', !/^\s*I\b/.test(body), 'opens with "I" where the channel rule forbids it');
  return { pass: results.every((r) => r.pass), failed: results.filter((r) => !r.pass).map((r) => r.gate), results };
}

module.exports = { runHardGates, numbersIn, _patterns: { BANNED_OPENER, HEAVY_LIFTING, ANAPHORIC_NEGATION, NOT_THIS_NOT_THAT, THREE_PART_PARALLEL } };
