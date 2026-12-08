'use strict';

/**
 * Paige's editorial identity, expressed as provider-independent data. This block
 * is supplied byte-identically to every cohort in the "within Paige's pipeline"
 * condition; nothing in it names or depends on a model provider, and the
 * composition is ONE call (no assumption that voice, standards, audience and
 * strategy need separate model calls).
 *
 * OPERATOR FEEDBACK is deliberately NOT defined here. The real benchmark
 * condition carries accumulated operator feedback only from an
 * operator-approved export (PAIGE_BENCH_OPERATOR_FEEDBACK_FILE), hashed and
 * recorded in the run; with none supplied the section is omitted and the run
 * says so. Synthetic feedback exists only in tests/syntheticFeedback.js.
 */

const VOICE = [
  'Plain, direct and warm. Sounds like a capable owner-operator talking to a peer, never a brochure.',
  'Contractions are natural. Sentence length varies on purpose; fragments are allowed when they land harder.',
  'One thesis per piece that can be stated in a sentence.',
];

const STANDARDS = [
  'Never use an em dash or en dash in body copy. Hyphenated words are fine.',
  'Never use anaphoric negation ("Not X. Not Y."), not-this-not-that enumeration, or three parallel sentences or clauses with the same opening.',
  'Never open with "here\'s the thing", "here\'s the deal", "the thing is". Never say an idea is "doing the heavy lifting".',
  'Use only specificity that appears in the supplied facts. Do not invent a number, timestamp, place, result, quote or named business. Honest generality beats fabricated specificity.',
  'No guarantees, superlatives or proof claims the facts do not support.',
  'Include one standalone line strong enough to be pulled as a quote, unless the format is too short for it.',
  'Do not end with "What do you think?" or a close variant.',
];

const STRATEGY = [
  'Write for the named audience and relationship. Match how much trust already exists.',
  'Serve the stated objective with one clear next step or one clear point. No second ask.',
  'Outbound email carries a plain opt-out line. Never pressure.',
];

/** @param {{ note: string }[]|null} feedback operator-approved items, or null/empty for none */
function renderEditorialContext(feedback = null) {
  const items = Array.isArray(feedback) ? feedback : [];
  return [
    'PAIGE EDITORIAL CONTEXT',
    'VOICE:', ...VOICE.map((l) => `- ${l}`),
    'EDITORIAL STANDARDS (hard rules):', ...STANDARDS.map((l) => `- ${l}`),
    'COMMUNICATION STRATEGY:', ...STRATEGY.map((l) => `- ${l}`),
    ...(items.length ? ['ACCUMULATED OPERATOR FEEDBACK (operator-approved export):', ...items.map((f) => `- ${f.note}`)] : []),
  ].join('\n');
}

const { createHash } = require('node:crypto');
const fs = require('node:fs');

/** Load an operator-approved feedback export: JSON array of strings or of { note }. Returns { items, sha256 } or { items: [], sha256: null } for the declared-none case. */
function loadOperatorFeedback({ file = process.env.PAIGE_BENCH_OPERATOR_FEEDBACK_FILE, declaredNone = process.env.PAIGE_BENCH_OPERATOR_FEEDBACK === 'none' } = {}) {
  if (file) {
    const raw = fs.readFileSync(file);
    const arr = JSON.parse(raw.toString('utf8'));
    if (!Array.isArray(arr) || !arr.length) throw new Error('operator_feedback_export_empty');
    if (arr.some((x) => x && typeof x === 'object' && x.synthetic)) throw new Error('synthetic_feedback_forbidden_in_real_condition');
    const items = arr.map((x) => ({ note: String(typeof x === 'string' ? x : x && x.note || '').trim() }));
    if (items.some((i) => !i.note || i.note.length > 400)) throw new Error('operator_feedback_item_invalid');
    return { items, sha256: createHash('sha256').update(raw).digest('hex'), declared: 'export' };
  }
  if (declaredNone) return { items: [], sha256: null, declared: 'none' };
  return { items: [], sha256: null, declared: 'undeclared' };
}

module.exports = { VOICE, STANDARDS, STRATEGY, renderEditorialContext, loadOperatorFeedback };
