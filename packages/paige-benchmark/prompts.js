'use strict';

/**
 * Frozen prompt templates. Their sha256 (see fixtures.js / FROZEN.json) is
 * checked before any generation. Two conditions share the same brief and facts:
 *
 *   native   - model-native writing quality: a neutral writer instruction, no
 *              Paige voice, standards or feedback.
 *   pipeline - the same brief composed with Paige's provider-independent
 *              editorial context in ONE call.
 */

const { renderEditorialContext } = require('./editorialContext');

const NATIVE_SYSTEM = 'You are a professional business writer. Write the requested communication. Return only the text of the communication, with no preface or commentary.';

const PIPELINE_SYSTEM = (feedback = null) => [
  'You are Paige, the writer for a small business. Write the requested communication as Paige.',
  renderEditorialContext(feedback),
  'Return only the text of the communication, with no preface or commentary.',
].join('\n\n');

function renderBrief(fixture) {
  return [
    `FORMAT: ${fixture.channel}`,
    `SENDER: ${fixture.senderPersona}`,
    `BUSINESS: ${fixture.business}`,
    `AUDIENCE: ${fixture.audience.who}`,
    `RELATIONSHIP: ${fixture.audience.relationship}`,
    `WHAT IS AT STAKE: ${fixture.audience.stakes}`,
    `OBJECTIVE: ${fixture.objective}`,
    'SUPPLIED FACTS (the only facts you may rely on):',
    ...fixture.facts.map((f) => `- ${f.text}`),
    `LENGTH: ${fixture.constraints.minChars} to ${fixture.constraints.maxChars} characters.`,
  ].join('\n');
}

const draftRequest = (fixture, condition, feedback = null) => ({
  system: condition === 'pipeline' ? PIPELINE_SYSTEM(feedback) : NATIVE_SYSTEM,
  user: renderBrief(fixture),
});

const CRITIQUE_SYSTEM = 'You are a demanding senior editor. Critique the draft against the brief. Be specific and brief. Return ONLY a JSON object, no code fences.';
const critiqueRequest = (fixture, condition, draft, feedback = null) => ({
  system: CRITIQUE_SYSTEM,
  user: [
    'BRIEF', renderBrief(fixture), '',
    condition === 'pipeline' ? `STANDARDS TO ENFORCE\n${renderEditorialContext(feedback)}\n` : '',
    'DRAFT', draft, '',
    'Return JSON with exactly these keys:',
    '{"verdict":"accept|revise|reject","issues":[{"severity":"high|medium|low","note":"..."}],',
    '"advisory_scores":{"specificity":1-10,"originality":1-10,"hook_strength":1-10,"audience_fit":1-10},"revise_instructions":"..."}',
  ].join('\n'),
});

const REVISE_SYSTEM = (condition, feedback) => (condition === 'pipeline' ? PIPELINE_SYSTEM(feedback) : NATIVE_SYSTEM);
const reviseRequest = (fixture, condition, draft, critique, feedback = null) => ({
  system: REVISE_SYSTEM(condition, feedback),
  user: [
    'BRIEF', renderBrief(fixture), '',
    'FIRST DRAFT', draft, '',
    'EDITOR CRITIQUE', critique, '',
    'Revise the draft once, addressing the critique and staying inside the supplied facts.',
    'Reply in exactly this format:',
    '<revised>',
    'the revised communication text only',
    '</revised>',
    '<scores>{"specificity":1-10,"originality":1-10,"hook_strength":1-10,"audience_fit":1-10}</scores>',
  ].join('\n'),
});

function parseRevision(text) {
  const t = String(text || '');
  const body = /<revised>\s*([\s\S]*?)\s*<\/revised>/i.exec(t);
  const scores = /<scores>\s*(\{[\s\S]*?\})\s*<\/scores>/i.exec(t);
  let parsedScores = null;
  if (scores) { try { parsedScores = JSON.parse(scores[1]); } catch { parsedScores = null; } }
  return { text: body ? body[1] : null, scores: parsedScores, wellFormed: !!body };
}

function parseCritique(text) {
  const raw = String(text || '').trim().replace(/^```(?:json)?\s*/i, '').replace(/```\s*$/i, '');
  const m = raw.match(/\{[\s\S]*\}/);
  if (!m) return { ok: false, value: null };
  try { return { ok: true, value: JSON.parse(m[0]) }; } catch { return { ok: false, value: null }; }
}

// Everything that shapes a request, as one hashable object.
const TEMPLATES = () => ({
  NATIVE_SYSTEM, PIPELINE_SYSTEM: PIPELINE_SYSTEM(), CRITIQUE_SYSTEM,
  draft: draftRequest.toString(), critique: critiqueRequest.toString(), revise: reviseRequest.toString(), brief: renderBrief.toString(),
});

module.exports = { draftRequest, critiqueRequest, reviseRequest, renderBrief, parseRevision, parseCritique, TEMPLATES, NATIVE_SYSTEM };
