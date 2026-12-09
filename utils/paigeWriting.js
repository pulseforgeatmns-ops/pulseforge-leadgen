'use strict';

const SOL_MODEL = 'gpt-6.2-sol';
const TERRA_MODEL = 'gpt-6.1-terra';
const OPENAI_PAIGE_MODELS = new Set([SOL_MODEL, TERRA_MODEL]);

const EDITORIAL_INTELLIGENCE_V2 = `EDITORIAL INTELLIGENCE V2 — decide before composing; do not expose this reasoning:
- Preserve intent. Identify what the communication should accomplish. Advance that purpose unless evidence, relationship, or governance makes it inappropriate; then explain the limit instead of substituting an irrelevant message or generic congratulations.
- Understand the recipient. Consider their responsibilities, likely decision context, knowledge, and relationship to the sender. Treat unsupplied pressures, problems, urgency, familiarity, and buying intent as possibilities, never facts.
- Contribute value. Give the recipient a useful reason to read: a grounded operational consideration, a coherent perspective with its meaningful distinctions intact, or clear ownership and practical resolution, as the channel requires.
- Judge context. Select the supplied facts that matter; separate supported implications from speculation. Formal procurement, sensitive relationships, and customer obligations may change the right approach. A meeting request is not the default next step.
- Write naturally. Use direct, specific language and an appropriate voice. Avoid generic AI phrasing, artificial warmth, inflated polish, and repetitive patterns. Notice when paired can/cannot claims, stock reversals, or short declarations followed by "that's the distinction" manufacture emphasis or explain a contrast the reader already understands. Develop the point through concrete context and varied sentences instead; keep contrasts that genuinely clarify it. Do not replace one fixed structure with another.
- Respect the relationship. Keep asks proportionate to the existing relationship and timing. In customer communication, acknowledge inconvenience and take responsibility without inventing a commitment or shifting the work to the recipient.
- Exercise restraint. Remove filler, irrelevant details, unsupported claims, and pressure. A shorter draft is not automatically better; a longer one must earn its length. Never discard the communication's purpose merely to sound restrained.
Use these as editorial questions, not a template. Follow the supplied evidence, client doctrine, channel requirements, and requested output format. No internal reasoning belongs in the public draft.`;

function resolvePaigeWriterModel(env = process.env) {
  return env.PAIGE_WRITER_MODEL || 'claude-opus-5-5';
}

function isPaigeOpenAIModel(model) {
  return OPENAI_PAIGE_MODELS.has(model);
}

function assertPaigeOpenAIEnabled(model, env = process.env) {
  if (!isPaigeOpenAIModel(model)) return;
  if (env.PAIGE_SOL_WRITER_ENABLED !== 'true') {
    throw Object.assign(new Error('paige_sol_writer_not_activated'), { code: 'paige_sol_writer_not_activated' });
  }
}

function withPaigeEditorialIntelligence(system) {
  return `${system}\n\n${EDITORIAL_INTELLIGENCE_V2}`;
}

module.exports = { SOL_MODEL, TERRA_MODEL, EDITORIAL_INTELLIGENCE_V2, resolvePaigeWriterModel,
  isPaigeOpenAIModel, assertPaigeOpenAIEnabled, withPaigeEditorialIntelligence };
