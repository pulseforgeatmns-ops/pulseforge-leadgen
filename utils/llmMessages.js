'use strict';

// Minimal provider seam for agents that call `messages.create` (Riley, Paige).
// Gemini is the default. Anthropic stays selectable but is only loaded and
// constructed when explicitly chosen, never at import time. Prompts and
// response parsing in the agents are unchanged: the Gemini adapter returns the
// Anthropic-shaped `{ content:[{type:'text',text}], usage, model }` they
// already consume. Every Gemini call is metered and spend-controlled by
// utils/meteredGemini.js (reserve before, settle after).

const PROVIDERS = Object.freeze(['gemini', 'anthropic']);
// Only models with a priced entry in utils/apiPricing.GEMINI_RATES can be
// reserved; an unpriced model fails closed at reservation.
const DEFAULT_GEMINI_MODEL = 'gemini-3.1-flash-lite';
const { isPaigeOpenAIModel, assertPaigeOpenAIEnabled } = require('./paigeWriting');

function fail(code, message) { return Object.assign(new Error(message || code), { code }); }

function resolveProvider(agent, env = process.env) {
  const raw = String(env[`LLM_PROVIDER_${String(agent).toUpperCase()}`] || env.LLM_PROVIDER || 'gemini').trim().toLowerCase();
  if (!PROVIDERS.includes(raw)) throw fail('llm_provider_invalid', `Unsupported LLM provider "${raw}"`);
  return raw;
}

function textOf(content) {
  if (typeof content === 'string') return content;
  return (Array.isArray(content) ? content : []).map(b => (b && typeof b.text === 'string' ? b.text : '')).join('\n');
}

function geminiParams(agent, params, env) {
  const model = env[`LLM_MODEL_${String(agent).toUpperCase()}`] || env.LLM_MODEL || DEFAULT_GEMINI_MODEL;
  const body = {
    contents: (params.messages || []).map(m => ({ role: m.role === 'assistant' ? 'model' : 'user', parts: [{ text: textOf(m.content) }] })),
    generationConfig: { maxOutputTokens: params.max_tokens },
  };
  const system = textOf(params.system);
  if (system) body.systemInstruction = { parts: [{ text: system }] };
  return { model, body };
}

function anthropicShaped(model, body) {
  const parts = body?.candidates?.[0]?.content?.parts;
  const text = (Array.isArray(parts) ? parts : []).filter(p => p && typeof p.text === 'string' && !p.thought).map(p => p.text).join('');
  const u = body?.usageMetadata || {};
  return {
    id: null, type: 'message', role: 'assistant', model,
    content: text ? [{ type: 'text', text }] : [],
    stop_reason: body?.candidates?.[0]?.finishReason || null,
    usage: { input_tokens: u.promptTokenCount ?? null, output_tokens: u.candidatesTokenCount ?? null },
  };
}

/**
 * @param {string} agent  'riley' | 'paige' (labels telemetry and selects LLM_PROVIDER_<AGENT>)
 * @param {object} [options]
 * @param {Function} [options.tenantId]   telemetry tenant resolver
 * @param {Function} [options.anthropicFactory]  () => class (the existing metered Anthropic), only invoked when provider=anthropic
 * @param {object} [options.env]  injectable environment
 * @param {object} [options.deps] test seams: { createGeminiClient }
 */
function forAgent(agent, { tenantId = null, anthropicFactory, env = process.env, deps = {} } = {}) {
  let gemini = null; let anthropic = null; let paigeOpenAI = null;
  return {
    messages: {
      async create(params, options = {}) {
        if (agent === 'paige' && isPaigeOpenAIModel(params.model)) {
          assertPaigeOpenAIEnabled(params.model, env);
          if (!paigeOpenAI) {
            const create = deps.createPaigeOpenAIClient || require('./paigeOpenAIWriter').createPaigeOpenAIClient;
            paigeOpenAI = create({ apiKey: env.OPENAI_API_KEY, tenantId, env });
          }
          if (!paigeOpenAI) throw fail('llm_provider_unavailable', 'OpenAI credentials are not configured for Paige');
          return paigeOpenAI.messages.create(params, options);
        }
        const provider = resolveProvider(agent, env);
        if (provider === 'anthropic') {
          if (!anthropic) {
            const Factory = (anthropicFactory || (() => require('./meteredAnthropic').forAgent(agent)))();
            anthropic = new Factory(env.ANTHROPIC_API_KEY ? { apiKey: env.ANTHROPIC_API_KEY } : undefined, { tenantId });
          }
          return anthropic.messages.create(params, options);
        }
        if (!gemini) {
          const create = deps.createGeminiClient || require('./meteredGemini').createGeminiClient;
          gemini = create({ apiKey: env.GEMINI_API_KEY, agentName: agent, tenantId });
        }
        if (!gemini) throw fail('llm_provider_unavailable', 'Gemini credentials are not configured');
        const request = geminiParams(agent, params, env);
        const body = await gemini.generateContent(request, options);
        return anthropicShaped(request.model, body);
      },
    },
  };
}

module.exports = { forAgent, resolveProvider, DEFAULT_GEMINI_MODEL, PROVIDERS };
