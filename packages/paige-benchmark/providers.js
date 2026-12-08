'use strict';

/**
 * Provider-agnostic comparison adapter. One port:
 *
 *   adapter.generate({ model, system, user, maxOutputTokens, temperature, timeoutMs })
 *     -> { text, inputTokens, outputTokens, servedModel, finishReason, truncated, latencyMs, requestId }
 *   adapter.verifyModel(modelId) -> { ok, servedModel, status }   (listing read, no generation)
 *
 * No retries, ever: a retry is a second billable request that the meter has not
 * reserved. Anthropic is excluded by operator decision and refused here, not
 * merely left unconfigured.
 */

const EXCLUDED = /anthropic|claude/i;

class AdapterError extends Error {
  constructor(code, detail) { super(code); this.code = code; this.detail = detail || null; }
}

function assertNotExcluded(cohort) {
  const hay = [cohort.adapter, cohort.modelId, cohort.baseUrl, cohort.cohortId].filter(Boolean).join(' ');
  if (EXCLUDED.test(hay)) throw new AdapterError('provider_excluded_by_operator', cohort.cohortId);
}

function assertHttps(baseUrl) {
  let u; try { u = new URL(baseUrl); } catch { throw new AdapterError('base_url_invalid'); }
  if (u.protocol !== 'https:') throw new AdapterError('base_url_must_be_https');
  return u.origin + u.pathname.replace(/\/+$/, '');
}

async function timed(fetchImpl, url, init, timeoutMs) {
  const controller = new AbortController();
  const timer = setTimeout(() => controller.abort(), timeoutMs);
  const t0 = process.hrtime.bigint();
  try {
    const res = await fetchImpl(url, { ...init, signal: controller.signal });
    const body = await res.json().catch(() => null);
    return { res, body, latencyMs: Number(process.hrtime.bigint() - t0) / 1e6 };
  } finally { clearTimeout(timer); }
}

function createOpenAICompatibleAdapter({ baseUrl, apiKey, tokenParam = 'max_tokens', fetchImpl = globalThis.fetch }) {
  const root = assertHttps(baseUrl);
  if (!apiKey) throw new AdapterError('api_key_missing');
  const headers = { 'content-type': 'application/json', authorization: `Bearer ${apiKey}` };
  return {
    kind: 'openai_compatible',
    async verifyModel(modelId) {
      const { res, body } = await timed(fetchImpl, `${root}/models/${encodeURIComponent(modelId)}`, { method: 'GET', headers }, 20000);
      return { ok: res.ok && body && body.id === modelId, servedModel: body && body.id || null, status: res.status };
    },
    async generate({ model, system, user, maxOutputTokens, temperature = 0.7, timeoutMs = 90000 }) {
      const payload = { model, temperature, [tokenParam]: maxOutputTokens,
        messages: [{ role: 'system', content: system }, { role: 'user', content: user }] };
      const { res, body, latencyMs } = await timed(fetchImpl, `${root}/chat/completions`,
        { method: 'POST', headers, body: JSON.stringify(payload) }, timeoutMs);
      if (!res.ok) throw Object.assign(new AdapterError('provider_http_error', res.status), { status: res.status });
      const choice = body && body.choices && body.choices[0];
      const usage = body && body.usage || {};
      return {
        text: choice && choice.message && typeof choice.message.content === 'string' ? choice.message.content : '',
        inputTokens: Number.isSafeInteger(usage.prompt_tokens) ? usage.prompt_tokens : null,
        outputTokens: Number.isSafeInteger(usage.completion_tokens) ? usage.completion_tokens : null,
        servedModel: body && body.model || null, finishReason: choice && choice.finish_reason || null,
        truncated: !!(choice && choice.finish_reason === 'length'), latencyMs, requestId: res.headers && res.headers.get && res.headers.get('x-request-id') || null,
      };
    },
  };
}

function createGeminiAdapter({ baseUrl = 'https://generativelanguage.googleapis.com', apiKey, fetchImpl = globalThis.fetch }) {
  const root = assertHttps(baseUrl);
  if (!apiKey) throw new AdapterError('api_key_missing');
  const headers = { 'content-type': 'application/json', 'x-goog-api-key': apiKey };
  return {
    kind: 'gemini',
    async verifyModel(modelId) {
      const { res, body } = await timed(fetchImpl, `${root}/v1beta/models/${encodeURIComponent(modelId)}`, { method: 'GET', headers }, 20000);
      const name = body && typeof body.name === 'string' ? body.name.replace(/^models\//, '') : null;
      return { ok: res.ok && name === modelId, servedModel: name, status: res.status };
    },
    async generate({ model, system, user, maxOutputTokens, temperature = 0.7, timeoutMs = 90000 }) {
      const payload = { systemInstruction: { parts: [{ text: system }] }, contents: [{ role: 'user', parts: [{ text: user }] }],
        generationConfig: { maxOutputTokens, temperature } };
      const { res, body, latencyMs } = await timed(fetchImpl, `${root}/v1beta/models/${encodeURIComponent(model)}:generateContent`,
        { method: 'POST', headers, body: JSON.stringify(payload) }, timeoutMs);
      if (!res.ok) throw Object.assign(new AdapterError('provider_http_error', res.status), { status: res.status });
      const cand = body && body.candidates && body.candidates[0];
      const parts = cand && cand.content && cand.content.parts || [];
      const u = body && body.usageMetadata || {};
      const input = Number.isSafeInteger(u.promptTokenCount) ? u.promptTokenCount : null;
      // Thinking tokens are billed as output; total - prompt is the conservative figure (same rule as utils/apiPricing).
      const out = Number.isSafeInteger(u.totalTokenCount) && input != null ? Math.max(u.candidatesTokenCount || 0, u.totalTokenCount - input) : null;
      return {
        text: parts.map((p) => (typeof p.text === 'string' ? p.text : '')).join(''),
        inputTokens: input, outputTokens: out, servedModel: body && body.modelVersion || null,
        finishReason: cand && cand.finishReason || null, truncated: !!(cand && cand.finishReason === 'MAX_TOKENS'),
        latencyMs, requestId: res.headers && res.headers.get && res.headers.get('x-request-id') || null,
      };
    },
  };
}

function createAdapter(cohort, { env = process.env, fetchImpl } = {}) {
  assertNotExcluded(cohort);
  const apiKey = env[cohort.apiKeyEnv];
  if (!cohort.apiKeyEnv || /^(GEMINI_API_KEY|ANTHROPIC_API_KEY|OPENAI_API_KEY)$/.test(cohort.apiKeyEnv)) {
    throw new AdapterError('production_credentials_forbidden', cohort.cohortId);
  }
  if (cohort.adapter === 'gemini') return createGeminiAdapter({ baseUrl: cohort.baseUrl || undefined, apiKey, fetchImpl });
  if (cohort.adapter === 'openai_compatible') {
    if (!cohort.baseUrl) throw new AdapterError('base_url_required', cohort.cohortId);
    return createOpenAICompatibleAdapter({ baseUrl: cohort.baseUrl, apiKey, tokenParam: cohort.tokenParam, fetchImpl });
  }
  throw new AdapterError('adapter_unknown', cohort.adapter);
}

module.exports = { AdapterError, assertNotExcluded, createAdapter, createGeminiAdapter, createOpenAICompatibleAdapter };
