'use strict';

/**
 * Provider port for the Evidence Reader.
 *
 *   { name, buildRequest(input) -> params, estimateUsd(params) -> number|null,
 *     complete(params, { timeoutMs, signal }) -> { finish, rawStopReason, text, servedModel, usage } }
 *
 * The Anthropic adapter takes an injected `messages.create` client. In
 * the reader's canonical budget port is the single metering point. This
 * module never constructs a client and never reads credentials.
 */

const { estimateClaudeReservation, modelRates } = require('../../../utils/apiPricing');
const { COMPACT_OUTPUT_SCHEMA, normalizeCompactReading } = require('./compactWire');
const { SYSTEM_PROMPT, MAX_TOKENS, buildUserContent } = require('./prompt');

// The API adds a structured-output system prompt of unstated size and counts the schema, neither of
// which the shared bytes-based reservation names. This bound states them explicitly: every byte of
// the request is at least one token, the system block is priced at the 1h cache-write premium (2x),
// and 4096 + 1024 bytes cover the injected structured-output prompt and request envelope.
const STRUCTURED_OUTPUT_ALLOWANCE_BYTES = 4096 + 1024;
const bytesOf = (v) => (v === undefined ? 0 : Buffer.byteLength(JSON.stringify(v), 'utf8'));
function structuredReservationUsd(params) {
  const rates = modelRates(params.model);
  if (!rates || !Number.isSafeInteger(params.max_tokens) || params.max_tokens < 1) return null;
  const inputTokensUpper = bytesOf(params.system) * 2 + bytesOf(params.messages) + bytesOf(params.output_config)
    + bytesOf(params.tools) + STRUCTURED_OUTPUT_ALLOWANCE_BYTES;
  return (inputTokensUpper * rates[0] + params.max_tokens * rates[1]) / 1e6;
}
function readerReservationUsd(params) {
  const shared = estimateClaudeReservation(params);
  const own = structuredReservationUsd(params);
  return shared == null || own == null ? null : Math.max(shared, own);
}

function finishFor(stopReason) {
  if (stopReason === 'end_turn') return 'complete';
  if (stopReason === 'max_tokens') return 'truncated';
  if (stopReason === 'refusal') return 'refused';
  return 'other';
}

function createAnthropicReaderProvider({ client } = {}) {
  if (!client || !client.messages || typeof client.messages.create !== 'function') {
    throw new Error('Evidence Reader requires an injected Anthropic-compatible client');
  }
  return {
    name: 'anthropic',
    buildRequest({ model, pageText, category, pageUrl, now }) {
      return {
        model,
        max_tokens: MAX_TOKENS,
        system: [{ type: 'text', text: SYSTEM_PROMPT, cache_control: { type: 'ephemeral' } }],
        messages: [{ role: 'user', content: buildUserContent({ pageText, category, pageUrl, now }) }],
        output_config: { effort: 'low', format: { type: 'json_schema', schema: COMPACT_OUTPUT_SCHEMA } },
      };
    },
    // Null means unpriced: the reader refuses an unpriced call (fail closed).
    estimateUsd: (params) => readerReservationUsd(params),
    async complete(params, { timeoutMs, signal } = {}) {
      const response = await client.messages.create(params, { signal, timeout: timeoutMs, maxRetries: 0 });
      const rawStopReason = response && response.stop_reason ? response.stop_reason : null;
      const block = ((response && response.content) || []).find((b) => b && b.type === 'text');
      let text = block ? block.text : null;
      if (finishFor(rawStopReason) === 'complete' && typeof text === 'string') {
        try {
          const raw = JSON.parse(text);
          if (raw && raw.publicationDateJson !== undefined) text = JSON.stringify(normalizeCompactReading(raw));
        } catch { /* Strict canonical validation in EvidenceReader degrades closed. */ }
      }
      return {
        finish: finishFor(rawStopReason),
        rawStopReason,
        text,
        servedModel: response && typeof response.model === 'string' ? response.model : null,
        usage: response && response.usage ? {
          input_tokens: response.usage.input_tokens ?? null,
          output_tokens: response.usage.output_tokens ?? null,
          cache_read_input_tokens: response.usage.cache_read_input_tokens ?? null,
          cache_creation_input_tokens: response.usage.cache_creation_input_tokens ?? null,
        } : null,
      };
    },
  };
}

const isReaderProvider = (p) => Boolean(p && typeof p.name === 'string'
  && typeof p.buildRequest === 'function' && typeof p.estimateUsd === 'function' && typeof p.complete === 'function');

module.exports = { createAnthropicReaderProvider, isReaderProvider, finishFor, structuredReservationUsd, STRUCTURED_OUTPUT_ALLOWANCE_BYTES };
