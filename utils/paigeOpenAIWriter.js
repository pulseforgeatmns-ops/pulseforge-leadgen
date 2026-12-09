'use strict';

const { isPaigeOpenAIModel } = require('./paigeWriting');

function fail(code) { return Object.assign(new Error(code), { code }); }

function textOf(content) {
  if (typeof content === 'string') return content;
  return (Array.isArray(content) ? content : []).map(block => block?.text || '').join('\n');
}

function createPaigeOpenAIClient({ apiKey = process.env.OPENAI_API_KEY, fetchImpl = globalThis.fetch } = {}) {
  if (!apiKey || typeof fetchImpl !== 'function') return null;
  return {
    messages: {
      async create(params) {
        if (!isPaigeOpenAIModel(params.model)) throw fail('paige_openai_model_unapproved');
        if (!Number.isSafeInteger(params.max_tokens) || params.max_tokens < 1 || params.max_tokens > 4096) {
          throw fail('paige_openai_output_cap_invalid');
        }
        const messages = params.messages || [];
        if (!Array.isArray(messages) || messages.some(m => !['user', 'assistant'].includes(m.role))) {
          throw fail('paige_openai_messages_invalid');
        }
        const response = await fetchImpl('https://api.openai.com/v1/responses', {
          method: 'POST',
          headers: { 'content-type': 'application/json', authorization: `Bearer ${apiKey}` },
          signal: AbortSignal.timeout(60000),
          body: JSON.stringify({
            model: params.model,
            instructions: textOf(params.system),
            input: messages.map(m => ({ role: m.role, content: textOf(m.content) })),
            max_output_tokens: params.max_tokens,
            store: false,
            tools: [],
          }),
        });
        if (!response.ok) throw fail(`paige_openai_http_${response.status}`);
        const body = await response.json();
        if (body.model !== params.model || body.status !== 'completed') throw fail('paige_openai_response_unverified');
        const text = (body.output || []).flatMap(item => item.content || [])
          .filter(item => item.type === 'output_text' && typeof item.text === 'string')
          .map(item => item.text).join('');
        if (!text) throw fail('paige_writer_returned_no_text_block');
        return {
          id: body.id || null, type: 'message', role: 'assistant', model: body.model,
          content: [{ type: 'text', text }], stop_reason: 'end_turn',
          usage: { input_tokens: body.usage?.input_tokens ?? null, output_tokens: body.usage?.output_tokens ?? null },
        };
      },
    },
  };
}

module.exports = { createPaigeOpenAIClient };
