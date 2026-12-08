'use strict';

// Only the Anthropic error body and request ID are eligible for evaluation
// artifacts. Never serialize the SDK error, response, headers, or request.
function safeText(value, max) {
  if (typeof value !== 'string') return null;
  return value.replace(/[\x00-\x1f\x7f]/g, ' ')
    .replace(/sk-ant-[A-Za-z0-9_-]+/gi, '[redacted]')
    .replace(/\bBearer\s+[^\s,;]+/gi, 'Bearer [redacted]')
    .replace(/["']?\b(x-api-key|api[_ -]?key|authorization)["']?\s*[:=]\s*["']?[^"'\s,;}]+["']?/gi, '$1: [redacted]')
    .slice(0, max);
}

function sanitizedProviderError(err) {
  if (!err || !Number.isInteger(err.status)) return null;
  const body = err.error && err.error.error;
  const type = safeText(body && body.type, 80) || safeText(err.type, 80);
  const message = safeText(body && body.message, 600);
  const requestId = safeText(err.requestID || (err.headers && typeof err.headers.get === 'function'
    ? err.headers.get('request-id') : null), 120);
  return { status: err.status, type, message, requestId };
}

function diagnosticClient(client, onError) {
  return { messages: { create: async (...args) => {
    try { return await client.messages.create(...args); } catch (err) {
      onError(sanitizedProviderError(err));
      throw err;
    }
  } } };
}

module.exports = { sanitizedProviderError, diagnosticClient };
