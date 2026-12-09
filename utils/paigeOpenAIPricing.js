'use strict';

// Standard text rates per million tokens, checked 2026-12-09 in the isolated
// Paige benchmark. These estimates require a fresh operator approval before use.
const RATES = Object.freeze({
  'gpt-6.2-sol': Object.freeze({ input: 2, output: 10 }),
  'gpt-6.1-terra': Object.freeze({ input: 1, output: 5 }),
});
const BASIS = 'paige_openai_standard_text_2026_12_09';

function fail(code) { return Object.assign(new Error(code), { code }); }
function approvedRates(model, env = process.env) {
  const rates = RATES[model];
  if (!rates || String(env.PAIGE_OPENAI_PRICING_APPROVED_MODELS || '').split(',').map(s => s.trim()).includes(model) === false) {
    throw fail('paige_openai_pricing_unapproved');
  }
  return rates;
}
function reservationUsd(params, env = process.env) {
  const rates = approvedRates(params.model, env);
  const bytes = Buffer.byteLength(JSON.stringify({ system: params.system, messages: params.messages }), 'utf8') + 4096;
  if (bytes > 180000) throw fail('paige_openai_input_unbounded');
  // One token per UTF-8 byte, plus a 4096-byte margin, is conservative for text.
  return (bytes * rates.input + params.max_tokens * rates.output) / 1e6;
}
function usageCostUsd(model, usage, env = process.env) {
  const rates = approvedRates(model, env);
  const input = usage?.input_tokens; const output = usage?.output_tokens;
  if (!Number.isSafeInteger(input) || input < 0 || !Number.isSafeInteger(output) || output < 0 || input + output < 1) {
    throw fail('paige_openai_usage_missing');
  }
  // Cached input receives the full input rate, so no unapproved discount is assumed.
  return (input * rates.input + output * rates.output) / 1e6;
}

module.exports = { BASIS, RATES, approvedRates, reservationUsd, usageCostUsd };
