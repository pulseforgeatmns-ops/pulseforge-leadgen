'use strict';

/**
 * SPEC-PENNY-GADS-005 — Redact secrets before Gate 2 reports leave the process.
 */

const SECRET_KEY_PATTERN = /token|secret|password|authorization|refresh/i;

function redactScalar(value) {
  if (value == null) return value;
  const text = String(value);
  if (text.length > 12 && /^(ya29\.|1\/\/)/.test(text)) return '[REDACTED_TOKEN]';
  return text;
}

function redactGate2Report(value, depth = 0) {
  if (depth > 12) return '[TRUNCATED]';
  if (value == null) return value;
  if (Array.isArray(value)) return value.map((row) => redactGate2Report(row, depth + 1));
  if (typeof value !== 'object') return redactScalar(value);
  const out = {};
  for (const [key, child] of Object.entries(value)) {
    if (SECRET_KEY_PATTERN.test(key)) {
      out[key] = child ? '[REDACTED]' : child;
    } else {
      out[key] = redactGate2Report(child, depth + 1);
    }
  }
  return out;
}

module.exports = {
  redactGate2Report,
};