'use strict';

// Compatibility export for the isolated evaluation runner. Its provider is now
// the same compact transport used by the production-safe reader port.
const { COMPACT_OUTPUT_SCHEMA, normalizeCompactReading } = require('../compactWire');
const { createAnthropicReaderProvider } = require('../providers');

function createCompactEvalProvider({ client }) {
  return createAnthropicReaderProvider({ client });
}

module.exports = { COMPACT_OUTPUT_SCHEMA, normalizeCompactReading, createCompactEvalProvider };
