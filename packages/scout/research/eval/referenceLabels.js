'use strict';

// Separate, versioned scoring reference for the next evaluation. The authored
// corpus and the captured live artifact are immutable inputs, not rewritten.
const { createHash } = require('node:crypto');

const ORIGINAL = 'original';
const N07_OPENING_V1 = 'n07-opening-v1';
const N07_ID = 'n07_wrong_party_in_sentence';
const N07_SOURCE_SHA256 = 'b138acac087e88882fc6c1556594ccdb023d4fa32557cf2909894a71c6416049';
const N07_TRUTH = Object.freeze({
  buyer: 'Northgate Plastics', city: 'Londonderry', eventDate: '2026-12-01', category: 'opening_or_expansion',
});

function referenceCases(cases, version = ORIGINAL) {
  if (version === ORIGINAL) return cases;
  if (version !== N07_OPENING_V1) throw Object.assign(new Error('unknown reference label version'), { code: 'reference_labels_unknown' });
  const target = cases.filter((c) => c.id === N07_ID);
  if (target.length !== 1 || target[0].truth.length !== 0
    || createHash('sha256').update(target[0].pageText).digest('hex') !== N07_SOURCE_SHA256) {
    throw Object.assign(new Error('n07 source or original label changed'), { code: 'reference_source_mismatch' });
  }
  return cases.map((c) => c.id === N07_ID ? { ...c, truth: [N07_TRUTH] } : c);
}

module.exports = { ORIGINAL, N07_OPENING_V1, N07_ID, N07_SOURCE_SHA256, N07_TRUTH, referenceCases };
