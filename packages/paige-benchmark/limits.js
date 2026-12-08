'use strict';

/**
 * PAIGE-QUALITY-001 Stage 1 limits. These are authorization terms, not tunables:
 * a change here is a change to what the operator approved.
 */

const STAGE1 = Object.freeze({
  stage: 'stage1',
  cases: 9,
  cohorts: 5,
  requestsPerCaseCohort: 6, // 2 conditions x (draft + critique + revision)
  maxRequests: 270,
  maxInputTokens: 1_620_000,
  maxOutputTokens: 1_105_920,
  maxUsd: 11,
});

const PROGRAM = Object.freeze({ maxUsd: 22 });

// Per-request ceilings derived from the stage totals, so no single request can
// consume more than its share even if the others are cheap.
const PER_REQUEST = Object.freeze({
  maxInputTokens: STAGE1.maxInputTokens / STAGE1.maxRequests, // 6000
  maxOutputTokens: STAGE1.maxOutputTokens / STAGE1.maxRequests, // 4096
});

const PRICING_MAX_AGE_DAYS = 7;

module.exports = { STAGE1, PROGRAM, PER_REQUEST, PRICING_MAX_AGE_DAYS };
