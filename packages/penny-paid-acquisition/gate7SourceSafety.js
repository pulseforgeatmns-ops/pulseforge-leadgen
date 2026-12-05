'use strict';

/**
 * SPEC-PENNY-GADS-007 — Node-native Gate 7 source safety checks (no shell utilities).
 */

const {
  assertGate2SourcesExcludeMutateEndpoints,
  scanSourceTextForMutateReferences,
  FORBIDDEN_MUTATE_PATTERNS,
} = require('./gate2SourceSafety');

const DEFAULT_GATE7_MUTATE_SCAN_REL_PATHS = Object.freeze([
  'packages/penny-paid-acquisition/adapters/googleAdsGate2Evidence.js',
  'packages/penny-paid-acquisition/googleAdsGate2Audit.js',
  'packages/penny-paid-acquisition/googleAdsGate6Audit.js',
  'packages/penny-paid-acquisition/googleAdsGate7Audit.js',
  'packages/penny-paid-acquisition/revenueAttributionReadModel.js',
  'packages/penny-paid-acquisition/performanceFunnel.js',
  'packages/penny-paid-acquisition/campaignPerformanceDiagnosis.js',
  'packages/penny-paid-acquisition/keywordPerformanceDiagnosis.js',
  'packages/penny-paid-acquisition/searchTermIntentDiagnosis.js',
  'packages/penny-paid-acquisition/leadQualityDiagnosis.js',
  'packages/penny-paid-acquisition/performanceDiagnosticEngine.js',
  'packages/penny-paid-acquisition/performanceRecommendations.js',
  'packages/penny-paid-acquisition/visualWorkspaceGate7Contract.js',
  'scripts/verifySpecPennyGads006RevenueAttribution.js',
  'scripts/verifySpecPennyGads007PerformanceDiagnosis.js',
]);

function assertGate7SourcesExcludeMutateEndpoints(options = {}) {
  return assertGate2SourcesExcludeMutateEndpoints({
    repoRoot: options.repoRoot,
    relPaths: options.relPaths || [...DEFAULT_GATE7_MUTATE_SCAN_REL_PATHS],
  });
}

module.exports = {
  DEFAULT_GATE7_MUTATE_SCAN_REL_PATHS,
  FORBIDDEN_MUTATE_PATTERNS,
  scanSourceTextForMutateReferences,
  assertGate7SourcesExcludeMutateEndpoints,
};
