'use strict';

/**
 * SPEC-PENNY-GADS-006 — Node-native Gate 6 source safety checks (no rg/git grep).
 */

const {
  assertGate2SourcesExcludeMutateEndpoints,
  scanSourceTextForMutateReferences,
  FORBIDDEN_MUTATE_PATTERNS,
} = require('./gate2SourceSafety');

const DEFAULT_GATE6_MUTATE_SCAN_REL_PATHS = Object.freeze([
  'packages/penny-paid-acquisition/adapters/googleAdsGate2Evidence.js',
  'packages/penny-paid-acquisition/googleAdsGate2Audit.js',
  'packages/penny-paid-acquisition/googleAdsGate6Audit.js',
  'packages/penny-paid-acquisition/revenueAttributionReadModel.js',
  'packages/penny-paid-acquisition/visualWorkspaceGate6Contract.js',
  'packages/penny-paid-acquisition/pulseforgeOutcomeLinkageAudit.js',
  'scripts/verifySpecPennyGads005Gate2Production.js',
  'scripts/verifySpecPennyGads006RevenueAttribution.js',
]);

function assertGate6SourcesExcludeMutateEndpoints(options = {}) {
  return assertGate2SourcesExcludeMutateEndpoints({
    repoRoot: options.repoRoot,
    relPaths: options.relPaths || [...DEFAULT_GATE6_MUTATE_SCAN_REL_PATHS],
  });
}

module.exports = {
  DEFAULT_GATE6_MUTATE_SCAN_REL_PATHS,
  FORBIDDEN_MUTATE_PATTERNS,
  scanSourceTextForMutateReferences,
  assertGate6SourcesExcludeMutateEndpoints,
};
