'use strict';

/**
 * ANCHOR-ACQ-TARGET-002 — detect when the program's active source mission already
 * implements the canonical trigger-event targeting revision (no successor needed).
 */

const {
  resolveTriggerEventTargeting,
  targetingStrategyHash,
} = require('../packages/acquisition-mission/AnchorTriggerEventTargeting');
const cfg = require('../config/anchorTriggerEventTargeting');
const { buildTargetingStrategy } = require('./anchorTriggerEventMissionRevision');

function canonicalTargetingFingerprint() {
  const strategy = buildTargetingStrategy();
  return {
    strategy,
    targetingStrategyHash: targetingStrategyHash(strategy),
    specId: cfg.SPEC_ID,
    version: cfg.TARGETING_VERSION,
  };
}

/**
 * @param {object} source — acquisition_missions row (with payload)
 * @returns {{ satisfied: boolean, reason: string|null, activeTargetingHash: string|null, canonicalTargetingHash: string }}
 */
function evaluateRevisionSatisfaction(source) {
  const canonical = canonicalTargetingFingerprint();
  const active = resolveTriggerEventTargeting(source);
  if (!active) {
    return {
      satisfied: false,
      reason: 'source_missing_trigger_targeting',
      activeTargetingHash: null,
      canonicalTargetingHash: canonical.targetingStrategyHash,
    };
  }
  if (active.specId !== canonical.specId) {
    return {
      satisfied: false,
      reason: 'spec_id_mismatch',
      activeTargetingHash: targetingStrategyHash(active),
      canonicalTargetingHash: canonical.targetingStrategyHash,
    };
  }
  if (active.version !== canonical.version) {
    return {
      satisfied: false,
      reason: 'targeting_version_mismatch',
      activeTargetingHash: targetingStrategyHash(active),
      canonicalTargetingHash: canonical.targetingStrategyHash,
    };
  }
  const activeHash = targetingStrategyHash(active);
  if (activeHash !== canonical.targetingStrategyHash) {
    return {
      satisfied: false,
      reason: 'targeting_strategy_hash_mismatch',
      activeTargetingHash: activeHash,
      canonicalTargetingHash: canonical.targetingStrategyHash,
    };
  }
  return {
    satisfied: true,
    reason: null,
    activeTargetingHash: activeHash,
    canonicalTargetingHash: canonical.targetingStrategyHash,
  };
}

module.exports = {
  canonicalTargetingFingerprint,
  evaluateRevisionSatisfaction,
};