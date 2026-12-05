'use strict';

/**
 * SPEC-OUTCOME-001 — Governed Operator Outcome Ingestion
 *
 * Platform capability. Not Penny-specific.
 */

const types = require('./types');
const OutcomeIntent = require('./OutcomeIntent');
const EntityResolution = require('./EntityResolution');
const EntityCatalog = require('./EntityCatalog');
const LifecyclePlan = require('./LifecyclePlan');
const OutcomePreview = require('./OutcomePreview');
const OutcomeCommit = require('./OutcomeCommit');
const Authorization = require('./Authorization');
const OutcomeReadModel = require('./OutcomeReadModel');
const LivingWorkspaceContract = require('./LivingWorkspaceContract');
const OutcomeIngestion = require('./OutcomeIngestion');

module.exports = {
  ...types,
  ...OutcomeIntent,
  ...EntityResolution,
  ...EntityCatalog,
  ...LifecyclePlan,
  ...OutcomePreview,
  ...OutcomeCommit,
  ...Authorization,
  ...OutcomeReadModel,
  ...LivingWorkspaceContract,
  ...OutcomeIngestion,
};
