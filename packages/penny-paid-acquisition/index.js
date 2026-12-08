'use strict';

/**
 * SPEC-252 / SPEC-253 — Penny paid acquisition platform evidence package.
 * SPEC-255 — First-party paid attribution evidence retrieval.
 * SPEC-256 — Campaign-to-lead economics alignment.
 * SPEC-PENNY-GADS-005 — First-party revenue attribution + acquisition workspace.
 */

const types = require('./types');
const accountResolution = require('./accountResolution');
const collector = require('./PaidPlatformEvidenceCollector');
const firstPartyAttribution = require('./FirstPartyAttributionEvidence');
const campaignLeadEconomics = require('./CampaignLeadEconomics');
const googleAds = require('./adapters/googleAds');
const googleAdsOperatorBrief = require('./googleAdsOperatorBrief');
const googleAdsGate2Evidence = require('./adapters/googleAdsGate2Evidence');
const googleAdsGate2Audit = require('./googleAdsGate2Audit');
const googleAdsGate6Audit = require('./googleAdsGate6Audit');
const googleAdsGate7Audit = require('./googleAdsGate7Audit');
const revenueAttributionReadModel = require('./revenueAttributionReadModel');
const visualWorkspaceGate6Contract = require('./visualWorkspaceGate6Contract');
const visualWorkspaceGate7Contract = require('./visualWorkspaceGate7Contract');
const performanceFunnel = require('./performanceFunnel');
const firstPartyAcquisition = require('./firstPartyAcquisitionReadModel');
const acquisitionWorkspace = require('./acquisitionWorkspace');
const diagnosticEvidenceContract = require('./diagnosticEvidenceContract');
const diagnosticEvidenceCollector = require('./diagnosticEvidenceCollector');
const diagnosticBaselineSignificance = require('./diagnosticBaselineSignificance');
const metaAds = require('./adapters/metaAds');
const chatgptAds = require('./adapters/chatgptAds');
const stubPlatform = require('./adapters/stubPlatform');

module.exports = {
  ...types,
  ...accountResolution,
  ...collector,
  ...firstPartyAttribution,
  ...campaignLeadEconomics,
  googleAds,
  metaAds,
  chatgptAds,
  stubPlatform,
  readGoogleAdsEvidence: googleAds.readGoogleAdsEvidence,
  assessGoogleAdsReadiness: googleAds.assessGoogleAdsReadiness,
  buildGoogleAdsReadinessInspection: googleAds.buildGoogleAdsReadinessInspection,
  resolveGoogleAdsApiVersion: googleAds.resolveGoogleAdsApiVersion,
  AUTH_FAILURE_STAGE: googleAds.AUTH_FAILURE_STAGE,
  AUTH_FAILURE_KIND: googleAds.AUTH_FAILURE_KIND,
  sanitizeAuthPublicMessage: googleAds.sanitizeAuthPublicMessage,
  recommendGoogleAdsNextAction: googleAdsOperatorBrief.recommendGoogleAdsNextAction,
  buildGoogleAdsOperatorBrief: googleAdsOperatorBrief.buildGoogleAdsOperatorBrief,
  formatGoogleAdsOperatorBriefText: googleAdsOperatorBrief.formatGoogleAdsOperatorBriefText,
  loadGoogleAdsOperatorBriefSection: googleAdsOperatorBrief.loadGoogleAdsOperatorBriefSection,
  readGoogleAdsGate2PlatformEvidence: googleAdsGate2Evidence.readGoogleAdsGate2PlatformEvidence,
  runGoogleAdsGate2Audit: googleAdsGate2Audit.runGoogleAdsGate2Audit,
  runGoogleAdsGate6Audit: googleAdsGate6Audit.runGoogleAdsGate6Audit,
  runGoogleAdsGate7Audit: googleAdsGate7Audit.runGoogleAdsGate7Audit,
  loadRevenueAttributionReadModel: revenueAttributionReadModel.loadRevenueAttributionReadModel,
  buildRevenueAttributionRecords: revenueAttributionReadModel.buildRevenueAttributionRecords,
  aggregateRevenueAttributionMetrics: revenueAttributionReadModel.aggregateRevenueAttributionMetrics,
  buildVisualWorkspaceGate6Contract: visualWorkspaceGate6Contract.buildVisualWorkspaceGate6Contract,
  buildVisualWorkspaceGate7Contract: visualWorkspaceGate7Contract.buildVisualWorkspaceGate7Contract,
  buildPerformanceFunnel: performanceFunnel.buildPerformanceFunnel,
  ATTRIBUTION_SCOPE: firstPartyAcquisition.ATTRIBUTION_SCOPE,
  MEASURE_SOURCE: firstPartyAcquisition.MEASURE_SOURCE,
  buildFirstPartyAcquisitionReadModel: firstPartyAcquisition.buildFirstPartyAcquisitionReadModel,
  loadFirstPartyAcquisitionBundle: firstPartyAcquisition.loadFirstPartyAcquisitionBundle,
  buildPennyAcquisitionWorkspace: acquisitionWorkspace.buildPennyAcquisitionWorkspace,
  loadPennyAcquisitionWorkspace: acquisitionWorkspace.loadPennyAcquisitionWorkspace,
  // SPEC-PENNY-GADS-009 PR 1: library only, not wired into any production path.
  collectDiagnosticEvidence: diagnosticEvidenceCollector.collectDiagnosticEvidence,
  buildDiagnosticCapabilityMatrix: diagnosticEvidenceCollector.buildCapabilityMatrix,
  diagnosticEvidenceContract,
  // GADS-009 PR 2: pure computation on PR 1 evidence; no production caller yet.
  buildDiagnosticBaselines: diagnosticBaselineSignificance.buildDiagnosticBaselines,
  selectPennyAcquisitionObjects: acquisitionWorkspace.selectPennyAcquisitionObjects,
  readMetaAdsEvidence: metaAds.readMetaAdsEvidence,
  readChatGptAdsEvidence: chatgptAds.readChatGptAdsEvidence,
  assessChatGptAdsProductionReadiness: chatgptAds.assessChatGptAdsProductionReadiness,
};
