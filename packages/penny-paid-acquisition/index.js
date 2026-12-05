'use strict';

/**
 * SPEC-252 / SPEC-253 — Penny paid acquisition platform evidence package.
 * SPEC-255 — First-party paid attribution evidence retrieval.
 * SPEC-256 — Campaign-to-lead economics alignment.
 */

const types = require('./types');
const accountResolution = require('./accountResolution');
const collector = require('./PaidPlatformEvidenceCollector');
const firstPartyAttribution = require('./FirstPartyAttributionEvidence');
const campaignLeadEconomics = require('./CampaignLeadEconomics');
const googleAds = require('./adapters/googleAds');
const googleAdsOperatorBrief = require('./googleAdsOperatorBrief');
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
  readMetaAdsEvidence: metaAds.readMetaAdsEvidence,
  readChatGptAdsEvidence: chatgptAds.readChatGptAdsEvidence,
  assessChatGptAdsProductionReadiness: chatgptAds.assessChatGptAdsProductionReadiness,
};
