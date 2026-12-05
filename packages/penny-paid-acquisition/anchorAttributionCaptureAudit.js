'use strict';

/**
 * SPEC-PENNY-GADS-005 — Repository-grounded Anchor website attribution capture audit.
 * Read-only classification; does not fetch live site HTML.
 */

const { ATTRIBUTION_FIELD_KEYS } = require('../../lib/walkthroughAttribution');
const { EXTERNAL_ATTRIBUTION_KEYS } = require('../../lib/leadQualificationOpportunityAdmission');

const SPEC = 'SPEC-PENNY-GADS-005';

const FIELD_STATE = Object.freeze({
  CAPTURED_AND_PERSISTED: 'CAPTURED_AND_PERSISTED',
  CAPTURED_NOT_PERSISTED: 'CAPTURED_NOT_PERSISTED',
  ACCEPTED_BY_BACKEND_NOT_CAPTURED: 'ACCEPTED_BY_BACKEND_NOT_CAPTURED',
  NOT_IMPLEMENTED: 'NOT_IMPLEMENTED',
  UNKNOWN: 'UNKNOWN',
});

const REPO_SURFACE = Object.freeze({
  anchorWebsiteCommercial: 'sites/anchor-cleaning/index.html',
  anchorWebsiteResidential: 'sites/anchor-cleaning/residential/index.html',
  walkthroughAttributionLib: 'lib/walkthroughAttribution.js',
  walkthroughRoute: 'routes/walkthrough.js',
  walkthroughCapture: 'lib/walkthroughCapture.js',
  agentActions: 'agent_actions.payload.attribution',
  prospects: 'prospects.acquisition_metadata / acquisition_source',
  leadQualificationReview: 'agent_actions lead_qualification_review',
  revenueOpportunity: 'opportunities attribution snapshot (leadQualificationOpportunityAdmission)',
});

/** Static pipeline contract derived from current repository implementation. */
const ANCHOR_ATTRIBUTION_PIPELINE = Object.freeze([
  {
    field: 'gclid',
    websiteSession: FIELD_STATE.CAPTURED_AND_PERSISTED,
    formSubmit: FIELD_STATE.CAPTURED_AND_PERSISTED,
    backendAccept: FIELD_STATE.CAPTURED_AND_PERSISTED,
    agentActions: FIELD_STATE.CAPTURED_AND_PERSISTED,
    prospectMirror: FIELD_STATE.CAPTURED_AND_PERSISTED,
    revenueOpportunityExternal: FIELD_STATE.CAPTURED_AND_PERSISTED,
    evidence: `${REPO_SURFACE.anchorWebsiteCommercial} sessionStorage; ${REPO_SURFACE.walkthroughAttributionLib}; ${REPO_SURFACE.walkthroughCapture}; EXTERNAL_ATTRIBUTION_KEYS (SPEC-PENNY-GADS-006)`,
  },
  {
    field: 'gbraid',
    websiteSession: FIELD_STATE.CAPTURED_AND_PERSISTED,
    formSubmit: FIELD_STATE.CAPTURED_AND_PERSISTED,
    backendAccept: FIELD_STATE.CAPTURED_AND_PERSISTED,
    agentActions: FIELD_STATE.CAPTURED_AND_PERSISTED,
    prospectMirror: FIELD_STATE.CAPTURED_AND_PERSISTED,
    revenueOpportunityExternal: FIELD_STATE.CAPTURED_AND_PERSISTED,
    evidence: 'Same pipeline as gclid; EXTERNAL_ATTRIBUTION_KEYS (SPEC-PENNY-GADS-006)',
  },
  {
    field: 'wbraid',
    websiteSession: FIELD_STATE.CAPTURED_AND_PERSISTED,
    formSubmit: FIELD_STATE.CAPTURED_AND_PERSISTED,
    backendAccept: FIELD_STATE.CAPTURED_AND_PERSISTED,
    agentActions: FIELD_STATE.CAPTURED_AND_PERSISTED,
    prospectMirror: FIELD_STATE.CAPTURED_AND_PERSISTED,
    revenueOpportunityExternal: FIELD_STATE.CAPTURED_AND_PERSISTED,
    evidence: 'Same pipeline as gclid; EXTERNAL_ATTRIBUTION_KEYS (SPEC-PENNY-GADS-006)',
  },
  {
    field: 'utm_source',
    websiteSession: FIELD_STATE.CAPTURED_AND_PERSISTED,
    formSubmit: FIELD_STATE.CAPTURED_AND_PERSISTED,
    backendAccept: FIELD_STATE.CAPTURED_AND_PERSISTED,
    agentActions: FIELD_STATE.CAPTURED_AND_PERSISTED,
    prospectMirror: FIELD_STATE.CAPTURED_AND_PERSISTED,
    revenueOpportunityExternal: FIELD_STATE.CAPTURED_AND_PERSISTED,
    evidence: `Copied in leadQualificationOpportunityAdmission EXTERNAL_ATTRIBUTION_KEYS`,
  },
  {
    field: 'utm_medium',
    websiteSession: FIELD_STATE.CAPTURED_AND_PERSISTED,
    formSubmit: FIELD_STATE.CAPTURED_AND_PERSISTED,
    backendAccept: FIELD_STATE.CAPTURED_AND_PERSISTED,
    agentActions: FIELD_STATE.CAPTURED_AND_PERSISTED,
    prospectMirror: FIELD_STATE.CAPTURED_AND_PERSISTED,
    revenueOpportunityExternal: FIELD_STATE.CAPTURED_AND_PERSISTED,
    evidence: 'EXTERNAL_ATTRIBUTION_KEYS',
  },
  {
    field: 'utm_campaign',
    websiteSession: FIELD_STATE.CAPTURED_AND_PERSISTED,
    formSubmit: FIELD_STATE.CAPTURED_AND_PERSISTED,
    backendAccept: FIELD_STATE.CAPTURED_AND_PERSISTED,
    agentActions: FIELD_STATE.CAPTURED_AND_PERSISTED,
    prospectMirror: FIELD_STATE.CAPTURED_AND_PERSISTED,
    revenueOpportunityExternal: FIELD_STATE.CAPTURED_AND_PERSISTED,
    evidence: 'EXTERNAL_ATTRIBUTION_KEYS',
  },
  {
    field: 'utm_term',
    websiteSession: FIELD_STATE.CAPTURED_AND_PERSISTED,
    formSubmit: FIELD_STATE.CAPTURED_AND_PERSISTED,
    backendAccept: FIELD_STATE.CAPTURED_AND_PERSISTED,
    agentActions: FIELD_STATE.CAPTURED_AND_PERSISTED,
    prospectMirror: FIELD_STATE.CAPTURED_AND_PERSISTED,
    revenueOpportunityExternal: FIELD_STATE.CAPTURED_AND_PERSISTED,
    evidence: 'EXTERNAL_ATTRIBUTION_KEYS',
  },
  {
    field: 'utm_content',
    websiteSession: FIELD_STATE.CAPTURED_AND_PERSISTED,
    formSubmit: FIELD_STATE.CAPTURED_AND_PERSISTED,
    backendAccept: FIELD_STATE.CAPTURED_AND_PERSISTED,
    agentActions: FIELD_STATE.CAPTURED_AND_PERSISTED,
    prospectMirror: FIELD_STATE.CAPTURED_AND_PERSISTED,
    revenueOpportunityExternal: FIELD_STATE.CAPTURED_AND_PERSISTED,
    evidence: 'EXTERNAL_ATTRIBUTION_KEYS',
  },
  {
    field: 'landing_page_url',
    websiteSession: FIELD_STATE.CAPTURED_AND_PERSISTED,
    formSubmit: FIELD_STATE.CAPTURED_AND_PERSISTED,
    backendAccept: FIELD_STATE.CAPTURED_AND_PERSISTED,
    agentActions: FIELD_STATE.CAPTURED_AND_PERSISTED,
    prospectMirror: FIELD_STATE.CAPTURED_AND_PERSISTED,
    revenueOpportunityExternal: FIELD_STATE.UNKNOWN,
    evidence: 'Set on landing in anchor site JS; persisted in attribution.raw',
  },
  {
    field: 'referrer',
    websiteSession: FIELD_STATE.CAPTURED_AND_PERSISTED,
    formSubmit: FIELD_STATE.CAPTURED_AND_PERSISTED,
    backendAccept: FIELD_STATE.CAPTURED_AND_PERSISTED,
    agentActions: FIELD_STATE.CAPTURED_AND_PERSISTED,
    prospectMirror: FIELD_STATE.CAPTURED_AND_PERSISTED,
    revenueOpportunityExternal: FIELD_STATE.UNKNOWN,
    evidence: 'document.referrer + server Referer merge in walkthroughAttribution',
  },
  {
    field: 'campaign_id',
    websiteSession: FIELD_STATE.CAPTURED_AND_PERSISTED,
    formSubmit: FIELD_STATE.CAPTURED_AND_PERSISTED,
    backendAccept: FIELD_STATE.CAPTURED_AND_PERSISTED,
    agentActions: FIELD_STATE.CAPTURED_AND_PERSISTED,
    prospectMirror: FIELD_STATE.CAPTURED_AND_PERSISTED,
    revenueOpportunityExternal: FIELD_STATE.CAPTURED_AND_PERSISTED,
    evidence: 'Manual URL params / Google Ads value track params when present',
  },
  {
    field: 'first_touch_attribution',
    websiteSession: FIELD_STATE.NOT_IMPLEMENTED,
    formSubmit: FIELD_STATE.NOT_IMPLEMENTED,
    backendAccept: FIELD_STATE.NOT_IMPLEMENTED,
    agentActions: FIELD_STATE.NOT_IMPLEMENTED,
    prospectMirror: FIELD_STATE.NOT_IMPLEMENTED,
    revenueOpportunityExternal: FIELD_STATE.NOT_IMPLEMENTED,
    evidence: 'Session merge preserves earliest paid signals but no durable first-touch store',
  },
  {
    field: 'last_touch_attribution',
    websiteSession: FIELD_STATE.CAPTURED_AND_PERSISTED,
    formSubmit: FIELD_STATE.CAPTURED_AND_PERSISTED,
    backendAccept: FIELD_STATE.CAPTURED_AND_PERSISTED,
    agentActions: FIELD_STATE.CAPTURED_AND_PERSISTED,
    prospectMirror: FIELD_STATE.CAPTURED_AND_PERSISTED,
    revenueOpportunityExternal: FIELD_STATE.UNKNOWN,
    evidence: 'Submission-time getSubmissionAttribution() only',
  },
]);

function buildAnchorWebsiteAttributionAudit() {
  return {
    spec: SPEC,
    readOnly: true,
    liveSiteVerified: false,
    disclaimer: 'Classifications reflect repository code; production Gate 2 run should confirm live goanchorcleaning.com behavior.',
    supportedQueryKeys: ATTRIBUTION_FIELD_KEYS,
    revenueExternalKeys: EXTERNAL_ATTRIBUTION_KEYS,
    surfaces: REPO_SURFACE,
    fields: ANCHOR_ATTRIBUTION_PIPELINE,
    gtagOfflineConversions: {
      implemented: true,
      evidence: 'sites/anchor-cleaning/index.html sendAdsConversion on phone + form submit',
      persistedToPulseforge: FIELD_STATE.NOT_IMPLEMENTED,
    },
  };
}

function classifyAttributionField(fieldName) {
  const row = ANCHOR_ATTRIBUTION_PIPELINE.find((entry) => entry.field === fieldName);
  return row || null;
}

module.exports = {
  SPEC,
  FIELD_STATE,
  buildAnchorWebsiteAttributionAudit,
  classifyAttributionField,
  ANCHOR_ATTRIBUTION_PIPELINE,
};