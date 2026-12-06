'use strict';

const { facilityResearchRecoveryAdmissionActive } = require('./anchorFacilityResearch');

const FACILITY_BUYER_ROLE_TERMS_ID = 'facility_buyer_operational_v1';

const FACILITY_BUYER_ROLE_TERMS = Object.freeze([
  'facilities',
  'facility',
  'operations',
  'property',
  'maintenance',
  'business manager',
  'general manager',
]);

function missionScopeFromAdmissionContext(admissionContext = {}) {
  const segments = admissionContext.missionSegments;
  return {
    segment: admissionContext.missionSegment || null,
    eligibleSubsegments: Array.isArray(segments) ? segments : [],
  };
}

function facilityBuyerContactResolutionActive({ clientId, admissionContext, env = process.env }) {
  if (Number(clientId) !== 10) return false;
  const scope = missionScopeFromAdmissionContext(admissionContext);
  return facilityResearchRecoveryAdmissionActive(String(clientId), scope, env);
}

function resolveScoutContactResolutionIntent({ clientId, admissionContext, env = process.env } = {}) {
  if (facilityBuyerContactResolutionActive({ clientId, admissionContext, env })) {
    return {
      contactResolutionIntent: 'facility_buyer',
      requestedRoleTerms: [...FACILITY_BUYER_ROLE_TERMS],
      requestedRoleTermsId: FACILITY_BUYER_ROLE_TERMS_ID,
      jobTitle: 'facilities',
      titleIncludes: [...FACILITY_BUYER_ROLE_TERMS],
    };
  }
  return {
    contactResolutionIntent: 'owner',
    requestedRoleTerms: ['owner'],
    requestedRoleTermsId: 'owner_default',
    jobTitle: 'owner',
    titleIncludes: ['owner'],
  };
}

function enrichmentOptionsFromIntent(intent = {}, extras = {}) {
  return {
    ...extras,
    titleIncludes: intent.titleIncludes,
    contactResolutionIntent: intent.contactResolutionIntent,
    requestedRoleTerms: intent.requestedRoleTerms,
    requestedRoleTermsId: intent.requestedRoleTermsId,
  };
}

function contactResolutionTelemetryFromEnriched(intent = {}, enriched = null, verification = null) {
  const sources = Array.isArray(enriched?.source) ? enriched.source : [enriched?.source].filter(Boolean);
  const providerSelected = sources[0] === 'scraped' ? 'scraped' : (sources[0] || 'none');
  return {
    contactResolutionIntent: intent.contactResolutionIntent || 'owner',
    requestedRoleTerms: intent.requestedRoleTermsId || intent.requestedRoleTerms || ['owner'],
    providerSelected: enriched?.email ? providerSelected : 'none',
    observedContactTitle: enriched?.title || null,
    emailResolved: Boolean(enriched?.email),
    emailVerified: verification ? verification.emailVerified === true : false,
  };
}

module.exports = {
  FACILITY_BUYER_ROLE_TERMS,
  FACILITY_BUYER_ROLE_TERMS_ID,
  missionScopeFromAdmissionContext,
  facilityBuyerContactResolutionActive,
  resolveScoutContactResolutionIntent,
  enrichmentOptionsFromIntent,
  contactResolutionTelemetryFromEnriched,
};