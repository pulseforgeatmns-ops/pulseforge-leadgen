'use strict';

/**
 * Verified Anchor commercial claims derived from implemented portal and service surfaces.
 * Sources: public/anchor-portal.js, anchor portal schema, anchor copy doctrine.
 */

const VERIFIED_PORTAL_CAPABILITIES = Object.freeze([
  'Service visit history and completed service reports',
  'Issue reporting with status tracking',
  'Multi-location building selection when configured',
  'Visit request workflow for facility clients and operators',
  'Service scope visibility by location',
]);

const VERIFIED_SERVICE_CLAIMS = Object.freeze([
  'Local commercial cleaning across Greater Manchester, NH',
  'Recurring janitorial service and one-time cleaning quotes',
]);

const PROHIBITED_CLAIMS = Object.freeze([
  'Guaranteed lowest price',
  'Instant online quote binding',
  '24/7 emergency cleaning unless separately configured',
]);

function buildVerifiedAnchorKnowledge(overrides = {}) {
  return {
    available: true,
    tenantId: '10',
    businessName: 'Anchor Cleaning',
    geography: 'Greater Manchester, NH area',
    services: [...VERIFIED_SERVICE_CLAIMS],
    portalCapabilities: [...VERIFIED_PORTAL_CAPABILITIES],
    approvedClaims: [...VERIFIED_SERVICE_CLAIMS],
    prohibitedClaims: [...PROHIBITED_CLAIMS],
    brandVoice: 'Conversational, local, commercially direct, low pressure.',
    portalMentionWhen: [
      'Multi-location oversight',
      'Issue tracking and service visibility',
      'Facility operator coordinating multiple buildings',
    ],
    sources: [
      'public/anchor-portal.js',
      'utils/anchorPortalSchema.js',
      'utils/anchorCopyDoctrine.js',
    ],
    ...overrides,
  };
}

module.exports = {
  VERIFIED_PORTAL_CAPABILITIES,
  VERIFIED_SERVICE_CLAIMS,
  buildVerifiedAnchorKnowledge,
};