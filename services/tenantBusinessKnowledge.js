'use strict';

const anchorClaims = Object.freeze({
  tenantId: '10',
  businessName: 'Anchor Cleaning',
  geography: 'Greater Manchester, NH area',
  services: [
    'Commercial janitorial and office cleaning',
    'Recurring service contracts and one-time deep cleans',
  ],
  segments: ['Facility operators', 'Property managers', 'Office and commercial sites'],
  differentiators: [
    'Local owner-operated team',
    'Client portal for requests and service visibility when relevant to the account',
  ],
  approvedClaims: [
    'We serve commercial facilities throughout Greater Manchester.',
    'We can provide a quote for recurring or one-time cleaning.',
  ],
  prohibitedClaims: [
    'Guaranteed lowest price',
    '24/7 emergency response unless explicitly configured',
    'Property management expertise when the prospect is not a property manager',
  ],
  brandVoice: 'Conversational, local, commercially direct, low pressure.',
  portalMentionWhen: [
    'Multi-location oversight',
    'Centralized cleaning requests',
    'Property management coordination',
  ],
});

const DEFAULT_BY_TENANT = Object.freeze({
  10: anchorClaims,
});

function getTenantBusinessKnowledge(tenantId, overrides = {}) {
  const base = DEFAULT_BY_TENANT[String(tenantId)] || null;
  if (!base) {
    return {
      available: false,
      tenantId: String(tenantId),
      reason: 'tenant_business_knowledge_not_configured',
    };
  }
  return {
    available: true,
    tenantId: String(tenantId),
    ...base,
    ...overrides,
  };
}

function portalRelevantForContext(knowledge, context = {}) {
  if (!knowledge?.available) return { relevant: false, reason: 'knowledge_unavailable' };
  const facilityType = String(context.facilityType || '').toLowerCase();
  const signals = knowledge.portalMentionWhen || [];
  if (facilityType.includes('property') || facilityType.includes('multi')) {
    return { relevant: true, reason: 'multi_site_or_property_context', signals };
  }
  if (context.multiLocation === true) {
    return { relevant: true, reason: 'multi_location_signal', signals };
  }
  return { relevant: false, reason: 'standalone_site', signals };
}

module.exports = {
  getTenantBusinessKnowledge,
  portalRelevantForContext,
  anchorClaims,
};