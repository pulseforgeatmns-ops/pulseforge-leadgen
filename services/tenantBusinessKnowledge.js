'use strict';

const { buildVerifiedAnchorKnowledge } = require('../utils/anchorVerifiedBusinessKnowledge');

const DEFAULT_BY_TENANT = Object.freeze({
  10: buildVerifiedAnchorKnowledge(),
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
  if (knowledge.tenantId === '10' && context.tenantId === '10' && context[require('./anchorV3').REVIEWED] === true)
    return { relevant:true, reason:'reviewed_anchor_v3' };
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
  buildVerifiedAnchorKnowledge,
};