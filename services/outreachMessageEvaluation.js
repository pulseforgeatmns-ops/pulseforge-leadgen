'use strict';

const { validatePaigeVariantCopy } = require('../packages/max/workspace/PaigeCopySafety');
const { deterministicChecks } = require('./paigeGovernedOutreachComposer');
const { portalRelevantForContext } = require('./tenantBusinessKnowledge');
const { checkEvidenceBoundClaims, checkTriggerClaim } = require('./paigeGovernancePolicy');

function evaluateOutreachMessage(message, context = {}) {
  const failures = [];
  const safety = validatePaigeVariantCopy(message);
  if (!safety.safe) failures.push(...(safety.reasons || ['unsafe_paige_copy']));
  failures.push(...deterministicChecks(message, context));
  const claimCheck = checkEvidenceBoundClaims(message, context);
  if (!claimCheck.ok) failures.push(claimCheck.code);
  const triggerCheck = checkTriggerClaim(message, context);
  if (!triggerCheck.ok) failures.push(triggerCheck.code);
  const body = String(message?.body || '');
  const rationale = String(context.targetingRationale || '').toLowerCase();
  const evidenceBlob = (context.evidenceStatements || []).join(' ').toLowerCase();
  if (/property manag/i.test(body) && !/property manag/i.test(rationale) && !/property manag/i.test(evidenceBlob)) {
    failures.push('property_manager_language_without_evidence');
  }
  const portal = portalRelevantForContext(
    { available: true, ...(context.tenantKnowledge || {}) },
  {
    ...context,
    facilityType: context.facilityType || context.facilityContext?.vertical,
  },
  );
  if (!portal.relevant && /client portal|customer portal/i.test(body)) {
    failures.push('irrelevant_portal_mention');
  }
  if (context.requireFirstNameGreeting && context.greetingName && !new RegExp(`^Hi ${context.greetingName}[,.]`, 'im').test(body)) {
    failures.push('missing_first_name_greeting');
  }
  return {
    ok: failures.length === 0,
    failures,
    disposition: failures.length ? 'defer' : 'approve',
  };
}

module.exports = {
  evaluateOutreachMessage,
};
