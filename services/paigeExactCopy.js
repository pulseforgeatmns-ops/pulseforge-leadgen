'use strict';

const { hash, fail } = require('../packages/acquisition-mission/DailyOutboundPolicy');
const { validateAnchorCopyDoctrine } = require('../utils/anchorCopyDoctrine');
const { evaluateOutreachMessage } = require('./outreachMessageEvaluation');

// Operator text is already the final wire text, including its reviewed footer.
// Never normalize whitespace, synthesize a CTA, substitute a template or call a writer.
function contentDigest(copy) {
  const { subject, body } = copy || {};
  if (typeof subject !== 'string' || typeof body !== 'string' || !subject.trim() || !body.trim()
      || /[\r\n]/.test(subject) || /[\r\u0000<>]/.test(body)
      || /&(?:#\d+|#x[\da-f]+|\w+);/i.test(body)) fail('exact_copy_invalid');
  return hash([subject, body]);
}

function validateExact(copy, context) {
  const digest = contentDigest(copy);
  const footer = copy.body.slice(copy.body.lastIndexOf('\n\n') + 2);
  if (!copy.body.includes('\n\n') || !/\b(advertisement|commercial (?:email|message|offer)|solicitation)\b/i.test(footer)
      || !/\breply\b[^\n]*\b(?:unsubscribe|stop|opt out)\b/i.test(footer)
      || !/\d.*[a-z].*\b[A-Z]{2}\s+\d{5}(?:-\d{4})?\b/i.test(footer)) fail('exact_compliance_footer');
  if (!validateAnchorCopyDoctrine(copy).ok) fail('exact_copy_doctrine');
  const evaluation = evaluateOutreachMessage(copy, context);
  if (!evaluation.ok) fail('exact_copy_evaluation');
  return { digest, evaluation };
}

function materializeExact({ copy, scope }, variant, context, crm, decision) {
  const { digest, evaluation } = validateExact(copy, context);
  if (context.tenantId !== '10' || scope.tenantId !== context.tenantId ||
      scope.candidateId !== variant.candidateId || scope.contentDigest !== digest ||
      scope.decisionHash !== decision.record_hash || decision.prospect_id !== scope.prospectId ||
      decision.company_id !== scope.companyId || scope.companyId !== String(crm.company_id) ||
      scope.prospectId !== String(crm.prospect_id || crm.id) ||
      scope.email !== crm.email.trim().toLowerCase() || scope.company !== crm.company_name ||
      variant.companyName !== crm.company_name) fail('exact_copy_binding');
  return { ok:true, message:{ subject:copy.subject, body:copy.body }, evaluation,
    provenance:{ composer:'paige_operator_exact', operatorId:scope.operatorId,
      contentDigest:digest, approval:hash(scope), supersedes:scope.priorRevision } };
}

module.exports = { contentDigest, validateExact, materializeExact };
