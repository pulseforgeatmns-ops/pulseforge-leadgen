'use strict';

const {
  maybeHandleCandidateExplainTurn,
  retrieveAcquisitionCandidateExplanation,
} = require('../packages/max/workspace/AcquisitionCandidateExplainability');

const EXPLAIN_RE = /\b(why (?:are we|did you) (?:contact|prioritize|reject)|what evidence|targeting rationale|why (?:this|that) (?:company|candidate|person|message))\b/i;

async function maybeAnswerCandidateExplainQuestion(req, { tenantId, question, context = {} } = {}) {
  if (!EXPLAIN_RE.test(String(question || ''))) return null;
  const pool = req.app?.locals?.pool || require('../db');
  const authorizedTenantId = String(tenantId);
  const actor = req.user || req.session?.user;
  if (!actor?.id) {
    return {
      ok: false,
      prose: 'An authenticated operator session is required to explain acquisition decisions.',
      error: 'authentication_required',
    };
  }
  return maybeHandleCandidateExplainTurn({
    question,
    authorizedTenantId,
    pool,
    context: {
      ...context,
      tenantId: authorizedTenantId,
      actorId: String(actor.id),
    },
  });
}

module.exports = {
  maybeAnswerCandidateExplainQuestion,
  retrieveAcquisitionCandidateExplanation,
};