'use strict';

const { createHash } = require('node:crypto');
const { STAGE1, PER_REQUEST } = require('./limits');
const { draftRequest, critiqueRequest, reviseRequest } = require('./prompts');
const { costUsd } = require('./pricing');

const CONDITIONS = Object.freeze(['native', 'pipeline']);
const CRITIQUE_MAX_OUT = 1024;
const SCORES_ALLOWANCE = 256;

// Upper bound, not an estimate: tokenizers differ, so bytes/3 with headroom.
const tokensUpperBound = (system, user) => Math.ceil(Buffer.byteLength(`${system}\n${user}`, 'utf8') / 3) + 64;

function stepBounds(fixture, condition, step, feedback = null) {
  const draftOut = fixture.maxOut;
  const dummyDraft = 'x'.repeat(draftOut * 4);
  const dummyCritique = 'x'.repeat(CRITIQUE_MAX_OUT * 4);
  if (step === 'draft') { const r = draftRequest(fixture, condition, feedback); return { input: tokensUpperBound(r.system, r.user), output: draftOut }; }
  if (step === 'critique') { const r = critiqueRequest(fixture, condition, dummyDraft, feedback); return { input: tokensUpperBound(r.system, r.user), output: CRITIQUE_MAX_OUT }; }
  const r = reviseRequest(fixture, condition, dummyDraft, dummyCritique, feedback);
  return { input: tokensUpperBound(r.system, r.user), output: draftOut + SCORES_ALLOWANCE };
}

/** Order: case-major, then cohort, then condition, so a halt leaves balanced coverage. */
function buildPlan({ cases, cohorts, pricings, feedback = null, feedbackSha256 = null }) {
  const units = [];
  for (const c of cases) for (const k of cohorts) for (const cond of CONDITIONS) units.push({ caseId: c.id, cohortId: k.cohortId, condition: cond });
  const byId = Object.fromEntries(cases.map((c) => [c.id, c]));
  let requests = 0; let input = 0; let output = 0; let usd = 0; const violations = [];
  for (const u of units) {
    const p = pricings[u.cohortId];
    for (const step of ['draft', 'critique', 'revise']) {
      const b = stepBounds(byId[u.caseId], u.condition, step, feedback);
      requests += 1; input += b.input; output += b.output;
      if (b.input > PER_REQUEST.maxInputTokens) violations.push(`${u.caseId}:${u.condition}:${step}:input_ceiling`);
      if (b.output > PER_REQUEST.maxOutputTokens) violations.push(`${u.caseId}:${u.condition}:${step}:output_ceiling`);
      if (p) usd += costUsd(p, b.input, b.output);
    }
  }
  if (requests > STAGE1.maxRequests) violations.push('request_cap');
  if (input > STAGE1.maxInputTokens) violations.push('input_token_cap');
  if (output > STAGE1.maxOutputTokens) violations.push('output_token_cap');
  if (Object.keys(pricings).length !== cohorts.length) violations.push('pricing_incomplete');
  else if (usd > STAGE1.maxUsd) violations.push('stage_spend_cap');
  // Reconciliation of the experiment's arithmetic (asserted in tests/accounting.test.js).
  const accounting = {
    caseModelCombinations: cases.length * cohorts.length,
    conditions: CONDITIONS.length,
    units: units.length,
    requestsPerUnit: 3,
    requests,
    independentDrafts: units.length,         // one first draft per unit; no draft depends on another
    critiques: units.length,                 // one per independent draft
    revisions: units.length,                 // dependent: each is derived from its own draft and critique
    blindSamples: units.length * 2,          // every first draft and every revision is shown blind
  };
  const body = { accounting, operatorFeedbackSha256: feedbackSha256, units: units.length, requests, worstCaseInputTokens: input, worstCaseOutputTokens: output, worstCaseUsd: Number(usd.toFixed(4)), violations, order: units };
  const planHash = createHash('sha256').update(JSON.stringify({ ...body, pricings, feedbackSha256 })).digest('hex');
  return { ...body, planHash, admissible: violations.length === 0 };
}

module.exports = { buildPlan, stepBounds, tokensUpperBound, CONDITIONS, CRITIQUE_MAX_OUT };
