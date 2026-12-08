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

function stepBounds(fixture, condition, step) {
  const draftOut = fixture.maxOut;
  const dummyDraft = 'x'.repeat(draftOut * 4);
  const dummyCritique = 'x'.repeat(CRITIQUE_MAX_OUT * 4);
  if (step === 'draft') { const r = draftRequest(fixture, condition); return { input: tokensUpperBound(r.system, r.user), output: draftOut }; }
  if (step === 'critique') { const r = critiqueRequest(fixture, condition, dummyDraft); return { input: tokensUpperBound(r.system, r.user), output: CRITIQUE_MAX_OUT }; }
  const r = reviseRequest(fixture, condition, dummyDraft, dummyCritique);
  return { input: tokensUpperBound(r.system, r.user), output: draftOut + SCORES_ALLOWANCE };
}

/** Order: case-major, then cohort, then condition, so a halt leaves balanced coverage. */
function buildPlan({ cases, cohorts, pricings }) {
  const units = [];
  for (const c of cases) for (const k of cohorts) for (const cond of CONDITIONS) units.push({ caseId: c.id, cohortId: k.cohortId, condition: cond });
  const byId = Object.fromEntries(cases.map((c) => [c.id, c]));
  let requests = 0; let input = 0; let output = 0; let usd = 0; const violations = [];
  for (const u of units) {
    const p = pricings[u.cohortId];
    for (const step of ['draft', 'critique', 'revise']) {
      const b = stepBounds(byId[u.caseId], u.condition, step);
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
  const body = { units: units.length, requests, worstCaseInputTokens: input, worstCaseOutputTokens: output, worstCaseUsd: Number(usd.toFixed(4)), violations, order: units };
  const planHash = createHash('sha256').update(JSON.stringify({ ...body, pricings })).digest('hex');
  return { ...body, planHash, admissible: violations.length === 0 };
}

module.exports = { buildPlan, stepBounds, tokensUpperBound, CONDITIONS, CRITIQUE_MAX_OUT };
