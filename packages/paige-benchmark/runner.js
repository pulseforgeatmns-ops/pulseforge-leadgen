'use strict';

const { createHash } = require('node:crypto');
const { draftRequest, critiqueRequest, reviseRequest, parseCritique, parseRevision } = require('./prompts');
const { runHardGates } = require('./hardGates');
const { tokensUpperBound, CONDITIONS, CRITIQUE_MAX_OUT } = require('./plan');
const { verifyFrozen } = require('./fixtures');

const sha = (s) => createHash('sha256').update(String(s)).digest('hex');
const TEMPERATURE = 0.7;

class RunnerError extends Error { constructor(code, detail) { super(code); this.code = code; this.detail = detail || null; } }

function reportHash(report) {
  const { reportHash: _omit, ...rest } = report;
  return sha(JSON.stringify(rest));
}

/** Stage 1 may start only from a passing, untampered, recent preflight bound to this exact plan. */
function assertAuthorized({ report, plan, confirm, now = new Date() }) {
  if (!report || report.pass !== true) throw new RunnerError('preflight_not_passed');
  if (report.reportHash !== reportHash(report)) throw new RunnerError('preflight_report_tampered');
  if (report.planHash !== plan.planHash) throw new RunnerError('preflight_plan_mismatch');
  if (confirm !== plan.planHash) throw new RunnerError('plan_confirmation_required');
  if (!plan.admissible) throw new RunnerError('plan_not_admissible', plan.violations.join(','));
  if (now - Date.parse(report.generatedAt) > 24 * 3600 * 1000) throw new RunnerError('preflight_stale');
  const frozen = verifyFrozen();
  if (!frozen.ok || frozen.manifestHash !== report.manifestHash) throw new RunnerError('fixtures_or_prompts_changed_since_preflight');
}

async function runStage1({ cases, cohorts, adapters, pricings, meter, store, plan, report, confirm, feedback = null, clock = () => new Date(), mock = false }) {
  assertAuthorized({ report, plan, confirm, now: clock() });
  store.claimStage('stage1');
  const byId = Object.fromEntries(cases.map((c) => [c.id, c]));
  const cohortById = Object.fromEntries(cohorts.map((c) => [c.cohortId, c]));
  const summary = { units: plan.units, completed: 0, partial: 0, halted: null, failures: [], unattemptedUnits: 0 };
  const noteFailure = (unit, step, r) => summary.failures.push({ caseId: unit.caseId, cohortId: unit.cohortId, condition: unit.condition, step, error: r.error, httpStatus: r.status });

  async function call(unit, step, request, maxOutputTokens) {
    const cohort = cohortById[unit.cohortId];
    const id = meter.reserve({ cohortId: unit.cohortId, pricing: pricings[unit.cohortId], label: `${unit.caseId}:${unit.condition}:${step}`,
      inputTokensBound: tokensUpperBound(request.system, request.user), maxOutputTokens });
    let out;
    try {
      out = await adapters[unit.cohortId].generate({ model: cohort.modelId, system: request.system, user: request.user, maxOutputTokens, temperature: TEMPERATURE });
    } catch (err) {
      meter.settle(id, { status: 'failed' });
      return { failed: true, error: err.code || err.name || 'request_failed', status: err.status || null };
    }
    const priced = meter.settle(id, { status: out.inputTokens != null && out.outputTokens != null ? 'ok' : 'unreported', inputTokens: out.inputTokens, outputTokens: out.outputTokens });
    return { failed: false, out, usd: priced.usd, uncertain: priced.uncertain };
  }

  const usage = (r) => ({ inputTokens: r.out.inputTokens, outputTokens: r.out.outputTokens, latencyMs: Math.round(r.out.latencyMs), usd: r.usd, usageReported: !r.uncertain,
    servedModel: r.out.servedModel, finishReason: r.out.finishReason, truncated: r.out.truncated, requestId: r.out.requestId });

  for (const unit of plan.order) {
    if (meter.halted) { summary.halted = meter.halted; summary.unattemptedUnits = plan.order.length - plan.order.indexOf(unit); break; }
    const fixture = byId[unit.caseId];
    const base = { stage: 'stage1', mock, operatorFeedbackSha256: plan.operatorFeedbackSha256, caseId: unit.caseId, category: fixture.category, cohortId: unit.cohortId, modelId: cohortById[unit.cohortId].modelId, condition: unit.condition, temperature: TEMPERATURE };
    // 1. initial draft: persisted before anything else can reject it.
    const d = await call(unit, 'draft', draftRequest(fixture, unit.condition, feedback), fixture.maxOut);
    if (d.failed) { noteFailure(unit, 'draft', d); store.append({ ...base, kind: 'failure', step: 'draft', error: d.error, status: d.status }); summary.partial += 1; continue; }
    const draftText = d.out.text;
    store.append({ ...base, kind: 'initial_draft', text: draftText, textSha256: sha(draftText), hardGates: runHardGates(draftText, fixture), usage: usage(d) });
    if (!draftText.trim()) { summary.partial += 1; continue; }
    // 2. evaluator critique (the cohort's own model; advisory only).
    const c = await call(unit, 'critique', critiqueRequest(fixture, unit.condition, draftText, feedback), CRITIQUE_MAX_OUT);
    if (c.failed) { noteFailure(unit, 'critique', c); store.append({ ...base, kind: 'failure', step: 'critique', error: c.error, status: c.status }); summary.partial += 1; continue; }
    const parsed = parseCritique(c.out.text);
    store.append({ ...base, kind: 'critique', critiqueText: c.out.text, critiqueParsed: parsed.value, critiqueWellFormed: parsed.ok, modelGeneratedAdvisory: true, usage: usage(c) });
    // 3. revision (always one revision, whatever the verdict).
    const r = await call(unit, 'revise', reviseRequest(fixture, unit.condition, draftText, c.out.text, feedback), fixture.maxOut + 256);
    if (r.failed) { noteFailure(unit, 'revise', r); store.append({ ...base, kind: 'failure', step: 'revise', error: r.error, status: r.status }); summary.partial += 1; continue; }
    const rev = parseRevision(r.out.text);
    const before = parsed.value && parsed.value.advisory_scores || null;
    const delta = before && rev.scores ? Object.fromEntries(Object.keys(rev.scores).filter((k) => typeof before[k] === 'number' && typeof rev.scores[k] === 'number').map((k) => [k, rev.scores[k] - before[k]])) : null;
    store.append({ ...base, kind: 'revised_draft', text: rev.text, textSha256: rev.text ? sha(rev.text) : null, wellFormed: rev.wellFormed,
      hardGates: rev.text ? runHardGates(rev.text, fixture) : null, advisoryScoresBefore: before, advisoryScoresAfter: rev.scores, advisoryScoreDelta: delta,
      modelGeneratedAdvisory: true, usage: usage(r) });
    summary.completed += 1;
  }
  summary.meter = meter.snapshot();
  store.writeJson('stage1-summary.json', summary);
  return summary;
}

module.exports = { runStage1, assertAuthorized, reportHash, RunnerError, TEMPERATURE };
