'use strict';

/**
 * Bounded replanning with an explicit blocked state (executive amendment).
 *
 * There is deliberately no path from here to "run the static schedule": a
 * missing, rejected or late plan yields up to `maxReplans` further attempts,
 * then `blocked`, with discretionary research spend forbidden. Running the
 * deterministic schedule while blocked is a separate, explicit, expiring
 * decision (`authorizeDegradedBaseline`), never an automatic result of this loop.
 *
 * Pure orchestration over injected ports:
 *   reserve()                          metered budget reservation for one planner call; throws if refused
 *   propose({attempt, feedback})       model port returning a raw plan object; may throw
 * Neither port is a database, provider SDK, scheduler or persistence handle.
 */

const { validatePlan, PlanningContractError } = require('./contracts');
const { validatePlanAgainstMission } = require('./PlanValidator');

const DEFAULT_MAX_REPLANS = 2;

const UNBLOCK = Object.freeze({
  planner_budget_refused: 'authorize planner spend inside the research budget, or accept a time-boxed degraded baseline',
  plan_rejected: 'review the validator findings; the plan, mission targeting or budget limits are inconsistent',
  planner_unavailable: 'restore the planner provider, or accept a time-boxed degraded baseline',
});

// Feedback is code-generated. A model-chosen key name must never be echoed back, so an unknown field
// reports only its parent path, and any other path is reduced to identifier characters.
function safeFinding(err) {
  if (!(err instanceof PlanningContractError)) return { code: 'invalid_plan', path: 'plan' };
  let path = String(err.detail).split('=')[0];
  if (err.code === 'planning_unknown_field') path = path.replace(/\.[^.\]]*$/, '');
  return { code: err.code, path: /^[A-Za-z0-9_.\[\]]{1,80}$/.test(path) ? path : 'plan' };
}

function blocked(reasonCode, attempts, findings) {
  return {
    state: 'blocked', plan: null, attempts,
    blocked: { reasonCode, findings, unblockAction: UNBLOCK[reasonCode], discretionarySpendPermitted: false, replenishmentStatus: 'blocked' },
  };
}

async function runPlanningCycle({ propose, reserve, mission, maxReplans = DEFAULT_MAX_REPLANS } = {}) {
  if (typeof propose !== 'function' || typeof reserve !== 'function' || !mission) throw new Error('runPlanningCycle requires propose, reserve and mission');
  const limit = Math.min(Math.max(0, Math.trunc(maxReplans)), 5) + 1;
  const attempts = [];
  let feedback = [];
  for (let attempt = 1; attempt <= limit; attempt += 1) {
    try { await reserve({ operation: 'scout_research_planner', attempt }); } catch (err) {
      if (err.code === 'scout_research_interrupted') throw err;
      attempts.push({ attempt, outcome: 'budget_refused', findings: [], ...(err.name === 'BudgetRefusal' ? { refusal: err.code } : {}) });
      return blocked('planner_budget_refused', attempts, []);
    }
    let raw;
    try { raw = await propose({ attempt, feedback }); } catch (err) {
      if (err.code === 'scout_research_interrupted') throw err;
      attempts.push({ attempt, outcome: 'provider_error', findings: [{ code: 'provider_error', path: 'propose' }] });
      feedback = [{ code: 'provider_error', path: 'propose' }];
      continue;
    }
    let plan;
    try { plan = validatePlan(raw); } catch (err) {
      const findings = [safeFinding(err)];
      attempts.push({ attempt, outcome: 'schema_rejected', findings });
      feedback = findings;
      continue;
    }
    const verdict = validatePlanAgainstMission(plan, mission);
    if (verdict.ok) {
      attempts.push({ attempt, outcome: 'accepted', findings: [] });
      return { state: 'planned', plan, attempts, blocked: null };
    }
    attempts.push({ attempt, outcome: 'mission_rejected', findings: verdict.findings });
    feedback = verdict.findings;
  }
  const last = attempts[attempts.length - 1];
  const onlyProviderErrors = attempts.every((a) => a.outcome === 'provider_error');
  return blocked(onlyProviderErrors ? 'planner_unavailable' : 'plan_rejected', attempts, last ? last.findings : []);
}

/**
 * The only way a blocked cycle may run the deterministic schedule: an executive
 * operator's recorded, scoped, spend-capped, expiring decision. Max may RECOMMEND
 * (recorded as `recommendedBy`) but is never the approver; a decision approved by
 * a non-human or by Max is refused. Renewal requires demonstrated commercial
 * value from the earlier degraded window. Returns a verdict; it grants nothing by
 * itself (the caller must still pass it through the existing mission authorization path).
 */
const MAX_DEGRADED_MS = 72 * 60 * 60 * 1000;
const NON_APPROVERS = /^(?:max|scout|planner|reflector|investigator|system|agent|bot|cron)\b/i;

function authorizeDegradedBaseline(decision, { now = new Date(), missionId } = {}) {
  const problems = [];
  const d = decision || {};
  const text = (v, min) => typeof v === 'string' && v.trim().length >= min;
  if (d.missionId !== missionId) problems.push('mission_mismatch');
  if (!text(d.approvedBy, 3) || NON_APPROVERS.test(d.approvedBy.trim())) problems.push('executive_operator_required');
  if (d.approverRole !== 'executive_operator') problems.push('executive_operator_required');
  if (!text(d.scope, 10)) problems.push('scope_required');
  if (!text(d.rationale, 20)) problems.push('rationale_required');
  if (!text(d.expectedOutcome, 20)) problems.push('expected_outcome_required');
  if (!(typeof d.spendCeilingUsd === 'number' && Number.isFinite(d.spendCeilingUsd) && d.spendCeilingUsd > 0)) problems.push('spend_ceiling_required');
  const expires = Date.parse(d.expiresAt);
  if (!Number.isFinite(expires)) problems.push('expiry_required');
  else if (expires <= now.getTime()) problems.push('expired');
  else if (expires - now.getTime() > MAX_DEGRADED_MS) problems.push('expiry_too_long');
  if (d.renewalOf != null) {
    const v = d.renewalEvidence || {};
    const shown = v.priorDecisionId === d.renewalOf && Number.isFinite(v.qualifiedCandidates) && v.qualifiedCandidates > 0
      && typeof v.commercialValueNote === 'string' && v.commercialValueNote.trim().length >= 20;
    if (!shown) problems.push('renewal_requires_demonstrated_commercial_value');
  }
  return problems.length ? { allowed: false, problems: [...new Set(problems)] }
    : { allowed: true, label: 'degraded_baseline', expiresAt: new Date(expires).toISOString(), spendCeilingUsd: d.spendCeilingUsd, scope: d.scope.trim() };
}

module.exports = { DEFAULT_MAX_REPLANS, MAX_DEGRADED_MS, runPlanningCycle, authorizeDegradedBaseline };
