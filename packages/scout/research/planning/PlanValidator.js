'use strict';

/**
 * Deterministic authority over planner, reflector and investigator output.
 * Findings are CODE-GENERATED ({code, path}); model text is never echoed back
 * into a prompt, so a rejection cannot become an injection channel.
 *
 * The mission context is assembled by the caller from the approved mission and
 * the existing scheduler's own limits; this module owns no provider, budget or
 * persistence knowledge.
 *
 *   mission = {
 *     missionId, targetingHash,
 *     categories: Set<string>, cities: Set<string>,     // approved targeting
 *     serpQueries: number,                              // shared per-cycle query limit
 *     excludedPatterns: RegExp[],                       // vendor / contractor / job-directory phrasing
 *     observationIds: Set<string>,                      // funnel observations the plan may cite
 *   }
 */

const { PlanningContractError } = require('./contracts');

const key = (s) => String(s || '').toLowerCase().replace(/\s+/g, ' ').trim();
const f = (code, path) => ({ code, path });

function validatePlanAgainstMission(plan, mission) {
  const findings = [];
  if (plan.objectiveRef.missionId !== mission.missionId || plan.objectiveRef.targetingHash !== mission.targetingHash) findings.push(f('objective_mismatch', 'objectiveRef'));
  const hypotheses = new Set(plan.hypotheses.map((h) => h.id));
  if (hypotheses.size !== plan.hypotheses.length) findings.push(f('duplicate_hypothesis_id', 'hypotheses'));
  plan.hypotheses.forEach((h, i) => {
    if (!mission.categories.has(h.category)) findings.push(f('category_not_authorized', `hypotheses[${i}].category`));
    h.basisObservationIds.forEach((o) => { if (!mission.observationIds.has(o)) findings.push(f('unknown_observation', `hypotheses[${i}].basisObservationIds`)); });
  });
  if (plan.intents.length > mission.serpQueries) findings.push(f('exceeds_serp_budget', 'intents'));
  const ranks = new Set();
  const seen = new Set();
  plan.intents.forEach((it, i) => {
    const p = `intents[${i}]`;
    if (!mission.categories.has(it.category)) findings.push(f('category_not_authorized', `${p}.category`));
    if (![...mission.cities].some((c) => key(c) === key(it.city))) findings.push(f('city_not_authorized', `${p}.city`));
    if (mission.excludedPatterns.some((re) => re.test(it.queryText))) findings.push(f('excluded_phrase', `${p}.queryText`));
    if (!hypotheses.has(it.hypothesisId)) findings.push(f('unknown_hypothesis', `${p}.hypothesisId`));
    if (ranks.has(it.rank)) findings.push(f('duplicate_rank', `${p}.rank`)); ranks.add(it.rank);
    const dup = `${it.category}|${key(it.city)}|${key(it.queryText)}`;
    if (seen.has(dup)) findings.push(f('duplicate_intent', p)); seen.add(dup);
  });
  plan.abstentions.forEach((a, i) => {
    if (!mission.categories.has(a.category)) findings.push(f('category_not_authorized', `abstentions[${i}].category`));
  });
  if (!plan.intents.length && !plan.abstentions.length) findings.push(f('empty_plan_without_abstention', 'intents'));
  return { ok: findings.length === 0, findings };
}

/** Keeps only notes/changes whose cited facts all exist in the supplied funnel snapshot. */
function gateReflection(reflection, factIds, cycleRef) {
  const known = (list) => list.length > 0 && list.every((x) => factIds.has(x));
  const dropped = [];
  if (reflection.cycleRef.missionId !== cycleRef.missionId || reflection.cycleRef.cycleId !== cycleRef.cycleId) {
    return { diagnoses: [], notes: [], changes: [], dropped: [f('cycle_mismatch', 'cycleRef')] };
  }
  const diagnoses = reflection.diagnoses.filter((d, i) => known(d.citedFacts) || (dropped.push(f('uncited_diagnosis', `diagnoses[${i}]`)), false));
  const notes = reflection.proposedMemoryNotes.filter((n, i) => known(n.citedFacts) || (dropped.push(f('uncited_note', `proposedMemoryNotes[${i}]`)), false));
  const changes = reflection.proposedPlanChanges.filter((c, i) => known(c.citedFacts) || (dropped.push(f('uncited_change', `proposedPlanChanges[${i}]`)), false));
  return { diagnoses, notes, changes, dropped };
}

/** A next step may only point at a link already on the page or a query built from a quote that is on the page. */
function validateNextStepAgainstPage(step, { pageText, linkedUrls }) {
  const findings = [];
  const norm = (s) => String(s).toLowerCase().replace(/[‘’]/g, "'").replace(/[“”]/g, '"').replace(/\s+/g, ' ').trim();
  if (!norm(pageText).includes(norm(step.derivedFromQuote))) findings.push(f('quote_not_in_page', 'derivedFromQuote'));
  if (step.action === 'open_linked_page') {
    if (!linkedUrls.has(step.target)) findings.push(f('link_not_on_page', 'target'));
  } else if (!norm(step.derivedFromQuote).split(' ').some((w) => w.length > 3 && norm(step.target).includes(w))) {
    findings.push(f('query_not_derived_from_quote', 'target'));
  }
  return { ok: findings.length === 0, findings };
}

module.exports = { validatePlanAgainstMission, gateReflection, validateNextStepAgainstPage, PlanningContractError };
