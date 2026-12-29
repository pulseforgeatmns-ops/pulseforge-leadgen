'use strict';

/**
 * Canonical Max prioritization at STAGES.UNDERSTAND.
 * Consumes mission-bound discovery intelligence — never CRM campaign state.
 */

const amo = require('../../acquisition-mission');
const {
  SPECIALISTS,
} = amo;
const {
  buildExecutionInput,
  createExecutionResult,
  executeSpecialist,
  EXECUTION_STATUSES,
} = amo;
const {
  buildMissionExecutionContext,
  buildRuntimeDependencies,
} = require('../../acquisition-mission/MissionExecutionContext');
const { maxInput } = require('../../acquisition-mission/SpecialistInputs');
const { findLatestDiscoveryContribution } = require('../../acquisition-mission/DiscoveryPresentation');
const {
  evaluateMaxPriorLearningInfluence,
  applyMaxPriorLearningAdjustments,
} = require('./MaxPriorLearningInfluence');

function asText(value) {
  if (value == null) return '';
  return String(value).trim();
}

function buildTimingFromPlan(plan, mission) {
  const campaign = asText(mission && mission.campaign) || asText(plan && plan.campaign);
  if (campaign) return campaign;
  return 'current quarter';
}

function buildPrioritiesFromDiscovery(discoveryPayload, plan) {
  const ranked = Array.isArray(discoveryPayload.rankedProspects)
    ? discoveryPayload.rankedProspects
    : [];
  const opportunities = Array.isArray(discoveryPayload.opportunities)
    ? discoveryPayload.opportunities
    : [];
  const source = ranked.length ? ranked : opportunities;
  const segment = asText(plan && plan.market && (plan.market.segment || plan.market.label))
    || 'target segment';

  const eligibility = discoveryPayload.dailyOutboundEligibility;
  const eligible = eligibility
    ? source.filter(row => eligibility[String(row.id || row.companyId)]?.eligible === true)
    : source;
  return eligible.slice(0, 5).map((row, index) => {
    const companyId = row.companyId || row.crmCompanyId || null;
    const prospectId = row.prospectId
      || (row.id && companyId && String(row.id) !== String(companyId) ? row.id : null)
      || null;
    const candidateId = row.candidateId || companyId || row.id || null;
    return {
    rank: index + 1,
    segment,
    id: row.id || candidateId,
    candidateId,
    companyId: companyId || row.id || null,
    prospectId,
    name: row.name || null,
    fit: row.fit != null ? Number(row.fit) : null,
    timing: row.timing != null ? Number(row.timing) : null,
    confidence: row.confidence != null ? Number(row.confidence) : null,
    rationale:
      row.rationale
      || row.targetingRationale
      || (row.intelligenceBrief && row.intelligenceBrief.summary)
      || null,
    targetingRationale: row.targetingRationale || row.rationale || null,
    targetingAlignment: row.targetingAlignment || null,
    evidence: Array.isArray(row.evidence) ? row.evidence : [],
    vertical: row.vertical || null,
    facilityBuyer: row.facilityBuyer === true,
  };
  });
}

function buildObjectivesFromPlan(plan, mission) {
  const success = (plan && (plan.successMetric || plan.success)) || {};
  const objectives = [];
  if (success.metric || success.type) {
    objectives.push({
      text: `Achieve ${success.target != null ? success.target : 1} ${success.metric || success.type}.`,
      metric: success.metric || success.type,
      target: success.target,
    });
  }
  const objective = asText((plan && plan.objective) || (mission && mission.objective));
  if (objective) objectives.push({ text: objective });
  return objectives.length ? objectives : [{ text: 'Advance qualified discovery prospects toward outreach.' }];
}

function buildRecommendationsFromDiscovery(discoveryPayload) {
  const recs = [];
  const mir = discoveryPayload.missionIntelligenceReport || null;
  if (mir && mir.recommendation && mir.recommendation.summary) {
    recs.push(String(mir.recommendation.summary));
  }
  const ranked = Array.isArray(discoveryPayload.rankedProspects)
    ? discoveryPayload.rankedProspects
    : [];
  if (ranked[0] && ranked[0].name) {
    recs.push(`Prioritize ${ranked[0].name} as the first acquisition focus.`);
  }
  for (const signal of (discoveryPayload.buyingSignals || []).slice(0, 3)) {
    const label = typeof signal === 'string' ? signal : signal && signal.label;
    if (label) recs.push(`Act on buying signal: ${label}`);
  }
  return recs.length ? recs : ['Proceed with ranked discovery prospects.'];
}

function buildConstraintsFromPlan(plan, discoveryPayload) {
  const fromPlan = ((plan && plan.constraints) || []).map((row) =>
    (typeof row === 'string' ? row : row.label || row.text)
  );
  const fromDiscovery = ((discoveryPayload && discoveryPayload.constraints) || []).map((row) =>
    (typeof row === 'string' ? row : row.label || row.text)
  );
  const merged = [...fromPlan, ...fromDiscovery].filter(Boolean);
  return merged.length ? merged : ['Operator voice'];
}

function buildPrioritizationPayload(mission, discoveryPayload, plan) {
  const mir = discoveryPayload.missionIntelligenceReport || null;
  const priorities = buildPrioritiesFromDiscovery(discoveryPayload, plan);
  const objectives = buildObjectivesFromPlan(plan, mission);
  const recommendations = buildRecommendationsFromDiscovery(discoveryPayload);
  const objectiveReason =
    (mir && mir.recommendation && mir.recommendation.summary)
    || (objectives[0] && objectives[0].text)
    || 'Mission objective aligns with discovered commercial opportunities.';

  return {
    priorities,
    objectives,
    objectiveReason,
    timing: buildTimingFromPlan(plan, mission),
    recommendations,
    constraints: buildConstraintsFromPlan(plan, discoveryPayload),
    confidence: discoveryPayload.confidence != null ? discoveryPayload.confidence : null,
    evidence: discoveryPayload.evidence || [],
    buyingSignals: discoveryPayload.buyingSignals || [],
    missionIntelligenceReport: mir,
  };
}

function findLatestScoutDiscovery(contributions = [], mission = null) {
  return findLatestDiscoveryContribution(contributions, mission);
}

async function qualifyPrioritizationPayload(prioritizationPayload, executionInput) {
  const mission = executionInput.mission
    || (executionInput.executionContext && executionInput.executionContext.mission)
    || null;
  const pool = executionInput.pool
    || executionInput.runtimeDependencies?.pool
    || executionInput.store?.pool;
  const program = executionInput.program
    || executionInput.specialistInput?.program
    || mission?.program
    || {};
  const tenantId = String(mission?.tenantId || mission?.clientId || '');
  const { anchorAcquisitionGatesActive } = require('../../../utils/anchorAcquisitionGates');
  if (!anchorAcquisitionGatesActive(tenantId, mission || {}, program)) {
    return prioritizationPayload;
  }
  if (!pool) throw Object.assign(new Error('qualification_store_required'), { code: 'qualification_store_required' });
  const { applyFacilityBuyerQualification } = require('../../../services/acquisitionFacilityBuyerQualification');
  if (tenantId === '10' && mission.structuredMission?.anchorV3 && mission.crmPreparation) {
    const { bindPriorities } = require('../../../services/anchorV3CrmHandoff');
    prioritizationPayload = await bindPriorities(pool, mission, prioritizationPayload);
  }
  return applyFacilityBuyerQualification(prioritizationPayload, {
    mission,
    pool,
    programId: program.id || program.programId || null,
  });
}

async function runMaxPrioritization(executionInput = {}) {
  const specialistInput = executionInput.specialistInput || {};
  const plan = specialistInput.structuredMission;
  const discovery = specialistInput.discovery;
  const transactionId = executionInput.transactionId;

  if (!plan) {
    return createExecutionResult({
      specialist: SPECIALISTS.MAX,
      transactionId,
      status: EXECUTION_STATUSES.BLOCKED,
      reason: 'Structured mission plan is required for Max prioritization.',
      requiredPrecondition: 'structured_mission',
    });
  }
  if (
    !discovery
    || (
      !(discovery.rankedProspects && discovery.rankedProspects.length)
      && !(discovery.companies && discovery.companies.length)
      && !(discovery.opportunities && discovery.opportunities.length)
    )
  ) {
    return createExecutionResult({
      specialist: SPECIALISTS.MAX,
      transactionId,
      status: EXECUTION_STATUSES.BLOCKED,
      reason: 'Scout discovery contribution is required before Max prioritization.',
      requiredPrecondition: 'discovery_contribution',
    });
  }

  const mission = executionInput.mission
    || (executionInput.executionContext && executionInput.executionContext.mission)
    || null;
  const priorLearning = executionInput.memoryContext?.priorLearning || [];
  let prioritizationPayload = buildPrioritizationPayload(mission, discovery, plan);

  const priorLearningEvaluation = evaluateMaxPriorLearningInfluence({
    priorLearning,
    discovery,
    plan,
    mission,
  });
  prioritizationPayload = applyMaxPriorLearningAdjustments(
    prioritizationPayload,
    priorLearningEvaluation
  );
  prioritizationPayload = await qualifyPrioritizationPayload(prioritizationPayload, executionInput);

  const learningInfluence = priorLearningEvaluation.learningInfluence || [];
  const evidence = (discovery.evidence || discovery.evidenceRefs || []).slice(0, 12);
  const unknowns = [];
  if (executionInput.memoryContext?.priorLearningRetrievalWarning) {
    unknowns.push({
      unknown: 'Prior OutcomeLearning retrieval',
      reason: executionInput.memoryContext.priorLearningRetrievalWarning,
    });
  }

  return createExecutionResult({
    specialist: SPECIALISTS.MAX,
    transactionId,
    status: EXECUTION_STATUSES.SUCCESS,
    confidence: discovery.confidence != null ? discovery.confidence : 0.72,
    evidence,
    contributions: prioritizationPayload,
    recommendations: prioritizationPayload.recommendations.map((text) => ({
      tier: 'required',
      text,
    })),
    unknowns,
    nextActions: [{ kind: 'advance_stage', label: 'Advance toward acquisition approach planning.' }],
    learningInfluence,
  });
}

async function runMaxForAmoMission(mission, opts = {}) {
  if (typeof opts.runMax === 'function') {
    return opts.runMax(mission, opts);
  }

  const tenantId = opts.tenantId != null ? String(opts.tenantId) : String(mission.tenantId || '');
  const contributions = opts.contributions
    || (opts.engine && typeof opts.engine.inspect === 'function'
      ? (opts.engine.inspect(mission.id, { tenantId }).contributions || [])
      : []);

  const executionContext = buildMissionExecutionContext({
    engine: opts.engine,
    mission,
    tenantId,
    transactionId: opts.transactionId,
  });
  if (opts.executionRequest) {
    executionContext.executionRequest = opts.executionRequest;
  }
  const runtimeDependencies = buildRuntimeDependencies({
    pool: opts.pool,
    engine: opts.engine,
  });

  const discovery = findLatestScoutDiscovery(contributions, mission);
  const input = buildExecutionInput({
    mission,
    specialist: SPECIALISTS.MAX,
    contributions,
    transactionId: opts.transactionId,
    executionContext,
    discovery: discovery && discovery.payload,
    operatorApproval: opts.operatorApproval || null,
    observations: opts.observations || [],
    store: opts.engine?.store,
  });

  return executeSpecialist({
    specialist: SPECIALISTS.MAX,
    mission,
    contributions,
    transactionId: opts.transactionId,
    store: opts.engine?.store,
    run: () => runMaxPrioritization({
      ...input,
      mission,
      pool: opts.pool,
      runtimeDependencies,
    }),
    treatErrorsAsBlocked: opts.treatErrorsAsBlocked !== false,
  });
}

function prioritizationPayloadFromMaxResult(maxResult = {}) {
  if (maxResult.contributions && Object.keys(maxResult.contributions).length) {
    return maxResult.contributions;
  }
  if (maxResult.payload && Object.keys(maxResult.payload).length) {
    return maxResult.payload;
  }
  throw new Error('Max prioritization result is missing contributions.');
}

module.exports = {
  buildPrioritizationPayload,
  runMaxForAmoMission,
  runMaxPrioritization,
  prioritizationPayloadFromMaxResult,
  findLatestScoutDiscovery,
};
