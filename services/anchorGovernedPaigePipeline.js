'use strict';

const { composeGovernedOutreach } = require('./paigeGovernedOutreachComposer');
const { evaluateOutreachMessage } = require('./outreachMessageEvaluation');
const { buildVerifiedAnchorKnowledge } = require('../utils/anchorVerifiedBusinessKnowledge');
const { latestDecision } = require('./acquisitionCandidateDecision');
const { recordHash } = require('./acquisitionCandidateDecision');
const { checkScopedEvidence } = require('./paigeGovernancePolicy');
const { loadPaigeEvidenceAuthority } = require('./paigeEvidenceAuthority');
const { portalRelevantForContext } = require('./tenantBusinessKnowledge');
const { anchorAcquisitionGatesActive } = require('../utils/anchorAcquisitionGates');

const MAX_ATTEMPTS = 3;

function requireGovernedPaigeComposition(mission = {}, program = {}) {
  if (process.env.GOVERNED_ANCHOR_PAIGE === 'false') return false;
  const tenantId = String(mission.tenantId || mission.clientId || '');
  return anchorAcquisitionGatesActive(tenantId, mission, program);
}

async function buildComposeContext({ variant, crmRecord, mission, qualification, commercialApproach, authority }) {
  const knowledge = buildVerifiedAnchorKnowledge();
  const portal = portalRelevantForContext(knowledge, {
    facilityType: qualification?.record?.facilityContext?.vertical,
    multiLocation: qualification?.record?.facilityContext?.multiLocation === true,
  });
  const sellingPoints = [];
  if (portal.relevant) {
    sellingPoints.push({
      id: 'client_portal',
      statement: 'Anchor client portal supports issue tracking and service visibility across locations.',
      reason: portal.reason,
    });
  }
  return {
    tenantId: '10',
    candidateId: variant.candidateId,
    commercialObjective: commercialApproach || 'start_quote_conversation',
    company: {
      name: variant.companyName || crmRecord?.company_name,
    },
    facilityContext: qualification?.record?.facilityContext || {},
    contact: {
      firstName: crmRecord?.first_name,
      email: crmRecord?.email,
      title: crmRecord?.title,
    },
    targetingRationale: qualification?.record?.targetingRationale || null,
    uncertainties: qualification?.record?.uncertainties || [],
    sellingPoints,
    greetingName: crmRecord?.first_name || null,
    senderName: variant.attributableIntelligence?.senderName || null,
    tenantKnowledge: knowledge,
    portalPolicy: portal,
    authoritativeTrigger: authority?.authoritativeTrigger || null,
  };
}

async function materializeGovernedVariant(variant, context, opts = {}) {
  let lastFailure = null;
  for (let attempt = 1; attempt <= MAX_ATTEMPTS; attempt += 1) {
    const composed = await composeGovernedOutreach(context, {
      ...opts,
      knowledgeOverrides: buildVerifiedAnchorKnowledge(),
      deps: opts.deps,
    });
    if (!composed.ok) {
      lastFailure = { code: composed.code, attempt, failures: composed.failures || [composed.code] };
      continue;
    }
    const evaluation = evaluateOutreachMessage(composed.message, context);
    if (evaluation.ok) {
      return {
        ok: true,
        message: composed.message,
        attempt,
        model: composed.model,
        evaluation,
      };
    }
    lastFailure = { code: 'message_evaluation_failed', attempt, failures: evaluation.failures };
  }
  return {
    ok: false,
    disposition: 'defer',
    reason: lastFailure?.code || 'paige_compose_exhausted',
    failures: lastFailure?.failures || [],
  };
}

async function applyAnchorGovernedPaigeComposition(executionInput, payload, opts = {}) {
  const mission = executionInput.mission || {};
  const program = executionInput.program
    || executionInput.specialistInput?.program
    || mission.program
    || {};
  if (mission.structuredMission?.anchorV3 || program.policy?.anchorV3) {
    const v3 = require('./anchorV3');
    const variants = [];
    if (opts.exact || !requireGovernedPaigeComposition(mission,program) || !payload.variants?.length)
      return { payload, blocked:true, blockers:[{code:'anchor_v3_scope'}] };
    for (const variant of payload.variants) {
      try {
        const draft = await v3.resolve(opts.pool,mission,variant.candidateId,opts.now);
        variants.push({ ...variant, ...draft.message, cta:'', governedPaige:draft.provenance,
          attributableIntelligence:{...variant.attributableIntelligence,
            qualificationRecordHash:draft.provenance.decisionHash, composeEvaluation:draft.evaluation} });
      } catch (err) {
        return { payload, blocked:true, blockers:[{candidateId:variant.candidateId,code:err.code || 'anchor_v3_hold'}] };
      }
    }
    return {payload:{...payload,variants},blocked:false,blockers:[]};
  }
  if (opts.exact && (!requireGovernedPaigeComposition(mission, program)
      || payload.variants?.length !== 1 || opts.exact.scope.missionId !== mission.id
      || String(mission.tenantId) !== '10')) throw Error('exact_mission_binding');
  if (!requireGovernedPaigeComposition(mission, program)) {
    return { payload, blocked: false };
  }
  const pool = opts.pool;
  const crmByProspectId = executionInput.crmByProspectId || executionInput.specialistInput?.crmByProspectId || {};
  const updatedVariants = [];
  const blockers = [];
  for (const variant of payload.variants || []) {
    const crm = crmByProspectId[variant.candidateId]
      || crmByProspectId[variant.companyId]
      || Object.values(crmByProspectId).find((row) => String(row.prospect_id) === String(variant.prospectId));
    const qualification = pool
      ? await latestDecision(pool, { tenantId: '10', candidateId: variant.candidateId })
      : null;
    if (!qualification) {
      blockers.push({ candidateId: variant.candidateId, code: 'qualification_record_missing' });
      continue;
    }
    if (qualification.disposition && qualification.disposition !== 'pursue') {
      blockers.push({
        candidateId: variant.candidateId,
        code: `qualification_${qualification.disposition}`,
      });
      continue;
    }
    const scopedRecord = qualification.record || {};
    if (String(qualification.tenant_id) !== '10'
      || String(qualification.candidate_id) !== String(variant.candidateId)
      || String(scopedRecord.tenantId) !== '10'
      || String(scopedRecord.candidateId) !== String(variant.candidateId)
      || qualification.record_hash !== recordHash(scopedRecord)) {
      blockers.push({ candidateId: variant.candidateId, code: 'qualification_provenance_invalid' });
      continue;
    }
    const authority = await loadPaigeEvidenceAuthority(pool, {
      tenantId:'10', candidateId:variant.candidateId, row:scopedRecord,
    });
    const evidenceScope = checkScopedEvidence(scopedRecord, {
      tenantId: '10', candidateId: variant.candidateId,
      evidenceAuthority: authority.evidenceAuthority,
      authoritativeEvents: authority.authoritativeEvents,
      now: opts.now,
    });
    if (!evidenceScope.ok) {
      blockers.push({ candidateId: variant.candidateId, code: evidenceScope.code });
      continue;
    }
    const composeContext = await buildComposeContext({
      variant,
      crmRecord: crm,
      mission: executionInput.mission,
      qualification,
      commercialApproach: qualification?.record?.commercialApproach,
      authority: {
        authoritativeTrigger: (() => {
          const events = authority.authoritativeEvents || [];
          const eventIds = new Set(events.map(e => e.eventId));
          if (eventIds.size !== 1) return null;
          return [...events].sort((a,b) => Date.parse(b.verifiedAt) - Date.parse(a.verifiedAt))[0] || null;
        })(),
      },
    });
    const result = opts.exact
      ? require('./paigeExactCopy').materializeExact(opts.exact, variant, composeContext, crm, qualification)
      : await materializeGovernedVariant(variant, composeContext, {
      ...opts,
      deps: opts.deps || executionInput.deps,
      env: opts.env || executionInput.env || process.env,
    });
    if (!result.ok) {
      blockers.push({ candidateId: variant.candidateId, ...result });
      continue;
    }
    updatedVariants.push({
      ...variant,
      subject: result.message.subject,
      body: result.message.body,
      cta: variant.cta || 'Would you be open to a quick conversation?',
      governedPaige: result.provenance || {
        model: result.model,
        attempt: result.attempt,
        composer: 'anchor_governed_paige_v1',
      },
      attributableIntelligence: {
        ...(variant.attributableIntelligence || {}),
        qualificationRecordHash: qualification?.record_hash || null,
        composeEvaluation: result.evaluation,
      },
    });
  }
  const finalVariants = updatedVariants.length ? updatedVariants : [];
  const pendingCompose = (payload.variants || []).filter((variant) =>
    variant.subject === 'PENDING_GOVERNED_COMPOSE' || variant.body === 'PENDING_GOVERNED_COMPOSE');
  if (blockers.length || (pendingCompose.length && finalVariants.length !== (payload.variants || []).length)) {
    return { payload, blocked: true, blockers: [...blockers, ...pendingCompose.map((v) => ({ candidateId: v.candidateId, code: 'governed_compose_incomplete' }))] };
  }
  return {
    payload: { ...payload, variants: finalVariants.length ? finalVariants : payload.variants },
    blocked: false,
    blockers,
  };
}

module.exports = {
  requireGovernedPaigeComposition,
  applyAnchorGovernedPaigeComposition,
  materializeGovernedVariant,
  buildComposeContext,
};
