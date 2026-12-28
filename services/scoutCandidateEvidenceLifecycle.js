'use strict';

const { evaluateReplenishmentAdmission } = require('../utils/replenishmentVertical');
const { isLocationInMissionGeography, resolveMissionAllowedCities } = require('../utils/missionGeography');

const LIFECYCLE_VERSION = 'scout-candidate-evidence-lifecycle-v1';
const OPERATOR_ACTION_TYPE = 'scout_acquisition_operator_review';

/** Blocked reasons eligible for cursor-gated reconsideration (not identity/geography/unauthorized). */
const EVIDENCE_BLOCKED_RECONSIDER_REASONS = Object.freeze([
  'business_evidence_dependency',
  'unresolved_business_evidence',
]);

const AFFIRMATIVE_EXCLUSION_REASONS = Object.freeze([
  'contradictory_business_type',
  'segment_mismatch',
  'policy_excluded',
  'insufficient_business_fit',
]);

const MAX_AUTONOMOUS_EVIDENCE_RECONSIDERS = 3;

function asText(value) {
  return typeof value === 'string' ? value.trim() : '';
}

function isAffirmativePolicyExclusion(admission = {}) {
  if (admission.admitted) return false;
  return AFFIRMATIVE_EXCLUSION_REASONS.includes(admission.reason);
}

function isPlausibleMissionCandidate(company = {}, admissionContext = {}) {
  const name = asText(company.name || company.company);
  const domain = asText(company.domain || company.website);
  if (!name || !domain) return false;
  const allowedCities = resolveMissionAllowedCities(admissionContext);
  if (allowedCities.length) {
    const inScope = isLocationInMissionGeography({
      location: company.location || company.address,
      city: company.city,
      allowedCities,
    });
    if (!inScope) return false;
  }
  const admission = evaluateReplenishmentAdmission(company, admissionContext);
  if (isAffirmativePolicyExclusion(admission)) return false;
  return true;
}

function reconsiderCountFromEvidence(evidence = {}) {
  const raw = evidence?.autonomousReconsiderCount;
  return Number.isInteger(raw) && raw >= 0 ? raw : 0;
}

function pathsExhaustedSnapshot(evidence = {}, evidenceOutcome = null) {
  const prior = Array.isArray(evidence?.autonomousPathsAttempted) ? evidence.autonomousPathsAttempted : [];
  const next = [...prior];
  if (evidenceOutcome?.outcome && !next.includes(evidenceOutcome.outcome)) next.push(evidenceOutcome.outcome);
  return next;
}

/**
 * After a bounded autonomous pass still lacks qualification evidence, choose Scout
 * reconsider deferral vs operator escalation. Never treat missing evidence as disqualification.
 */
function classifyInsufficientEvidenceOutcome({
  admission = {},
  evidenceOutcome = null,
  priorEvidence = null,
  reconsiderCount = 0,
  company = {},
  admissionContext = {},
} = {}) {
  if (isAffirmativePolicyExclusion(admission)) {
    return {
      disposition: 'disqualified',
      finish: {
        state: 'handled',
        reason: 'policy_excluded',
        evidence: {
          version: LIFECYCLE_VERSION,
          admissionReason: admission.reason,
          provenance: admission.provenance || null,
          facilityDecision: admission.facilityDecision || null,
          evidenceOutcome: evidenceOutcome?.outcome || null,
        },
      },
    };
  }

  const nextCount = reconsiderCount + 1;
  const autonomousPathsAttempted = pathsExhaustedSnapshot(priorEvidence, evidenceOutcome);
  const baseEvidence = {
    version: LIFECYCLE_VERSION,
    admissionReason: admission.reason,
    evidenceOutcome: evidenceOutcome?.outcome || null,
    crawlReason: evidenceOutcome?.reason || null,
    autonomousReconsiderCount: nextCount,
    autonomousPathsAttempted,
    durableCrawl: priorEvidence?.durableCrawl || evidenceOutcome?.durableCrawl || null,
  };

  if (nextCount < MAX_AUTONOMOUS_EVIDENCE_RECONSIDERS) {
    return {
      disposition: 'research_reconsider',
      finish: {
        state: 'blocked',
        reason: evidenceOutcome?.outcome === 'no_evidence'
          ? 'unresolved_business_evidence'
          : 'business_evidence_dependency',
        evidence: baseEvidence,
      },
    };
  }

  if (isPlausibleMissionCandidate(company, admissionContext)) {
    return {
      disposition: 'operator_review_required',
      finish: null,
      operatorPackage: buildOperatorReviewPackage({
        company,
        admissionContext,
        admission,
        evidenceOutcome,
        priorEvidence: { ...priorEvidence, ...baseEvidence },
      }),
    };
  }

  return {
    disposition: 'research_exhausted_not_plausible',
    finish: {
      state: 'blocked',
      reason: evidenceOutcome?.outcome === 'no_evidence'
        ? 'unresolved_business_evidence'
        : 'business_evidence_dependency',
      evidence: { ...baseEvidence, autonomousExhausted: true },
    },
  };
}

function buildOperatorReviewPackage({
  company = {},
  admissionContext = {},
  admission = {},
  evidenceOutcome = null,
  priorEvidence = {},
} = {}) {
  const established = [];
  const durable = priorEvidence.durableCrawl || evidenceOutcome?.durableCrawl;
  if (durable?.quote) {
    established.push({
      kind: 'website_crawl',
      source: durable.source || 'company_website',
      statement: durable.quote,
      source_url: durable.source_url || null,
      observed_at: durable.observed_at || null,
    });
  }
  const missing = [];
  if (admission.reason === 'unclassifiable_vertical') missing.push('business_vertical_classification');
  if (evidenceOutcome?.outcome === 'no_evidence') missing.push('official_site_business_evidence');
  if (priorEvidence?.facilityDecision?.procurement?.missingEvidence) {
    missing.push(...priorEvidence.facilityDecision.procurement.missingEvidence);
  }

  const unresolvedQuestion = admission.reason === 'unclassifiable_vertical'
    ? 'Does this business match an enrichable facility-buyer vertical under current mission rules?'
    : 'Is there sufficient sourced facility-buyer evidence to admit this prospect after autonomous research?';

  let recommendedAction = 'Review Scout evidence and either approve admission criteria fit or close as not a target.';
  if (missing.includes('official_site_business_evidence')) {
    recommendedAction = 'Confirm whether additional non-Scout sources exist, or close if the site cannot support facility-buyer substantiation.';
  }

  return {
    version: LIFECYCLE_VERSION,
    candidateKey: company._scoutWorkMeta?.candidateKey || company._operatorReviewCandidateKey || null,
    tenantId: admissionContext.tenantId || '10',
    company: asText(company.name || company.company),
    domain: asText(company.domain || company.website),
    location: company.location || company.address || null,
    vertical: company.vertical || admission.vertical || null,
    evidenceEstablished: established,
    evidenceMissing: [...new Set(missing)],
    autonomousPathsExhausted: priorEvidence.autonomousPathsAttempted || [],
    autonomousReconsiderCount: priorEvidence.autonomousReconsiderCount || MAX_AUTONOMOUS_EVIDENCE_RECONSIDERS,
    whyPlausible: 'Passes mission geography and has no affirmative policy exclusion after bounded autonomous website research.',
    unresolvedQuestion,
    recommendedAction,
    admissionReason: admission.reason || null,
    facilityDecision: admission.facilityDecision || priorEvidence.facilityDecision || null,
    provenance: {
      searchFingerprint: company._operatorReviewFingerprint || null,
      scoutWorkReason: company._scoutWorkMeta?.reason || null,
      outcomeEvidence: priorEvidence,
    },
  };
}

function durableCrawlFromWebsiteResult(observed) {
  if (!observed?.evidence) return null;
  const e = observed.evidence;
  return {
    source: e.source || 'company_website',
    source_url: e.source_url || null,
    observed_at: e.observed_at || null,
    quote: e.quote || null,
    vertical: e.vertical || null,
  };
}

function applyReusableCrawlToCandidate(candidate, durableCrawl) {
  if (!durableCrawl?.quote) return candidate;
  const description = durableCrawl.quote;
  return {
    ...candidate,
    description: description || candidate.description,
    classificationObservations: [
      ...(candidate.classificationObservations || []),
      {
        description,
        vertical: durableCrawl.vertical,
        discoverySource: durableCrawl.source || 'company_website',
        reused: true,
      },
    ],
  };
}

async function persistOperatorReviewAction(db, clientId, packagePayload) {
  if (!db?.query || !packagePayload?.candidateKey) return { created: false, reason: 'invalid_input' };
  const title = `Scout AO review: ${packagePayload.company || packagePayload.domain || 'candidate'}`;
  const description = packagePayload.unresolvedQuestion || 'Autonomous Scout evidence exhausted; acquisition judgment required.';
  // Both the ticket callback and direct pool callers use this statement.
  // Its transaction locks therefore span the insert even in autocommit.
  const ordering = require('./scoutReviewOrdering');
  const { rows } = await db.query(`
    WITH ${ordering.lockQuery}
    INSERT INTO agent_actions (created_by, action_type, title, description, payload, status, client_id)
    SELECT 'scout', $1, $2, $3, $4::jsonb, 'pending', $5
    FROM (SELECT count(*) FROM review_locks) AS ordered
    WHERE NOT EXISTS (
      SELECT 1 FROM agent_actions a
      WHERE a.client_id = $5 AND a.action_type = $1 AND a.status = 'pending'
        AND a.payload->>'candidateKey' = $6
        AND a.payload->>'version' = $7
    )
    RETURNING id
  `, [
    OPERATOR_ACTION_TYPE,
    title,
    description,
    JSON.stringify({ ...packagePayload, actionType: OPERATOR_ACTION_TYPE }),
    clientId,
    packagePayload.candidateKey,
    LIFECYCLE_VERSION,
    ordering.reviewKeys(clientId, packagePayload),
  ]);
  return { created: rows.length > 0, actionId: rows[0]?.id || null };
}

module.exports = {
  LIFECYCLE_VERSION,
  OPERATOR_ACTION_TYPE,
  EVIDENCE_BLOCKED_RECONSIDER_REASONS,
  MAX_AUTONOMOUS_EVIDENCE_RECONSIDERS,
  AFFIRMATIVE_EXCLUSION_REASONS,
  isAffirmativePolicyExclusion,
  isPlausibleMissionCandidate,
  reconsiderCountFromEvidence,
  classifyInsufficientEvidenceOutcome,
  buildOperatorReviewPackage,
  durableCrawlFromWebsiteResult,
  applyReusableCrawlToCandidate,
  persistOperatorReviewAction,
};