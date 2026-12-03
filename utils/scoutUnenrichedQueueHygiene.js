'use strict';

const {
  isLegacyReconciliationRemoveReason,
  evaluateReplenishmentAdmission,
} = require('./replenishmentVertical');
const {
  evaluateFacilityBuyerCandidate,
  hasSubstantiveBuyerEvidence,
} = require('../services/acquisitionFacilityBuyerQualification');
const { resolveMissionAllowedCities } = require('./missionGeography');

const EJECT_AFTER_PROMOTION_REASONS = Object.freeze([
  'outside_geography',
  'contradictory_business_type',
  'qualification_rejected',
]);

function parseNotesPayload(notes, marker) {
  const text = String(notes || '');
  const pattern = new RegExp(`\\|\\s*${marker}:\\s*(\\{[\\s\\S]*?\\})(?=\\s*(?:\\||$))`);
  const match = text.match(pattern);
  if (!match) return null;
  try {
    const parsed = JSON.parse(match[1]);
    return parsed && typeof parsed === 'object' ? parsed : null;
  } catch {
    return null;
  }
}

function queueRecordToCandidate(record = {}) {
  const discovery = parseNotesPayload(record.notes, 'discovery') || {};
  return {
    name: record.company,
    company: record.company,
    website: record.website_url,
    website_url: record.website_url,
    domain: record.domain,
    location: record.location,
    vertical: record.vertical,
    discoveryCity: discovery.discoveryCity,
    discoveryQuery: discovery.discoveryQuery,
    discoveryConcept: discovery.discoveryConcept,
    discoverySource: discovery.discoverySource,
  };
}

function shouldEjectQueueRow(reason) {
  return EJECT_AFTER_PROMOTION_REASONS.includes(reason)
    || isLegacyReconciliationRemoveReason(reason);
}

function admissionContextFromConfig(clientConfig = {}, missionPayload = {}) {
  const structured = missionPayload?.structuredMission || missionPayload?.payload?.structuredMission || {};
  return {
    tenantId: '10',
    missionSegment: structured?.market?.segment || structured?.market?.parentSegment || null,
    missionSegments: structured?.market?.eligibleSubsegments || [],
    missionCities: structured?.geography?.cities,
    cities: structured?.geography?.cities,
    geography: structured?.geography,
    service_area: clientConfig?.service_area,
    clientConfig,
  };
}

/**
 * Re-check current mission admission before paid contact work. Legacy rows can
 * outlive mission revisions; promotion already blocks send, but the queue row
 * should not keep consuming replenishment cycles.
 */
function permanentMissionMismatch(record, clientConfig, missionPayload) {
  const admission = evaluateReplenishmentAdmission(
    queueRecordToCandidate(record),
    admissionContextFromConfig(clientConfig, missionPayload),
  );
  if (admission.admitted) return null;
  return isLegacyReconciliationRemoveReason(admission.reason) ? admission.reason : null;
}

/**
 * Skip metered Bouncer on replenishment when facility-buyer substantiation is
 * not yet recorded — same ordering as replacement-canary preparation repair.
 */
function deferPaidVerificationBeforeBouncer(record = {}) {
  if (Number(record.client_id) !== 10) return null;

  const facilityDecision = parseNotesPayload(record.notes, 'facility_decision');
  const businessEvidence = parseNotesPayload(record.notes, 'business_evidence');
  const evidence = Array.isArray(businessEvidence?.evidence)
    ? businessEvidence.evidence
    : (Array.isArray(businessEvidence) ? businessEvidence : []);

  if (facilityDecision?.admission?.status === 'rejected') {
    return { reason: 'qualification_rejected', eject: true };
  }

  const evaluation = evaluateFacilityBuyerCandidate({
    vertical: record.vertical,
    name: record.company,
    evidence,
    facilityBuyer: facilityDecision?.recognition?.vertical != null,
    targetingAlignment: { facilityBuyer: facilityDecision?.admission?.downstreamAuthorized === true },
    acquisition_metadata: { evidence },
  });

  if (evaluation.disposition === 'reject') {
    return { reason: 'qualification_rejected', eject: true };
  }

  if (evaluation.disposition === 'defer' && !hasSubstantiveBuyerEvidence(evidence)) {
    return { reason: 'qualification_evidence_deferred', eject: false };
  }

  const procurementMissing = facilityDecision?.procurement?.missingEvidence;
  if (Array.isArray(procurementMissing) && procurementMissing.length
    && !hasSubstantiveBuyerEvidence(evidence)) {
    return { reason: 'qualification_evidence_deferred', eject: false };
  }

  return null;
}

async function ejectFromEnrichmentQueue(db, record, reason) {
  if (!record?.id || !db?.query) return false;
  const { rowCount } = await db.query(
    'DELETE FROM scout_unenriched WHERE id = $1 AND client_id = $2',
    [record.id, record.client_id],
  );
  return rowCount > 0;
}

async function finalizeScoutUnenrichedPromotion(db, record, result) {
  if (!shouldEjectQueueRow(result?.reason)) return result;
  await ejectFromEnrichmentQueue(db, record, result.reason);
  return { ...result, ejected: true };
}

module.exports = {
  EJECT_AFTER_PROMOTION_REASONS,
  parseNotesPayload,
  shouldEjectQueueRow,
  permanentMissionMismatch,
  deferPaidVerificationBeforeBouncer,
  admissionContextFromConfig,
  queueRecordToCandidate,
  ejectFromEnrichmentQueue,
  finalizeScoutUnenrichedPromotion,
};