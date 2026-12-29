'use strict';

const {
  isLegacyReconciliationRemoveReason,
  evaluateReplenishmentAdmission,
} = require('./replenishmentVertical');
const {
  evaluateFacilityBuyerCandidate,
  hasSubstantiveBuyerEvidence,
} = require('../services/acquisitionFacilityBuyerQualification');
const { LONG_HOLD_AFTER_ATTEMPT } = require('./scoutEnrichmentEligibility');
const { invalidOutreachEmailReason } = require('./emailGuard');
const {
  isLocationInMissionGeography,
  resolveMissionAllowedCities,
} = require('./missionGeography');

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

function appendQueueTerminalNote(notes, payload) {
  const base = String(notes || '').trim();
  const marker = ` | queue_terminal: ${JSON.stringify(payload)}`;
  return base.includes('| queue_terminal:') ? base : (base ? `${base}${marker}` : marker.trim());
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

function shouldTerminalizeQueueRow(reason) {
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
function blockPaidVerificationBeforeBouncer(email) {
  const reason = invalidOutreachEmailReason(email);
  if (!reason) return null;
  if (reason === 'operator_email_domain' || reason === 'synthetic_test_domain' || reason === 'placeholder_domain') {
    return { reason, terminalize: false };
  }
  return { reason, terminalize: false };
}

function archiveQueueTerminalMarker(notes) {
  const text = String(notes || '');
  if (!text.includes('| queue_terminal:')) return text;
  return text.replace(/\|\s*queue_terminal:/g, '| queue_terminal_archived:');
}

function parseQueueTerminalReason(notes) {
  const payload = parseNotesPayload(notes, 'queue_terminal')
    || parseNotesPayload(notes, 'queue_terminal_archived');
  return payload?.reason || null;
}

function hasGeographyReconsiderationPending(record = {}) {
  const text = String(record?.notes || '');
  return text.includes('geography_terminal_repair:')
    && !text.includes('geography_reconsideration_consumed:');
}

function appendGeographyReconsiderationConsumed(notes, payload = {}) {
  const base = String(notes || '').trim();
  const marker = ` | geography_reconsideration_consumed: ${JSON.stringify({
    version: 'geography-reconsideration-v1',
    at: new Date().toISOString(),
    ...payload,
  })}`;
  return base.includes('geography_reconsideration_consumed:') ? base : (base ? `${base}${marker}` : marker.trim());
}

async function consumeGeographyReconsideration(db, record) {
  if (!db?.query || !record?.id || !hasGeographyReconsiderationPending(record)) return false;
  const notes = appendGeographyReconsiderationConsumed(record.notes);
  const { rowCount } = await db.query(`
    UPDATE scout_unenriched
    SET notes = $3
    WHERE id = $1 AND client_id = $2
      AND COALESCE(notes, '') LIKE '%geography_terminal_repair:%'
      AND COALESCE(notes, '') NOT LIKE '%geography_reconsideration_consumed:%'
  `, [record.id, record.client_id, notes]);
  return rowCount > 0;
}

function appendGeographyTerminalRepairNote(notes, payload) {
  const base = String(notes || '').trim();
  const marker = ` | geography_terminal_repair: ${JSON.stringify(payload)}`;
  return base.includes('| geography_terminal_repair:') ? base : (base ? `${base}${marker}` : marker.trim());
}

/**
 * Rows terminalized as outside_geography by stale client service_area may still
 * fall inside the active mission. Repair only when mission admission agrees.
 */
function planStalePromotionGeographyTerminalRepair(row, admissionContext) {
  const terminalReason = parseQueueTerminalReason(row.notes);
  if (terminalReason !== 'outside_geography') {
    return { repair: false, reason: 'not_geography_terminal' };
  }
  const candidate = queueRecordToCandidate(row);
  const admission = evaluateReplenishmentAdmission(candidate, admissionContext);
  if (!admission.admitted) {
    return { repair: false, reason: admission.reason || 'mission_admission_denied' };
  }
  const allowedCities = resolveMissionAllowedCities(admissionContext);
  if (!allowedCities.length) return { repair: false, reason: 'no_mission_geography' };
  if (!isLocationInMissionGeography({ location: row.location, allowedCities })) {
    return { repair: false, reason: 'still_outside_mission_geography' };
  }
  return {
    repair: true,
    reason: 'stale_promotion_service_area_terminal',
    terminalReason,
    allowedCities,
    company: row.company,
    location: row.location,
  };
}

function extractQualificationEvidenceFromNotes(notes) {
  const businessEvidence = parseNotesPayload(notes, 'business_evidence');
  let evidence = Array.isArray(businessEvidence?.evidence)
    ? businessEvidence.evidence
    : (Array.isArray(businessEvidence) ? businessEvidence : []);
  if (!evidence.length && businessEvidence && typeof businessEvidence === 'object' && !Array.isArray(businessEvidence)) {
    const statement = String(businessEvidence.quote || businessEvidence.statement || '').trim();
    const source = String(businessEvidence.source || 'company_website').trim();
    if (statement && source) {
      evidence = [{
        statement,
        source,
        kind: String(businessEvidence.kind || businessEvidence.vertical || 'website_observation').trim().toLowerCase(),
        observed_at: businessEvidence.observed_at || null,
      }];
    }
  }
  return evidence;
}

function deferPaidVerificationBeforeBouncer(record = {}) {
  if (Number(record.client_id) !== 10) return null;

  const facilityDecision = parseNotesPayload(record.notes, 'facility_decision');
  const evidence = extractQualificationEvidenceFromNotes(record.notes);

  if (facilityDecision?.admission?.status === 'rejected') {
    return { reason: 'qualification_rejected', terminalize: true };
  }

  const evaluation = evaluateFacilityBuyerCandidate({
    vertical: record.vertical,
    name: record.company,
    location: record.location,
    evidence,
    facilityBuyer: facilityDecision?.recognition?.vertical != null,
    targetingAlignment: { facilityBuyer: facilityDecision?.admission?.downstreamAuthorized === true },
    acquisition_metadata: { evidence },
  });

  if (evaluation.disposition === 'reject') {
    return { reason: 'qualification_rejected', terminalize: true };
  }

  // Keep the explicit source/statement requirement and use the canonical
  // evaluator's deduplicated rows so repeated notes cannot unlock a paid call.
  const substantive = hasSubstantiveBuyerEvidence(evidence, { company: record })
    && hasSubstantiveBuyerEvidence(evaluation.record.evidence, { company: record });
  if (evaluation.disposition === 'defer' && !substantive) {
    return { reason: 'qualification_evidence_deferred', terminalize: false };
  }

  const procurementMissing = facilityDecision?.procurement?.missingEvidence;
  if (Array.isArray(procurementMissing) && procurementMissing.length
    && !substantive) {
    return { reason: 'qualification_evidence_deferred', terminalize: false };
  }

  return null;
}

function buildTerminalPayload(record, reason, extra = {}) {
  const discovery = parseNotesPayload(record.notes, 'discovery');
  const facilityDecision = parseNotesPayload(record.notes, 'facility_decision');
  const placeId = facilityDecision?.facilityDecision?.recognition?.evidence
    ?.find(x => x?.field === 'google_place_type')?.value ?? null;
  return {
    version: 'queue-terminal-v1',
    reason,
    at: new Date().toISOString(),
    domain: record.domain || null,
    company: record.company || null,
    vertical: record.vertical || null,
    location: record.location || null,
    discovery,
    facilityDecision: facilityDecision || null,
    placeId: record.place_id || placeId || null,
    ...extra,
  };
}

/**
 * Terminal queue lifecycle: keep the row for identity dedupe and audit notes,
 * exclude it from enrichment selection, and block new queue INSERTs for the
 * same domain or company name.
 */
async function terminalizeEnrichmentQueueRow(db, record, reason, extra = {}) {
  const promotion = reason === 'canonical_promotion' && extra.prospectId;
  if (!record?.id || !db?.query || (!promotion && !shouldTerminalizeQueueRow(reason))) return false;
  const payload = buildTerminalPayload(record, reason, extra);
  const notes = appendQueueTerminalNote(record.notes, payload);
  const { rowCount } = await db.query(`
    UPDATE scout_unenriched
    SET notes = $3,
        enrichment_attempts = GREATEST(COALESCE(enrichment_attempts, 0), $4),
        last_attempt_at = NOW()
    WHERE id = $1
      AND client_id = $2
      AND COALESCE(notes, '') NOT LIKE '%| queue_terminal:%'
  `, [record.id, record.client_id, notes, LONG_HOLD_AFTER_ATTEMPT]);
  return rowCount > 0;
}

async function finalizeScoutUnenrichedPromotion(db, record, result) {
  if (!shouldTerminalizeQueueRow(result?.reason)) return result;
  const terminalized = await terminalizeEnrichmentQueueRow(db, record, result.reason);
  return { ...result, terminalized: terminalized === true };
}

// Back-compat alias for earlier review terminology.
const shouldEjectQueueRow = shouldTerminalizeQueueRow;

module.exports = {
  EJECT_AFTER_PROMOTION_REASONS,
  parseNotesPayload,
  appendQueueTerminalNote,
  buildTerminalPayload,
  shouldTerminalizeQueueRow,
  shouldEjectQueueRow,
  permanentMissionMismatch,
  blockPaidVerificationBeforeBouncer,
  extractQualificationEvidenceFromNotes,
  deferPaidVerificationBeforeBouncer,
  admissionContextFromConfig,
  queueRecordToCandidate,
  terminalizeEnrichmentQueueRow,
  finalizeScoutUnenrichedPromotion,
  archiveQueueTerminalMarker,
  parseQueueTerminalReason,
  appendGeographyTerminalRepairNote,
  planStalePromotionGeographyTerminalRepair,
  hasGeographyReconsiderationPending,
  appendGeographyReconsiderationConsumed,
  consumeGeographyReconsideration,
};