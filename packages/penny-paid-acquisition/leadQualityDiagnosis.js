'use strict';

/**
 * SPEC-PENNY-GADS-007 — Privacy-safe lead quality + qualification drop-off diagnosis.
 * Lack of evidence is not evidence of disqualification.
 */

const {
  isResidentialWalkthroughSpaceType,
  COMMERCIAL_SPACE_TYPES,
} = require('../../lib/walkthroughValidate');

const SPEC = 'SPEC-PENNY-GADS-007';

const ANCHOR_SERVICE_AREA = Object.freeze(new Set([
  'manchester', 'bedford', 'goffstown', 'hooksett', 'londonderry', 'auburn',
]));

const LEAD_QUALITY = Object.freeze({
  SERVICEABLE: 'SERVICEABLE',
  OUTSIDE_GEOGRAPHY: 'OUTSIDE_GEOGRAPHY',
  WRONG_SERVICE: 'WRONG_SERVICE',
  LOW_COMMERCIAL_INTENT: 'LOW_COMMERCIAL_INTENT',
  RESIDENTIAL: 'RESIDENTIAL',
  COMMERCIAL: 'COMMERCIAL',
  DUPLICATE: 'DUPLICATE',
  SPAM: 'SPAM',
  INCOMPLETE: 'INCOMPLETE',
  UNREACHABLE: 'UNREACHABLE',
  QUALIFICATION_PENDING: 'QUALIFICATION_PENDING',
  QUALIFIED: 'QUALIFIED',
  DISQUALIFIED_WITH_EVIDENCE: 'DISQUALIFIED_WITH_EVIDENCE',
  UNKNOWN: 'UNKNOWN',
});

const DROP_OFF = Object.freeze({
  AFFIRMATIVELY_REJECTED: 'AFFIRMATIVELY_REJECTED',
  QUALIFICATION_UNRESOLVED: 'QUALIFICATION_UNRESOLVED',
  QUALIFICATION_PENDING: 'QUALIFICATION_PENDING',
  QUALIFIED_OPPORTUNITY_ADMISSION_FAILED: 'QUALIFIED_OPPORTUNITY_ADMISSION_FAILED',
  QUALIFICATION_EVIDENCE_MISSING: 'QUALIFICATION_EVIDENCE_MISSING',
  NEVER_ENTERED_QUALIFICATION: 'NEVER_ENTERED_QUALIFICATION',
  NURTURE: 'NURTURE',
  QUALIFIED_WITH_OPPORTUNITY: 'QUALIFIED_WITH_OPPORTUNITY',
  QUALIFIED_AWAITING_OPPORTUNITY: 'QUALIFIED_AWAITING_OPPORTUNITY',
  OTHER_KNOWN_STATE: 'OTHER_KNOWN_STATE',
});

function asText(value) {
  return value == null ? '' : String(value).trim();
}

function cityInServiceArea(city) {
  const token = asText(city).toLowerCase().replace(/[^a-z\s]/g, '').trim();
  if (!token) return null;
  const first = token.split(/\s+/)[0];
  return ANCHOR_SERVICE_AREA.has(first);
}

function commercialResidentialClass(spaceType) {
  const type = asText(spaceType);
  if (!type) return { class: LEAD_QUALITY.UNKNOWN, evidence: 'space_type absent' };
  if (isResidentialWalkthroughSpaceType(type)) {
    return { class: LEAD_QUALITY.RESIDENTIAL, evidence: `space_type=${type}` };
  }
  if (COMMERCIAL_SPACE_TYPES.includes(type) || type.includes('office') || type === 'retail' || type === 'other') {
    return { class: LEAD_QUALITY.COMMERCIAL, evidence: `space_type=${type}` };
  }
  return { class: LEAD_QUALITY.UNKNOWN, evidence: `unrecognized space_type=${type}` };
}

function classifyQualificationDropOff(record) {
  const qStatus = asText(record.qualification?.status);
  const qLink = asText(record.qualification?.linkageStatus);
  const oppLink = asText(record.opportunity?.linkageStatus);
  const ready = record.qualification?.opportunityCreationReady === true;
  const decisionNote = asText(record.qualification?.decisionNote);

  if (qLink === 'UNRESOLVED') {
    return {
      code: DROP_OFF.QUALIFICATION_UNRESOLVED,
      explanation: 'Multiple or ambiguous qualification reviews',
    };
  }

  if (qLink === 'ABSENT' || qStatus === 'NO_REVIEW') {
    return {
      code: DROP_OFF.NEVER_ENTERED_QUALIFICATION,
      explanation: 'No lead_qualification_review linked to this walkthrough/prospect',
    };
  }

  if (qStatus === 'DISQUALIFIED') {
    return {
      code: DROP_OFF.AFFIRMATIVELY_REJECTED,
      explanation: decisionNote || 'Operator DISQUALIFY decision present',
    };
  }
  if (qStatus === 'NURTURE') {
    return {
      code: DROP_OFF.NURTURE,
      explanation: decisionNote || 'Operator NURTURE decision present',
    };
  }
  if (qStatus === 'PENDING_REVIEW') {
    return {
      code: DROP_OFF.QUALIFICATION_PENDING,
      explanation: 'Qualification review exists and remains pending',
    };
  }
  if (qStatus === 'QUALIFIED_BY_OPERATOR') {
    if (oppLink === 'LINKED') {
      return {
        code: DROP_OFF.QUALIFIED_WITH_OPPORTUNITY,
        explanation: 'Qualified and opportunity linked',
      };
    }
    if (ready) {
      return {
        code: DROP_OFF.QUALIFIED_AWAITING_OPPORTUNITY,
        explanation: 'Qualified and opportunityCreationReady but no linked opportunity',
      };
    }
    return {
      code: DROP_OFF.QUALIFIED_OPPORTUNITY_ADMISSION_FAILED,
      explanation: 'Qualified but opportunity admission evidence absent/not ready',
    };
  }

  if (qLink === 'UNRESOLVED') {
    return {
      code: DROP_OFF.QUALIFICATION_UNRESOLVED,
      explanation: 'Multiple or ambiguous qualification reviews',
    };
  }

  return {
    code: DROP_OFF.OTHER_KNOWN_STATE,
    explanation: `qualification_status=${qStatus || 'unknown'} linkage=${qLink || 'unknown'}`,
  };
}

function qualityTagsForLead(record, contactSafe) {
  const tags = [];
  const spaceType = contactSafe?.spaceType || null;
  const city = contactSafe?.city || null;
  const cr = commercialResidentialClass(spaceType);
  tags.push(cr.class);

  const geo = cityInServiceArea(city);
  if (geo === false) tags.push(LEAD_QUALITY.OUTSIDE_GEOGRAPHY);
  if (geo === null && !city) tags.push(LEAD_QUALITY.INCOMPLETE);

  if (cr.class === LEAD_QUALITY.RESIDENTIAL) {
    tags.push(LEAD_QUALITY.LOW_COMMERCIAL_INTENT);
    if (asText(spaceType).includes('move')) {
      // Residential move-in/out is not wrong-service for the form, but misaligned to commercial ICP.
      tags.push(LEAD_QUALITY.LOW_COMMERCIAL_INTENT);
    }
  }

  const qStatus = asText(record.qualification?.status);
  if (qStatus === 'PENDING_REVIEW') tags.push(LEAD_QUALITY.QUALIFICATION_PENDING);
  if (qStatus === 'QUALIFIED_BY_OPERATOR') tags.push(LEAD_QUALITY.QUALIFIED);
  if (qStatus === 'DISQUALIFIED') tags.push(LEAD_QUALITY.DISQUALIFIED_WITH_EVIDENCE);

  if (cr.class === LEAD_QUALITY.COMMERCIAL && geo === true && qStatus !== 'DISQUALIFIED') {
    tags.push(LEAD_QUALITY.SERVICEABLE);
  }

  if (!tags.includes(LEAD_QUALITY.SERVICEABLE)
    && !tags.includes(LEAD_QUALITY.DISQUALIFIED_WITH_EVIDENCE)
    && cr.class === LEAD_QUALITY.UNKNOWN) {
    tags.push(LEAD_QUALITY.UNKNOWN);
  }

  return [...new Set(tags.filter(Boolean))];
}

function buildPrivacySafeLeadRecord(record, contactSafe = null) {
  const contact = contactSafe || record.contactSafe || {};
  const dropOff = classifyQualificationDropOff(record);
  const tags = qualityTagsForLead(record, contact);
  const raw = record.acquisition || {};

  return {
    leadId: record.leadId || record.walkthroughActionId || null,
    prospectId: record.prospectId || null,
    timestamp: record.observedAt || null,
    attributionSource: raw.leadSource || record.acquisition?.source || null,
    campaignId: raw.campaignId || null,
    clickIdentifiers: {
      gclidPresent: Boolean(raw.gclidPresent),
      gbraidPresent: Boolean(raw.gbraidPresent),
      wbraidPresent: Boolean(raw.wbraidPresent),
    },
    requestedService: contact.spaceTypeLabel || contact.spaceType || null,
    spaceType: contact.spaceType || null,
    locationTown: contact.city || null,
    commercialResidential: commercialResidentialClass(contact.spaceType).class,
    qualificationStatus: record.qualification?.status || null,
    qualificationReason: record.qualification?.decisionNote || null,
    opportunityStatus: record.opportunity?.stage || record.opportunity?.linkageStatus || null,
    opportunityId: record.opportunity?.opportunityId || null,
    wonBookedStatus: record.lifecycle?.wonBooked ? 'WON_OR_BOOKED' : 'NOT_WON',
    knownRevenueStatus: record.revenue?.evidenceStatus || null,
    recognizedRevenueCents: record.revenue?.recognizedRevenueCents ?? null,
    lifecycleStage: {
      prospectLinkage: record.lifecycle?.prospectLinkage || null,
      setterStatus: record.lifecycle?.setterStatus || null,
      qualified: Boolean(record.lifecycle?.qualified),
      wonBooked: Boolean(record.lifecycle?.wonBooked),
    },
    qualityTags: tags,
    qualificationDropOff: dropOff,
    unresolvedReasons: record.unresolvedReasons || [],
  };
}

/**
 * Enrich Gate 6 attribution records with qualification decision notes from downstream reviews.
 */
function attachDecisionNotes(records, downstreamReviews = []) {
  const byId = new Map();
  for (const review of downstreamReviews) {
    byId.set(String(review.id), review);
  }
  return (records || []).map((record) => {
    const reviewId = record.qualification?.reviewId;
    const review = reviewId ? byId.get(String(reviewId)) : null;
    const decisionNote = review?.payload?.decision?.note || null;
    return {
      ...record,
      contactSafe: record.contactSafe || null,
      qualification: {
        ...(record.qualification || {}),
        decisionNote,
      },
    };
  });
}

function buildLeadQualityDiagnosis(input = {}) {
  const attributionRecords = Array.isArray(input.attributionRecords) ? input.attributionRecords : [];
  const firstPartyEvidence = Array.isArray(input.firstPartyEvidence) ? input.firstPartyEvidence : [];
  const contactByLead = new Map();
  for (const row of firstPartyEvidence) {
    const id = String(row.walkthroughActionId || row.evidenceId || '');
    if (id) contactByLead.set(id, row.contactSafe || null);
  }

  const enriched = attachDecisionNotes(attributionRecords, input.downstreamReviews || [])
    .map((record) => {
      const id = String(record.leadId || record.walkthroughActionId || '');
      return {
        ...record,
        contactSafe: record.contactSafe || contactByLead.get(id) || null,
      };
    });

  const googleLeads = enriched.filter((row) => row.googleAttributed);
  const privacySafeLeads = googleLeads.map((row) => buildPrivacySafeLeadRecord(row, row.contactSafe));

  const qualityCounts = {};
  const dropOffCounts = {};
  for (const lead of privacySafeLeads) {
    for (const tag of lead.qualityTags) {
      qualityCounts[tag] = (qualityCounts[tag] || 0) + 1;
    }
    const code = lead.qualificationDropOff?.code || DROP_OFF.OTHER_KNOWN_STATE;
    dropOffCounts[code] = (dropOffCounts[code] || 0) + 1;
  }

  const residentialCount = privacySafeLeads.filter((row) => row.commercialResidential === LEAD_QUALITY.RESIDENTIAL).length;
  const commercialCount = privacySafeLeads.filter((row) => row.commercialResidential === LEAD_QUALITY.COMMERCIAL).length;
  const pendingCount = dropOffCounts[DROP_OFF.QUALIFICATION_PENDING] || 0;
  const neverEntered = dropOffCounts[DROP_OFF.NEVER_ENTERED_QUALIFICATION] || 0;
  const rejected = dropOffCounts[DROP_OFF.AFFIRMATIVELY_REJECTED] || 0;

  return {
    spec: SPEC,
    kind: 'lead_quality_diagnosis',
    leads: privacySafeLeads,
    aggregates: {
      googleAttributedLeads: privacySafeLeads.length,
      residentialCount,
      commercialCount,
      qualityCounts,
      dropOffCounts,
      pendingCount,
      neverEnteredQualificationCount: neverEntered,
      affirmativelyRejectedCount: rejected,
    },
    rules: {
      privacy: 'No name/email/phone in workspace contract',
      lackOfEvidenceIsNotDisqualification: true,
    },
  };
}

module.exports = {
  SPEC,
  LEAD_QUALITY,
  DROP_OFF,
  ANCHOR_SERVICE_AREA,
  commercialResidentialClass,
  classifyQualificationDropOff,
  buildPrivacySafeLeadRecord,
  buildLeadQualityDiagnosis,
  attachDecisionNotes,
  cityInServiceArea,
};
