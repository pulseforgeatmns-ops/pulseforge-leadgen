'use strict';

/**
 * Structured outcome-intent contract. Max (or any surface) populates this —
 * brittle phrase parsers are out of scope.
 */

const { createHash } = require('crypto');
const {
  LIFECYCLE_STATE,
  MONEY_STATUS,
  SUBJECT_KIND,
  PROVENANCE_KIND,
  ERROR,
  SOURCE_SYSTEM,
} = require('./types');

const ALLOWED_OUTCOMES = new Set(Object.values(LIFECYCLE_STATE));

function asText(value) {
  return value == null ? '' : String(value).trim();
}

function asPositiveInt(value) {
  if (value == null || value === '') return null;
  const n = Number(value);
  if (!Number.isInteger(n) || n <= 0) return null;
  return n;
}

function asNonNegInt(value) {
  if (value == null || value === '') return null;
  const n = Number(value);
  if (!Number.isSafeInteger(n) || n < 0) return null;
  return n;
}

/**
 * ZERO != UNKNOWN.
 * Absent / null / undefined → UNKNOWN.
 * Explicit 0 → KNOWN_ZERO.
 * Positive integer → KNOWN.
 */
function moneyValue(cents) {
  if (cents == null || cents === '') {
    return { status: MONEY_STATUS.UNKNOWN, cents: null };
  }
  const n = asNonNegInt(cents);
  if (n == null) {
    return { status: MONEY_STATUS.UNKNOWN, cents: null, invalid: true };
  }
  if (n === 0) return { status: MONEY_STATUS.KNOWN_ZERO, cents: 0 };
  return { status: MONEY_STATUS.KNOWN, cents: n };
}

function normalizeMonetaryValues(raw = {}) {
  return {
    quotedValue: moneyValue(raw.quotedValueCents ?? raw.quoted_value_cents ?? raw.quotedValue),
    bookedValue: moneyValue(raw.bookedValueCents ?? raw.booked_value_cents ?? raw.bookedValue),
    completedValue: moneyValue(raw.completedValueCents ?? raw.completed_value_cents ?? raw.completedValue),
    collectedRevenue: moneyValue(
      raw.collectedRevenueCents ?? raw.collected_revenue_cents ?? raw.collectedRevenue
    ),
  };
}

function normalizeSubjectReference(raw) {
  if (raw == null) return null;
  if (typeof raw === 'string') {
    return {
      kind: SUBJECT_KIND.TEXT,
      text: asText(raw),
      id: null,
      hints: {},
    };
  }
  const kind = asText(raw.kind || SUBJECT_KIND.TEXT).toLowerCase();
  return {
    kind: Object.values(SUBJECT_KIND).includes(kind) ? kind : SUBJECT_KIND.TEXT,
    text: asText(raw.text || raw.query || raw.label || ''),
    id: asText(raw.id || raw.entityId || '') || null,
    hints: {
      location: asText(raw.hints?.location || raw.location || '') || null,
      source: asText(raw.hints?.source || raw.source || '') || null,
      companyName: asText(raw.hints?.companyName || raw.companyName || '') || null,
      contactName: asText(raw.hints?.contactName || raw.contactName || '') || null,
      campaign: asText(raw.hints?.campaign || raw.campaign || '') || null,
    },
  };
}

function intentError(code, message, details = null) {
  const err = new Error(message);
  err.code = code;
  err.details = details;
  return err;
}

/**
 * Validate and normalize a structured OutcomeIntent.
 *
 * Shape:
 * {
 *   tenantId, actorUserId, subjectReference, requestedOutcome,
 *   effectiveDate?, monetaryValues?, notes?, provenance?,
 *   idempotencyKey?, operatorStatement?, serviceType?
 * }
 */
function normalizeOutcomeIntent(raw = {}) {
  const tenantId = asPositiveInt(raw.tenantId ?? raw.clientId ?? raw.client_id);
  if (!tenantId) {
    throw intentError(ERROR.INVALID_INTENT, 'tenantId is required and must be a positive integer');
  }

  const actorUserId = asText(raw.actorUserId ?? raw.actor_user_id ?? raw.actorId);
  if (!actorUserId) {
    throw intentError(ERROR.INVALID_INTENT, 'actorUserId is required');
  }

  const requestedOutcome = asText(raw.requestedOutcome || raw.outcome || '').toUpperCase();
  if (!ALLOWED_OUTCOMES.has(requestedOutcome)) {
    throw intentError(
      ERROR.INVALID_INTENT,
      `requestedOutcome must be one of ${[...ALLOWED_OUTCOMES].join(', ')}`,
      { requestedOutcome }
    );
  }

  const subjectReference = normalizeSubjectReference(raw.subjectReference ?? raw.subject);
  if (!subjectReference || (!subjectReference.id && !subjectReference.text)) {
    throw intentError(ERROR.INVALID_INTENT, 'subjectReference with id or text is required');
  }

  const monetaryValues = normalizeMonetaryValues(raw.monetaryValues || raw.money || {});
  for (const [key, value] of Object.entries(monetaryValues)) {
    if (value.invalid) {
      throw intentError(ERROR.INVALID_INTENT, `monetaryValues.${key} must be a non-negative integer number of cents`);
    }
  }

  let effectiveDate = null;
  if (raw.effectiveDate != null && raw.effectiveDate !== '') {
    const d = new Date(raw.effectiveDate);
    if (Number.isNaN(d.getTime())) {
      throw intentError(ERROR.INVALID_INTENT, 'effectiveDate must be a valid timestamp');
    }
    effectiveDate = d.toISOString();
  }

  const provenance = {
    source: SOURCE_SYSTEM,
    kind: PROVENANCE_KIND.OPERATOR_REPORTED,
    reportedAt: new Date().toISOString(),
    operatorStatement: asText(raw.operatorStatement || raw.statement || '') || null,
    ...(raw.provenance && typeof raw.provenance === 'object' ? raw.provenance : {}),
  };

  const intent = {
    tenantId,
    actorUserId,
    subjectReference,
    requestedOutcome,
    effectiveDate,
    monetaryValues,
    notes: asText(raw.notes) || null,
    provenance,
    serviceType: asText(raw.serviceType || raw.service_type) || null,
    idempotencyKey: asText(raw.idempotencyKey || raw.idempotency_key) || null,
  };

  return intent;
}

function fingerprintIntent(intent) {
  const body = {
    tenantId: intent.tenantId,
    subject: {
      kind: intent.subjectReference.kind,
      id: intent.subjectReference.id,
      text: intent.subjectReference.text,
      hints: intent.subjectReference.hints,
    },
    requestedOutcome: intent.requestedOutcome,
    effectiveDate: intent.effectiveDate,
    monetaryValues: {
      quotedValue: intent.monetaryValues.quotedValue,
      bookedValue: intent.monetaryValues.bookedValue,
      completedValue: intent.monetaryValues.completedValue,
      collectedRevenue: intent.monetaryValues.collectedRevenue,
    },
  };
  return createHash('sha256').update(JSON.stringify(body)).digest('hex');
}

function defaultIdempotencyKey(intent) {
  if (intent.idempotencyKey) return intent.idempotencyKey;
  return `outcome:${intent.tenantId}:${fingerprintIntent(intent)}`;
}

module.exports = {
  ALLOWED_OUTCOMES,
  moneyValue,
  normalizeMonetaryValues,
  normalizeSubjectReference,
  normalizeOutcomeIntent,
  fingerprintIntent,
  defaultIdempotencyKey,
};
