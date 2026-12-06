'use strict';

/**
 * SPEC-OUTCOME-UI-001 — pure preview-intent builder (browser + Node tests).
 */

const OPERATOR_OUTCOMES = Object.freeze([
  'QUALIFIED',
  'QUOTED',
  'BOOKED',
  'COMPLETED',
  'PAID',
  'LOST',
  'CANCELLED',
  'NURTURE',
]);

const MONETARY_FIELD_BY_OUTCOME = Object.freeze({
  QUOTED: 'quotedValueCents',
  BOOKED: 'bookedValueCents',
  COMPLETED: 'completedValueCents',
  PAID: 'collectedRevenueCents',
});

/** Progressive disclosure: only fields legitimately tied to each canonical outcome. */
const OUTCOME_CAPTURE_PROFILE = Object.freeze({
  QUALIFIED: {
    showEffectiveDate: true,
    monetaryCentsKey: null,
    showOperatorStatement: false,
    outcomeHint: 'Qualification does not require a dollar amount.',
  },
  QUOTED: {
    showEffectiveDate: true,
    monetaryCentsKey: 'quotedValueCents',
    monetaryLabel: 'Quote / estimate value (USD)',
    showOperatorStatement: false,
    outcomeHint: 'Enter the quoted amount if known.',
  },
  BOOKED: {
    showEffectiveDate: true,
    monetaryCentsKey: 'bookedValueCents',
    monetaryLabel: 'Booked / contract value (USD)',
    showOperatorStatement: false,
    outcomeHint: 'Enter the booked value if known.',
  },
  COMPLETED: {
    showEffectiveDate: true,
    monetaryCentsKey: 'completedValueCents',
    monetaryLabel: 'Completed / service value (USD)',
    showOperatorStatement: false,
    outcomeHint: 'Enter the completed job value if known.',
  },
  PAID: {
    showEffectiveDate: true,
    monetaryCentsKey: 'collectedRevenueCents',
    monetaryLabel: 'Collected revenue (USD)',
    showOperatorStatement: false,
    outcomeHint: 'Enter collected revenue if known.',
  },
  LOST: {
    showEffectiveDate: true,
    monetaryCentsKey: null,
    showOperatorStatement: true,
    operatorStatementLabel: 'Loss reason (optional)',
    outcomeHint: 'Optional structured reason — do not put dollar amounts in Notes.',
  },
  CANCELLED: {
    showEffectiveDate: true,
    monetaryCentsKey: null,
    showOperatorStatement: true,
    operatorStatementLabel: 'Cancellation reason (optional)',
    outcomeHint: 'Optional structured reason — supplementary context belongs in Notes.',
  },
  NURTURE: {
    showEffectiveDate: true,
    monetaryCentsKey: null,
    showOperatorStatement: false,
    outcomeHint: 'Nurture does not require a dollar amount.',
  },
});

function getOutcomeCaptureProfile(outcome) {
  const key = String(outcome || '').toUpperCase();
  return OUTCOME_CAPTURE_PROFILE[key] || {
    showEffectiveDate: true,
    monetaryCentsKey: null,
    showOperatorStatement: false,
    outcomeHint: null,
  };
}

/**
 * Parse dollar input: empty → omit (unknown). Explicit 0 → 0 cents.
 * Invalid → null (caller should surface validation).
 */
function parseDollarToCents(raw) {
  if (raw == null || String(raw).trim() === '') return undefined;
  const normalized = String(raw).trim().replace(/,/g, '');
  if (!normalized) return undefined;
  const dollars = Number(normalized);
  if (!Number.isFinite(dollars) || dollars < 0) return null;
  return Math.round(dollars * 100);
}

function buildPreviewIntent({
  prospectId,
  requestedOutcome,
  effectiveDate,
  notes,
  monetaryDollars = {},
  operatorStatement,
} = {}) {
  if (!prospectId) throw new Error('prospect_id_required');
  const outcome = String(requestedOutcome || '').toUpperCase();
  if (!OPERATOR_OUTCOMES.includes(outcome)) throw new Error('invalid_outcome');

  const profile = getOutcomeCaptureProfile(outcome);
  const monetaryValues = {};
  const centsKey = profile.monetaryCentsKey || MONETARY_FIELD_BY_OUTCOME[outcome];
  if (centsKey && Object.prototype.hasOwnProperty.call(monetaryDollars, centsKey)) {
    const cents = parseDollarToCents(monetaryDollars[centsKey]);
    if (cents === null) throw new Error('invalid_monetary');
    if (cents !== undefined) monetaryValues[centsKey] = cents;
  }

  const intent = {
    subjectReference: { kind: 'prospect_id', id: String(prospectId) },
    requestedOutcome: outcome,
  };
  if (effectiveDate) intent.effectiveDate = effectiveDate;
  if (notes && String(notes).trim()) intent.notes = String(notes).trim();
  if (Object.keys(monetaryValues).length) intent.monetaryValues = monetaryValues;
  const statement = operatorStatement != null ? String(operatorStatement).trim() : '';
  if (profile.showOperatorStatement && statement) intent.operatorStatement = statement;
  return intent;
}

function filterProspects(prospects, query, activeTenantId) {
  const tenant = activeTenantId == null ? null : Number(activeTenantId);
  const q = String(query || '').trim().toLowerCase();
  return (prospects || []).filter((row) => {
    if (tenant != null && Number(row.client_id) !== tenant && row.client_id != null) return false;
    if (!q) return true;
    const name = `${row.first_name || ''} ${row.last_name || ''}`.trim();
    const hay = [
      name,
      row.email,
      row.phone,
      row.company_name,
      row.status,
      row.vertical,
      row.id,
    ].filter(Boolean).join(' ').toLowerCase();
    return hay.includes(q);
  });
}

const STEP_LABELS = Object.freeze({
  create_customer_if_needed: 'Create customer record if missing',
  create_opportunity: 'Create opportunity',
  advance_opportunity: 'Update opportunity stage',
  create_job: 'Create revenue job',
  complete_job: 'Mark job completed',
  record_payment: 'Record payment',
  mark_nurture: 'Mark nurture follow-up',
});

const root = typeof globalThis !== 'undefined' ? globalThis : {};
root.OperatorOutcomeIntent = {
  OPERATOR_OUTCOMES,
  MONETARY_FIELD_BY_OUTCOME,
  OUTCOME_CAPTURE_PROFILE,
  STEP_LABELS,
  parseDollarToCents,
  getOutcomeCaptureProfile,
  buildPreviewIntent,
  filterProspects,
};

if (typeof module !== 'undefined' && module.exports) {
  module.exports = {
    OPERATOR_OUTCOMES,
    MONETARY_FIELD_BY_OUTCOME,
    OUTCOME_CAPTURE_PROFILE,
    STEP_LABELS,
    parseDollarToCents,
    getOutcomeCaptureProfile,
    buildPreviewIntent,
    filterProspects,
  };
}