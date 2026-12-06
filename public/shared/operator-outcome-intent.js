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

function buildPreviewIntent({ prospectId, requestedOutcome, effectiveDate, notes, monetaryDollars = {} }) {
  if (!prospectId) throw new Error('prospect_id_required');
  const outcome = String(requestedOutcome || '').toUpperCase();
  if (!OPERATOR_OUTCOMES.includes(outcome)) throw new Error('invalid_outcome');

  const monetaryValues = {};
  const centsKey = MONETARY_FIELD_BY_OUTCOME[outcome];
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
  STEP_LABELS,
  parseDollarToCents,
  buildPreviewIntent,
  filterProspects,
};

if (typeof module !== 'undefined' && module.exports) {
  module.exports = {
    OPERATOR_OUTCOMES,
    MONETARY_FIELD_BY_OUTCOME,
    STEP_LABELS,
    parseDollarToCents,
    buildPreviewIntent,
    filterProspects,
  };
}