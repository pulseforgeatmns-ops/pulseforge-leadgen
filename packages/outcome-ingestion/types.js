'use strict';

/**
 * SPEC-OUTCOME-001 — Governed operator outcome ingestion contracts.
 *
 * Platform-level. Not Penny-specific. Penny/Max/Scout/AO consume the
 * canonical revenue lifecycle this package mutates after confirmation.
 */

const SPEC = 'SPEC-OUTCOME-001';
const SOURCE_SYSTEM = 'operator_outcome_ingestion';

/** Canonical commercial lifecycle (operator-facing). */
const LIFECYCLE_STATE = Object.freeze({
  LEAD: 'LEAD',
  QUALIFIED: 'QUALIFIED',
  QUOTED: 'QUOTED',
  BOOKED: 'BOOKED',
  COMPLETED: 'COMPLETED',
  PAID: 'PAID',
  LOST: 'LOST',
  CANCELLED: 'CANCELLED',
  NURTURE: 'NURTURE',
});

const TERMINAL_STATES = Object.freeze(new Set([
  LIFECYCLE_STATE.LOST,
  LIFECYCLE_STATE.CANCELLED,
  LIFECYCLE_STATE.PAID,
]));

const POSITIVE_PROGRESSION = Object.freeze([
  LIFECYCLE_STATE.LEAD,
  LIFECYCLE_STATE.QUALIFIED,
  LIFECYCLE_STATE.QUOTED,
  LIFECYCLE_STATE.BOOKED,
  LIFECYCLE_STATE.COMPLETED,
  LIFECYCLE_STATE.PAID,
]);

const RESOLUTION_STATUS = Object.freeze({
  RESOLVED: 'RESOLVED',
  AMBIGUOUS: 'AMBIGUOUS',
  NOT_FOUND: 'NOT_FOUND',
});

const PROVENANCE_KIND = Object.freeze({
  OBSERVED_BY_SYSTEM: 'OBSERVED_BY_SYSTEM',
  OPERATOR_REPORTED: 'OPERATOR_REPORTED',
  DERIVED_FROM_CONFIRMED_OUTCOME: 'DERIVED_FROM_CONFIRMED_OUTCOME',
});

const MONEY_STATUS = Object.freeze({
  KNOWN: 'KNOWN',
  KNOWN_ZERO: 'KNOWN_ZERO',
  UNKNOWN: 'UNKNOWN',
});

const CONFIRMATION_STATUS = Object.freeze({
  PENDING: 'pending_confirmation',
  CONFIRMED: 'confirmed',
  CANCELLED: 'cancelled',
  CONFLICT: 'conflict',
  REJECTED: 'rejected',
});

const SUBJECT_KIND = Object.freeze({
  TEXT: 'text',
  PROSPECT_ID: 'prospect_id',
  WALKTHROUGH_ACTION_ID: 'walkthrough_action_id',
  OPPORTUNITY_ID: 'opportunity_id',
  COMPANY_ID: 'company_id',
  CONTACT: 'contact',
  JOB_ID: 'job_id',
  LEAD: 'lead',
  SERVICE_LOCATION: 'service_location',
});

const ENTITY_TYPE = Object.freeze({
  PROSPECT: 'prospect',
  WALKTHROUGH_REQUEST: 'walkthrough_request',
  OPPORTUNITY: 'opportunity',
  COMPANY: 'company',
  CONTACT: 'contact',
  JOB: 'job',
  CUSTOMER: 'customer',
});

const ERROR = Object.freeze({
  INVALID_INTENT: 'INVALID_INTENT',
  UNAUTHORIZED: 'UNAUTHORIZED',
  TENANT_MISMATCH: 'TENANT_MISMATCH',
  RESOLUTION_NOT_RESOLVED: 'RESOLUTION_NOT_RESOLVED',
  MUTATION_BEFORE_CONFIRMATION: 'MUTATION_BEFORE_CONFIRMATION',
  PREVIEW_NOT_FOUND: 'PREVIEW_NOT_FOUND',
  PREVIEW_EXPIRED: 'PREVIEW_EXPIRED',
  PREVIEW_ALREADY_CONFIRMED: 'PREVIEW_ALREADY_CONFIRMED',
  CONFIRMATION_REQUIRED: 'CONFIRMATION_REQUIRED',
  CONFLICTING_OUTCOME: 'CONFLICTING_OUTCOME',
  AMOUNT_REQUIRED: 'AMOUNT_REQUIRED',
  DATE_REQUIRED: 'DATE_REQUIRED',
  MAX_MUTATION_FORBIDDEN: 'MAX_MUTATION_FORBIDDEN',
  IDEMPOTENCY_REQUIRED: 'IDEMPOTENCY_REQUIRED',
  /** Core entity catalog query/schema failure — never masquerade as NOT_FOUND. */
  CATALOG_LOAD_FAILED: 'CATALOG_LOAD_FAILED',
});

/** Map platform lifecycle → opportunity.stage targets (where applicable). */
const LIFECYCLE_TO_OPPORTUNITY_STAGE = Object.freeze({
  [LIFECYCLE_STATE.LEAD]: 'identified',
  [LIFECYCLE_STATE.QUALIFIED]: 'qualified',
  [LIFECYCLE_STATE.QUOTED]: 'quoted',
  [LIFECYCLE_STATE.BOOKED]: 'booked',
  [LIFECYCLE_STATE.COMPLETED]: 'won',
  [LIFECYCLE_STATE.PAID]: 'won',
  [LIFECYCLE_STATE.LOST]: 'lost',
  [LIFECYCLE_STATE.CANCELLED]: 'cancelled',
  [LIFECYCLE_STATE.NURTURE]: null,
});

/**
 * Opportunity stages that correspond to a platform LEAD (pre-qualified).
 * contacted is still pre-qualification commercially.
 */
const LEAD_OPPORTUNITY_STAGES = Object.freeze(new Set(['identified', 'contacted']));

module.exports = {
  SPEC,
  SOURCE_SYSTEM,
  LIFECYCLE_STATE,
  TERMINAL_STATES,
  POSITIVE_PROGRESSION,
  RESOLUTION_STATUS,
  PROVENANCE_KIND,
  MONEY_STATUS,
  CONFIRMATION_STATUS,
  SUBJECT_KIND,
  ENTITY_TYPE,
  ERROR,
  LIFECYCLE_TO_OPPORTUNITY_STAGE,
  LEAD_OPPORTUNITY_STAGES,
};
