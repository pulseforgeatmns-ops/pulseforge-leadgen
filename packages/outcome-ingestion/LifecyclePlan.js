'use strict';

/**
 * Build the minimum coherent lifecycle mutation for an operator-reported outcome.
 * Intermediate stages are marked DERIVED_FROM_CONFIRMED_OUTCOME.
 * Never fabricates amounts, dates, or payments.
 */

const {
  LIFECYCLE_STATE,
  POSITIVE_PROGRESSION,
  PROVENANCE_KIND,
  MONEY_STATUS,
  ERROR,
  LIFECYCLE_TO_OPPORTUNITY_STAGE,
  LEAD_OPPORTUNITY_STAGES,
} = require('./types');
const { OPPORTUNITY_TRANSITIONS } = require('../../utils/revenueDomain');

function planError(code, message, details = null) {
  const err = new Error(message);
  err.code = code;
  err.details = details;
  return err;
}

/**
 * Derive platform lifecycle from existing canonical records.
 * @param {object} snapshot
 *   {
 *     hasProspect, opportunityStage, jobStatus, outcomeStatus,
 *     qualificationStatus, collectedRevenueCents, bookedRevenueCents,
 *     deliveredRevenueCents, nurture?
 *   }
 */
function deriveCurrentLifecycle(snapshot = {}) {
  if (snapshot.nurture === true
    || String(snapshot.qualificationStatus || '').toUpperCase() === 'NURTURE') {
    return LIFECYCLE_STATE.NURTURE;
  }

  const stage = String(snapshot.opportunityStage || '').toLowerCase();
  if (stage === 'lost') return LIFECYCLE_STATE.LOST;
  if (stage === 'cancelled') return LIFECYCLE_STATE.CANCELLED;

  const collected = snapshot.collectedRevenueCents;
  if (collected != null && Number(collected) > 0) return LIFECYCLE_STATE.PAID;
  if (String(snapshot.outcomeStatus || '').toLowerCase() === 'paid') {
    return LIFECYCLE_STATE.PAID;
  }

  const jobStatus = String(snapshot.jobStatus || '').toLowerCase();
  if (['completed', 'partially_completed'].includes(jobStatus)
    || String(snapshot.outcomeStatus || '').toLowerCase() === 'delivered'
    || (snapshot.deliveredRevenueCents != null && Number(snapshot.deliveredRevenueCents) > 0)) {
    return LIFECYCLE_STATE.COMPLETED;
  }

  if (stage === 'won' || stage === 'booked' || jobStatus === 'scheduled'
    || jobStatus === 'en_route' || jobStatus === 'in_progress') {
    return LIFECYCLE_STATE.BOOKED;
  }

  if (stage === 'quoted') return LIFECYCLE_STATE.QUOTED;
  if (stage === 'qualified') return LIFECYCLE_STATE.QUALIFIED;

  if (!snapshot.hasProspect && !stage) return null;
  if (!stage || LEAD_OPPORTUNITY_STAGES.has(stage)) return LIFECYCLE_STATE.LEAD;
  return LIFECYCLE_STATE.LEAD;
}

function progressionIndex(state) {
  return POSITIVE_PROGRESSION.indexOf(state);
}

function moneyPresent(money) {
  return money && (money.status === MONEY_STATUS.KNOWN || money.status === MONEY_STATUS.KNOWN_ZERO);
}

function moneyCentsOrNull(money) {
  if (!moneyPresent(money)) return null;
  return money.cents;
}

/**
 * Opportunity stage path from `fromStage` inclusive-exclusive to reach `toStage`.
 * Uses only declared OPPORTUNITY_TRANSITIONS (single steps).
 */
function opportunityPath(fromStage, toStage) {
  if (!toStage) return [];
  if (!fromStage) {
    // Creating a new opportunity starts at identified; then walk to target.
    return walkOpportunityStages('identified', toStage);
  }
  if (fromStage === toStage) return [];
  return walkOpportunityStages(fromStage, toStage);
}

function walkOpportunityStages(fromStage, toStage) {
  if (fromStage === toStage) return [];
  const path = [];
  let current = fromStage;
  const guard = new Set();
  while (current !== toStage) {
    if (guard.has(current)) {
      throw planError(ERROR.CONFLICTING_OUTCOME, `Cannot reach opportunity stage ${toStage} from ${fromStage}`);
    }
    guard.add(current);
    const nexts = OPPORTUNITY_TRANSITIONS[current] || [];
    // Prefer the commercial forward path over lost/cancelled.
    const forward = nexts.find((s) => !['lost', 'cancelled'].includes(s) && (
      s === toStage
      || opportunityReachable(s, toStage, new Set([current]))
    ));
    if (!forward) {
      throw planError(
        ERROR.CONFLICTING_OUTCOME,
        `Invalid opportunity progression ${fromStage} → ${toStage}`,
        { current, toStage }
      );
    }
    path.push({ from: current, to: forward });
    current = forward;
  }
  return path;
}

function opportunityReachable(from, target, seen = new Set()) {
  if (from === target) return true;
  if (seen.has(from)) return false;
  seen.add(from);
  for (const next of OPPORTUNITY_TRANSITIONS[from] || []) {
    if (['lost', 'cancelled'].includes(next) && next !== target) continue;
    if (opportunityReachable(next, target, seen)) return true;
  }
  return false;
}

function stepProvenance(isTarget, requestedOutcome) {
  if (isTarget) {
    return {
      kind: PROVENANCE_KIND.OPERATOR_REPORTED,
      basis: `operator_confirmed_${requestedOutcome.toLowerCase()}`,
    };
  }
  return {
    kind: PROVENANCE_KIND.DERIVED_FROM_CONFIRMED_OUTCOME,
    basis: `inferred_to_represent_operator_confirmed_${requestedOutcome.toLowerCase()}`,
  };
}

/**
 * Build proposed mutation plan. Pure — no DB writes.
 */
function buildLifecyclePlan({
  intent,
  resolution,
  snapshot = {},
}) {
  if (!resolution || resolution.status !== 'RESOLVED' || !resolution.matched) {
    throw planError(ERROR.RESOLUTION_NOT_RESOLVED, 'Entity must be RESOLVED before building a lifecycle plan');
  }

  const current = snapshot.currentLifecycle
    || deriveCurrentLifecycle(snapshot)
    || LIFECYCLE_STATE.LEAD;
  const target = intent.requestedOutcome;

  // Conflict: regressing or contradicting a terminal state (except idempotent same target).
  if (current === target) {
    return {
      kind: 'noop_already_at_target',
      currentLifecycle: current,
      targetLifecycle: target,
      steps: [],
      monetary: proposeMonetary(intent, snapshot, target),
      attribution: preserveAttribution(snapshot, resolution),
      conflict: false,
      idempotentEligible: true,
    };
  }

  if (
    (current === LIFECYCLE_STATE.PAID && target !== LIFECYCLE_STATE.PAID)
    || (current === LIFECYCLE_STATE.LOST && ![LIFECYCLE_STATE.LOST].includes(target))
    || (current === LIFECYCLE_STATE.CANCELLED && target !== LIFECYCLE_STATE.CANCELLED)
  ) {
    throw planError(
      ERROR.CONFLICTING_OUTCOME,
      `Existing lifecycle ${current} conflicts with requested ${target}`,
      { current, target }
    );
  }

  // Terminal side-paths
  if (target === LIFECYCLE_STATE.LOST || target === LIFECYCLE_STATE.CANCELLED) {
    return buildTerminalPlan({ intent, current, target, snapshot, resolution });
  }
  if (target === LIFECYCLE_STATE.NURTURE) {
    return buildNurturePlan({ intent, current, snapshot, resolution });
  }

  const currentIdx = progressionIndex(current);
  const targetIdx = progressionIndex(target);
  if (currentIdx < 0 || targetIdx < 0) {
    throw planError(ERROR.CONFLICTING_OUTCOME, `Unsupported progression ${current} → ${target}`);
  }
  if (targetIdx < currentIdx) {
    throw planError(
      ERROR.CONFLICTING_OUTCOME,
      `Cannot regress lifecycle from ${current} to ${target}`,
      { current, target }
    );
  }

  validateRequiredFacts(intent, target);

  const steps = [];
  const needOpportunity = !snapshot.opportunityId;
  const fromOppStage = snapshot.opportunityStage || null;
  const targetOppStage = LIFECYCLE_TO_OPPORTUNITY_STAGE[target];

  if (needOpportunity) {
    steps.push({
      action: 'create_customer_if_needed',
      provenance: stepProvenance(false, target),
    });
    steps.push({
      action: 'create_opportunity',
      stage: 'identified',
      provenance: stepProvenance(target === LIFECYCLE_STATE.LEAD, target),
      estimatedValueCents: pickEstimatedValue(intent),
    });
  }

  const startStage = needOpportunity ? 'identified' : fromOppStage;
  const oppSteps = opportunityPath(startStage, targetOppStage);
  for (const edge of oppSteps) {
    const isTargetEdge = edge.to === targetOppStage
      && ![LIFECYCLE_STATE.COMPLETED, LIFECYCLE_STATE.PAID, LIFECYCLE_STATE.BOOKED].includes(target);
    // For BOOKED/COMPLETED/PAID the opportunity stage advance to booked/won is still
    // derived except the final commercial fact (job/payment) which is operator-reported.
    const derived = !(edge.to === targetOppStage && target === LIFECYCLE_STATE.QUALIFIED)
      && !(edge.to === targetOppStage && target === LIFECYCLE_STATE.QUOTED)
      && !(edge.to === 'booked' && target === LIFECYCLE_STATE.BOOKED && edge.from === 'quoted');
    steps.push({
      action: 'advance_opportunity',
      from: edge.from,
      to: edge.to,
      provenance: stepProvenance(!derived && isTargetEdge, target),
    });
  }

  // Ensure booked opportunity before job for BOOKED+.
  if ([LIFECYCLE_STATE.BOOKED, LIFECYCLE_STATE.COMPLETED, LIFECYCLE_STATE.PAID].includes(target)) {
    if (!snapshot.jobId) {
      // Opportunity must be at least quoted to create a job; path above handles that.
      const needsQuoteAdvance = !oppSteps.some((e) => e.to === 'quoted')
        && fromOppStage !== 'quoted'
        && fromOppStage !== 'booked'
        && fromOppStage !== 'won'
        && !needOpportunity;
      if (needsQuoteAdvance && !['quoted', 'booked', 'won'].includes(fromOppStage)) {
        // opportunityPath already included quoted when targeting booked/won.
      }
      steps.push({
        action: 'create_job',
        quotedAmountCents: pickBookedValue(intent, snapshot),
        scheduledStart: intent.effectiveDate || null,
        scheduledStartPrecision: intent.effectiveDate ? 'operator_supplied' : 'unknown_not_fabricated',
        provenance: stepProvenance(target === LIFECYCLE_STATE.BOOKED, target),
      });
    } else if (target === LIFECYCLE_STATE.BOOKED) {
      // Job already exists — booked is already represented.
    }
  }

  if ([LIFECYCLE_STATE.COMPLETED, LIFECYCLE_STATE.PAID].includes(target)) {
    steps.push({
      action: 'complete_job',
      finalAmountCents: pickCompletedValue(intent, snapshot),
      completionDate: intent.effectiveDate || null,
      completionDatePrecision: intent.effectiveDate ? 'operator_supplied' : 'unknown_not_fabricated',
      provenance: stepProvenance(target === LIFECYCLE_STATE.COMPLETED, target),
    });
    // Advance opportunity booked → won if needed (path may already include it).
    if (!oppSteps.some((e) => e.to === 'won') && fromOppStage !== 'won') {
      // opportunityPath to 'won' should have added it; if job-only completion, ensure won.
      const lastOpp = [...steps].reverse().find((s) => s.action === 'advance_opportunity');
      if (!lastOpp || lastOpp.to !== 'won') {
        const wonFrom = lastOpp?.to || fromOppStage || 'booked';
        if (wonFrom !== 'won' && (OPPORTUNITY_TRANSITIONS[wonFrom] || []).includes('won')) {
          steps.push({
            action: 'advance_opportunity',
            from: wonFrom,
            to: 'won',
            provenance: stepProvenance(false, target),
          });
        }
      }
    }
  }

  if (target === LIFECYCLE_STATE.PAID) {
    steps.push({
      action: 'record_payment',
      amountCents: pickCollectedValue(intent, snapshot),
      receivedAt: intent.effectiveDate || null,
      receivedAtPrecision: intent.effectiveDate ? 'operator_supplied' : 'unknown_not_fabricated',
      provenance: stepProvenance(true, target),
    });
  }

  // Annotate intermediate opportunity advances between LEAD and target as derived.
  annotateDerivedIntermediates(steps, target);

  return {
    kind: 'lifecycle_advance',
    currentLifecycle: current,
    targetLifecycle: target,
    platformPath: buildPlatformPath(current, target),
    steps,
    monetary: proposeMonetary(intent, snapshot, target),
    attribution: preserveAttribution(snapshot, resolution),
    conflict: false,
    idempotentEligible: false,
  };
}

function annotateDerivedIntermediates(steps, target) {
  const targetActions = new Set();
  if (target === LIFECYCLE_STATE.QUALIFIED) targetActions.add('advance_opportunity:qualified');
  if (target === LIFECYCLE_STATE.QUOTED) targetActions.add('advance_opportunity:quoted');
  if (target === LIFECYCLE_STATE.BOOKED) {
    targetActions.add('create_job');
    targetActions.add('advance_opportunity:booked');
  }
  if (target === LIFECYCLE_STATE.COMPLETED) targetActions.add('complete_job');
  if (target === LIFECYCLE_STATE.PAID) targetActions.add('record_payment');

  for (const step of steps) {
    const key = step.action === 'advance_opportunity'
      ? `advance_opportunity:${step.to}`
      : step.action;
    if (!targetActions.has(key) && step.action !== 'create_customer_if_needed') {
      if (step.action === 'create_opportunity' && target === LIFECYCLE_STATE.LEAD) continue;
      step.provenance = {
        kind: PROVENANCE_KIND.DERIVED_FROM_CONFIRMED_OUTCOME,
        basis: `inferred_to_represent_operator_confirmed_${target.toLowerCase()}`,
      };
    } else if (targetActions.has(key)) {
      step.provenance = {
        kind: PROVENANCE_KIND.OPERATOR_REPORTED,
        basis: `operator_confirmed_${target.toLowerCase()}`,
      };
    }
  }
}

function buildPlatformPath(current, target) {
  const fromIdx = progressionIndex(current);
  const toIdx = progressionIndex(target);
  if (fromIdx < 0 || toIdx < 0 || toIdx < fromIdx) return [current, target];
  return POSITIVE_PROGRESSION.slice(fromIdx, toIdx + 1);
}

function buildTerminalPlan({ intent, current, target, snapshot, resolution }) {
  if ([LIFECYCLE_STATE.LOST, LIFECYCLE_STATE.CANCELLED, LIFECYCLE_STATE.PAID].includes(current)
    && current !== target) {
    throw planError(
      ERROR.CONFLICTING_OUTCOME,
      `Existing lifecycle ${current} conflicts with requested ${target}`
    );
  }
  const steps = [];
  if (!snapshot.opportunityId) {
    steps.push({
      action: 'create_customer_if_needed',
      provenance: stepProvenance(false, target),
    });
    steps.push({
      action: 'create_opportunity',
      stage: 'identified',
      provenance: stepProvenance(false, target),
      estimatedValueCents: pickEstimatedValue(intent),
    });
  }
  const from = snapshot.opportunityStage || (snapshot.opportunityId ? snapshot.opportunityStage : 'identified');
  const to = target === LIFECYCLE_STATE.LOST ? 'lost' : 'cancelled';
  // Direct terminal transition is allowed from any non-terminal opportunity stage.
  const allowed = (OPPORTUNITY_TRANSITIONS[from] || []).includes(to);
  if (from && from !== to) {
    if (!allowed && from !== 'identified') {
      // Walk to a stage that can terminal, or if create just happened at identified.
      const path = opportunityPath(from === 'identified' || !from ? 'identified' : from, from);
      void path;
    }
    if ((OPPORTUNITY_TRANSITIONS[from] || []).includes(to) || from === 'identified' || !snapshot.opportunityId) {
      steps.push({
        action: 'advance_opportunity',
        from: from || 'identified',
        to,
        closedReason: intent.notes || `operator_reported_${to}`,
        provenance: stepProvenance(true, target),
      });
    } else {
      throw planError(
        ERROR.CONFLICTING_OUTCOME,
        `Cannot mark ${to} from opportunity stage ${from}`
      );
    }
  }
  return {
    kind: 'terminal',
    currentLifecycle: current,
    targetLifecycle: target,
    platformPath: [current, target],
    steps,
    monetary: proposeMonetary(intent, snapshot, target),
    attribution: preserveAttribution(snapshot, resolution),
    conflict: false,
    idempotentEligible: false,
  };
}

function buildNurturePlan({ intent, current, snapshot, resolution }) {
  return {
    kind: 'nurture',
    currentLifecycle: current,
    targetLifecycle: LIFECYCLE_STATE.NURTURE,
    platformPath: [current, LIFECYCLE_STATE.NURTURE],
    steps: [{
      action: 'mark_nurture',
      notes: intent.notes || null,
      provenance: stepProvenance(true, LIFECYCLE_STATE.NURTURE),
    }],
    monetary: proposeMonetary(intent, snapshot, LIFECYCLE_STATE.NURTURE),
    attribution: preserveAttribution(snapshot, resolution),
    conflict: false,
    idempotentEligible: false,
  };
}

function validateRequiredFacts(intent, target) {
  const m = intent.monetaryValues;
  if (target === LIFECYCLE_STATE.QUOTED && !moneyPresent(m.quotedValue) && !moneyPresent(m.bookedValue)) {
    // Quoted without amount is allowed but quoted value stays UNKNOWN — do not fabricate.
  }
  if (target === LIFECYCLE_STATE.BOOKED && !moneyPresent(m.bookedValue) && !moneyPresent(m.quotedValue)) {
    // Booked value UNKNOWN is allowed; ROAS must not invent it.
  }
  if (target === LIFECYCLE_STATE.COMPLETED && !moneyPresent(m.completedValue)
    && !moneyPresent(m.bookedValue) && !moneyPresent(m.quotedValue)) {
    // Completed without amount: completed value UNKNOWN — still allowed if operator
    // only asserts completion. Commit layer will require finalAmount only when
    // creating/completing via revenueService; we pass through UNKNOWN as refusal
    // to invent, requiring operator amount for complete_job.
    throw planError(
      ERROR.AMOUNT_REQUIRED,
      'completedValue (or booked/quoted value) is required to record COMPLETED without fabricating amounts'
    );
  }
  if (target === LIFECYCLE_STATE.PAID && !moneyPresent(m.collectedRevenue)
    && !moneyPresent(m.completedValue) && !moneyPresent(m.bookedValue)) {
    throw planError(
      ERROR.AMOUNT_REQUIRED,
      'collectedRevenue (or completed/booked value) is required to record PAID without fabricating amounts'
    );
  }
}

function pickEstimatedValue(intent) {
  return moneyCentsOrNull(intent.monetaryValues.quotedValue)
    ?? moneyCentsOrNull(intent.monetaryValues.bookedValue)
    ?? moneyCentsOrNull(intent.monetaryValues.completedValue)
    ?? 0; // opportunity.estimated_value_cents is NOT NULL ≥0; 0 means unknown estimate, not fabricated revenue
}

function pickBookedValue(intent, snapshot) {
  return moneyCentsOrNull(intent.monetaryValues.bookedValue)
    ?? moneyCentsOrNull(intent.monetaryValues.quotedValue)
    ?? moneyCentsOrNull(intent.monetaryValues.completedValue)
    ?? (snapshot.bookedRevenueCents != null ? Number(snapshot.bookedRevenueCents) : null)
    ?? (snapshot.estimatedValueCents != null ? Number(snapshot.estimatedValueCents) : null)
    ?? 0;
}

function pickCompletedValue(intent, snapshot) {
  const v = moneyCentsOrNull(intent.monetaryValues.completedValue)
    ?? moneyCentsOrNull(intent.monetaryValues.bookedValue)
    ?? moneyCentsOrNull(intent.monetaryValues.quotedValue)
    ?? (snapshot.deliveredRevenueCents != null ? Number(snapshot.deliveredRevenueCents) : null)
    ?? (snapshot.bookedRevenueCents != null ? Number(snapshot.bookedRevenueCents) : null);
  if (v == null) {
    throw planError(ERROR.AMOUNT_REQUIRED, 'completedValue is required');
  }
  return v;
}

function pickCollectedValue(intent, snapshot) {
  const v = moneyCentsOrNull(intent.monetaryValues.collectedRevenue)
    ?? moneyCentsOrNull(intent.monetaryValues.completedValue)
    ?? moneyCentsOrNull(intent.monetaryValues.bookedValue)
    ?? (snapshot.deliveredRevenueCents != null ? Number(snapshot.deliveredRevenueCents) : null);
  if (v == null || v <= 0) {
    throw planError(ERROR.AMOUNT_REQUIRED, 'collectedRevenue must be a positive cent amount for PAID');
  }
  return v;
}

function proposeMonetary(intent, snapshot, target) {
  const quoted = intent.monetaryValues.quotedValue;
  const booked = intent.monetaryValues.bookedValue;
  const completed = intent.monetaryValues.completedValue;
  const collected = intent.monetaryValues.collectedRevenue;

  return {
    quotedValue: quoted.status === MONEY_STATUS.UNKNOWN && snapshot.estimatedValueCents != null
      ? {
        status: Number(snapshot.estimatedValueCents) === 0 ? MONEY_STATUS.KNOWN_ZERO : MONEY_STATUS.KNOWN,
        cents: Number(snapshot.estimatedValueCents),
        provenance: PROVENANCE_KIND.OBSERVED_BY_SYSTEM,
      }
      : { ...quoted, provenance: PROVENANCE_KIND.OPERATOR_REPORTED },
    bookedValue: moneyPresent(booked)
      ? { ...booked, provenance: PROVENANCE_KIND.OPERATOR_REPORTED }
      : moneyPresent(quoted) && [LIFECYCLE_STATE.BOOKED, LIFECYCLE_STATE.COMPLETED, LIFECYCLE_STATE.PAID].includes(target)
        ? { ...quoted, provenance: PROVENANCE_KIND.DERIVED_FROM_CONFIRMED_OUTCOME }
        : { status: MONEY_STATUS.UNKNOWN, cents: null },
    completedValue: moneyPresent(completed)
      ? { ...completed, provenance: PROVENANCE_KIND.OPERATOR_REPORTED }
      : { status: MONEY_STATUS.UNKNOWN, cents: null },
    collectedRevenue: moneyPresent(collected)
      ? { ...collected, provenance: PROVENANCE_KIND.OPERATOR_REPORTED }
      : target === LIFECYCLE_STATE.PAID
        ? { status: MONEY_STATUS.UNKNOWN, cents: null }
        : { status: MONEY_STATUS.UNKNOWN, cents: null },
    semantics: {
      bookedMeansPaid: false,
      completedMeansPaid: false,
      paidMeansCollectedRevenue: true,
      zeroEqualsUnknown: false,
    },
  };
}

function preserveAttribution(snapshot, resolution) {
  const fromMatch = resolution.matched?.attribution || null;
  const fromSnapshot = snapshot.attribution || null;
  const attribution = fromSnapshot || fromMatch || null;
  return {
    preserved: true,
    replaceAcquisitionProvenance: false,
    attribution,
    note: 'Outcome ingestion never replaces acquisition provenance',
  };
}

module.exports = {
  deriveCurrentLifecycle,
  buildLifecyclePlan,
  opportunityPath,
  proposeMonetary,
  preserveAttribution,
  pickBookedValue,
  pickCompletedValue,
  pickCollectedValue,
};
