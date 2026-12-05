'use strict';

/**
 * SPEC-OUTCOME-001 — Governed Operator Outcome Ingestion focused tests.
 * Covers the 25 acceptance cases. No Nashua/Milan special-casing.
 */

const { describe, it, beforeEach } = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');

const outcome = require('../index');
const {
  LIFECYCLE_STATE,
  RESOLUTION_STATUS,
  PROVENANCE_KIND,
  MONEY_STATUS,
  ERROR,
  SPEC,
} = outcome;

const REPO_ROOT = path.join(__dirname, '..', '..', '..');

function actor(overrides = {}) {
  return {
    userId: 'user-1',
    role: 'manager',
    clientId: 10,
    activeClientId: 10,
    actorType: 'user',
    ...overrides,
  };
}

function catalogWith(...entities) {
  return { tenantId: 10, entities };
}

function cityLead(label, overrides = {}) {
  return outcome.buildCandidate({
    entityType: 'prospect',
    entityId: overrides.entityId || `prospect-${label.toLowerCase().replace(/\s+/g, '-')}`,
    label: `${label} Lead`,
    prospectId: overrides.entityId || `prospect-${label.toLowerCase().replace(/\s+/g, '-')}`,
    location: label,
    source: overrides.source || 'google_ads',
    attribution: {
      leadSource: overrides.source || 'google_ads',
      attributionStatus: 'deterministic',
      metadata: {
        sourceKind: 'FIRST_PARTY_ATTRIBUTION',
        normalized: { lead_source: overrides.source || 'google_ads', attribution_status: 'deterministic' },
        external: { gclid: overrides.gclid || `gclid-${label}`, campaign_id: '1001' },
        lineage: { prospect_id: overrides.entityId || `prospect-${label.toLowerCase().replace(/\s+/g, '-')}` },
      },
    },
    currentLifecycle: overrides.currentLifecycle || LIFECYCLE_STATE.LEAD,
    walkthroughActionId: overrides.walkthroughActionId || `wt-${label}`,
    evidence: [
      { field: 'name', value: `${label} Lead` },
      { field: 'location', value: label },
    ],
    ...overrides.extra,
  });
}

function memoryReceiptStore() {
  const byKey = new Map();
  return {
    async findByIdempotencyKey(tenantId, key) {
      return byKey.get(`${tenantId}:${key}`) || null;
    },
    async save(receipt) {
      byKey.set(`${receipt.tenantId}:${receipt.idempotencyKey}`, receipt);
      return receipt;
    },
    _map: byKey,
  };
}

function mockRevenuePort() {
  const state = {
    customers: [],
    opportunities: [],
    jobs: [],
    payments: [],
    calls: [],
  };
  let seq = 1;
  const id = (p) => `${p}-${seq++}`;

  return {
    state,
    async createCustomer(clientId, input, ctx) {
      state.calls.push({ op: 'createCustomer', clientId, input, ctx });
      const customer = { id: id('cust'), client_id: clientId, source_prospect_id: input.prospectId };
      state.customers.push(customer);
      return { customer };
    },
    async createOpportunity(clientId, input, ctx) {
      state.calls.push({ op: 'createOpportunity', clientId, input, ctx });
      assert.equal(input.attributionMetadata?.outcomeIngestion?.preservedAcquisition, true);
      const opportunity = {
        id: id('opp'),
        client_id: clientId,
        prospect_id: input.prospectId,
        stage: 'identified',
        source: input.source,
        attribution_status: input.attributionStatus,
        attribution_metadata: input.attributionMetadata,
        estimated_value_cents: input.estimatedValueCents,
      };
      state.opportunities.push(opportunity);
      return { opportunity };
    },
    async updateOpportunity(clientId, opportunityId, input, ctx) {
      state.calls.push({ op: 'updateOpportunity', clientId, opportunityId, input, ctx });
      const opportunity = state.opportunities.find((o) => o.id === opportunityId)
        || { id: opportunityId, client_id: clientId, stage: 'identified' };
      opportunity.stage = input.stage;
      if (!state.opportunities.includes(opportunity)) state.opportunities.push(opportunity);
      return { opportunity };
    },
    async createJob(clientId, input, ctx) {
      state.calls.push({ op: 'createJob', clientId, input, ctx });
      const job = {
        id: id('job'),
        client_id: clientId,
        opportunity_id: input.opportunityId,
        status: 'scheduled',
        quoted_amount_cents: input.quotedAmountCents,
        scheduled_start: input.scheduledStart,
      };
      state.jobs.push(job);
      const opp = state.opportunities.find((o) => o.id === input.opportunityId);
      if (opp && opp.stage === 'quoted') opp.stage = 'booked';
      return { job };
    },
    async completeJob(clientId, jobId, input, ctx) {
      state.calls.push({ op: 'completeJob', clientId, jobId, input, ctx });
      assert.equal(input.completionConfirmed, true);
      const job = state.jobs.find((j) => j.id === jobId) || { id: jobId };
      job.status = 'completed';
      job.final_amount_cents = input.finalAmountCents;
      if (!state.jobs.includes(job)) state.jobs.push(job);
      return {
        job,
        revenueOutcome: {
          booked_revenue_cents: job.quoted_amount_cents || input.finalAmountCents,
          delivered_revenue_cents: input.finalAmountCents,
          collected_revenue_cents: 0,
          outcome_status: 'delivered',
        },
      };
    },
    async recordPayment(clientId, input, ctx) {
      state.calls.push({ op: 'recordPayment', clientId, input, ctx });
      const payment = {
        id: id('pay'),
        job_id: input.jobId,
        amount_cents: input.amountCents,
        status: 'succeeded',
      };
      state.payments.push(payment);
      return {
        payment,
        revenueOutcome: {
          collected_revenue_cents: input.amountCents,
          delivered_revenue_cents: input.amountCents,
          booked_revenue_cents: input.amountCents,
          outcome_status: 'paid',
        },
      };
    },
    async markNurture(clientId, input, ctx) {
      state.calls.push({ op: 'markNurture', clientId, input, ctx });
      return { nurture: true, ...input };
    },
  };
}

async function previewAndConfirm({
  rawIntent,
  catalog,
  snapshot,
  actorOverrides,
  revenuePort,
  receiptStore,
}) {
  const session = outcome.previewOperatorOutcome({
    rawIntent,
    catalog,
    snapshot,
    actor: actor(actorOverrides),
  });
  assert.equal(session.mutable, false);
  if (session.resolution.status !== RESOLUTION_STATUS.RESOLVED) return { session };
  const confirmed = await outcome.confirmOperatorOutcome({
    previewSession: session,
    confirmation: {
      confirmed: true,
      confirmationToken: session.preview.confirmationToken,
    },
    actor: actor(actorOverrides),
    revenuePort: revenuePort || mockRevenuePort(),
    receiptStore: receiptStore || memoryReceiptStore(),
  });
  return { session, confirmed, revenuePort };
}

describe('SPEC-OUTCOME-001 governed operator outcome ingestion', () => {
  it('1. deterministic entity resolution by unique location text', () => {
    const intent = outcome.normalizeOutcomeIntent({
      tenantId: 10,
      actorUserId: 'user-1',
      subjectReference: 'CityAlpha Google lead',
      requestedOutcome: 'COMPLETED',
      monetaryValues: { completedValueCents: 32500 },
    });
    const resolution = outcome.resolveSubject(
      intent,
      catalogWith(cityLead('CityAlpha'), cityLead('CityBeta'))
    );
    assert.equal(resolution.status, RESOLUTION_STATUS.RESOLVED);
    assert.equal(resolution.matched.location, 'CityAlpha');
  });

  it('2. ambiguous resolution fail-closed (no mutation path)', () => {
    const twinA = cityLead('TwinCity', { entityId: 'p-1', walkthroughActionId: 'wt-1' });
    const twinB = cityLead('TwinCity', { entityId: 'p-2', walkthroughActionId: 'wt-2' });
    twinB.label = 'TwinCity Lead';
    twinB.location = 'TwinCity';
    const session = outcome.previewOperatorOutcome({
      rawIntent: {
        tenantId: 10,
        actorUserId: 'user-1',
        subjectReference: 'TwinCity lead',
        requestedOutcome: 'BOOKED',
        monetaryValues: { bookedValueCents: 45000 },
      },
      catalog: catalogWith(twinA, twinB),
      actor: actor(),
    });
    assert.equal(session.resolution.status, RESOLUTION_STATUS.AMBIGUOUS);
    assert.equal(session.mutable, false);
    assert.equal(session.preview, null);
    assert.ok(session.resolution.candidates.length >= 2);
  });

  it('3. not-found fail-closed', () => {
    const session = outcome.previewOperatorOutcome({
      rawIntent: {
        tenantId: 10,
        actorUserId: 'user-1',
        subjectReference: 'TotallyUnknownMunicipality lead',
        requestedOutcome: 'LOST',
      },
      catalog: catalogWith(cityLead('CityAlpha')),
      actor: actor(),
    });
    assert.equal(session.resolution.status, RESOLUTION_STATUS.NOT_FOUND);
    assert.equal(session.mutable, false);
    assert.equal(session.preview, null);
  });

  it('4. no mutation before confirmation', async () => {
    const port = mockRevenuePort();
    const session = outcome.previewOperatorOutcome({
      rawIntent: {
        tenantId: 10,
        actorUserId: 'user-1',
        subjectReference: { kind: 'prospect_id', id: 'prospect-cityalpha' },
        requestedOutcome: 'COMPLETED',
        monetaryValues: { completedValueCents: 32500 },
      },
      catalog: catalogWith(cityLead('CityAlpha')),
      actor: actor(),
    });
    assert.equal(session.mutable, false);
    assert.equal(port.state.calls.length, 0);
    await assert.rejects(
      () => outcome.confirmOperatorOutcome({
        previewSession: session,
        confirmation: { confirmed: false },
        actor: actor(),
        revenuePort: port,
      }),
      (err) => err.code === ERROR.MUTATION_BEFORE_CONFIRMATION
        || err.code === ERROR.CONFIRMATION_REQUIRED
    );
    assert.equal(port.state.calls.length, 0);
  });

  it('5. authorized confirmation succeeds', async () => {
    const { confirmed } = await previewAndConfirm({
      rawIntent: {
        tenantId: 10,
        actorUserId: 'user-1',
        subjectReference: { kind: 'prospect_id', id: 'prospect-cityalpha' },
        requestedOutcome: 'BOOKED',
        monetaryValues: { bookedValueCents: 45000 },
        effectiveDate: '2026-12-18T15:00:00.000Z',
      },
      catalog: catalogWith(cityLead('CityAlpha')),
    });
    assert.equal(confirmed.status, 'confirmed');
    assert.equal(confirmed.mutated, true);
    assert.ok(confirmed.receipt.receiptId);
  });

  it('6. unauthorized confirmation rejected', async () => {
    const session = outcome.previewOperatorOutcome({
      rawIntent: {
        tenantId: 10,
        actorUserId: 'user-1',
        subjectReference: { kind: 'prospect_id', id: 'prospect-cityalpha' },
        requestedOutcome: 'BOOKED',
        monetaryValues: { bookedValueCents: 10000 },
      },
      catalog: catalogWith(cityLead('CityAlpha')),
      actor: actor(),
    });
    await assert.rejects(
      () => outcome.confirmOperatorOutcome({
        previewSession: session,
        confirmation: { confirmed: true, confirmationToken: session.preview.confirmationToken },
        actor: actor({ role: 'viewer', clientId: null, activeClientId: null }),
        revenuePort: mockRevenuePort(),
      }),
      (err) => err.code === ERROR.UNAUTHORIZED
    );
  });

  it('7. tenant isolation', () => {
    assert.throws(
      () => outcome.previewOperatorOutcome({
        rawIntent: {
          tenantId: 10,
          actorUserId: 'user-1',
          subjectReference: { kind: 'prospect_id', id: 'prospect-cityalpha' },
          requestedOutcome: 'LOST',
        },
        catalog: catalogWith(cityLead('CityAlpha')),
        actor: actor({ clientId: 99, activeClientId: 99 }),
      }),
      (err) => err.code === ERROR.TENANT_MISMATCH || err.code === ERROR.UNAUTHORIZED
    );

    // Catalog from another tenant cannot resolve.
    const session = outcome.previewOperatorOutcome({
      rawIntent: {
        tenantId: 10,
        actorUserId: 'user-1',
        subjectReference: 'CityAlpha lead',
        requestedOutcome: 'LOST',
      },
      catalog: { tenantId: 99, entities: [cityLead('CityAlpha')] },
      actor: actor(),
    });
    assert.equal(session.resolution.status, RESOLUTION_STATUS.NOT_FOUND);
  });

  it('8. lead → booked', async () => {
    const port = mockRevenuePort();
    const { confirmed } = await previewAndConfirm({
      rawIntent: {
        tenantId: 10,
        actorUserId: 'user-1',
        subjectReference: { kind: 'prospect_id', id: 'prospect-citybeta' },
        requestedOutcome: 'BOOKED',
        monetaryValues: { bookedValueCents: 45000 },
        effectiveDate: '2026-12-18T12:00:00.000Z',
        operatorStatement: 'CityBeta booked for December 18 for $450.',
      },
      catalog: catalogWith(cityLead('CityBeta')),
      revenuePort: port,
    });
    assert.equal(confirmed.receipt.after.lifecycle, LIFECYCLE_STATE.BOOKED);
    assert.ok(port.state.jobs.length === 1);
    assert.equal(port.state.jobs[0].quoted_amount_cents, 45000);
    assert.equal(port.state.payments.length, 0);
    assert.equal(confirmed.receipt.monetary.collectedRevenue.status, MONEY_STATUS.UNKNOWN);
  });

  it('9. lead → completed with coherent intermediate lifecycle', async () => {
    const port = mockRevenuePort();
    const { session, confirmed } = await previewAndConfirm({
      rawIntent: {
        tenantId: 10,
        actorUserId: 'user-1',
        subjectReference: { kind: 'prospect_id', id: 'prospect-cityalpha' },
        requestedOutcome: 'COMPLETED',
        monetaryValues: { completedValueCents: 32500 },
        operatorStatement: 'The CityAlpha job completed for $325.',
      },
      catalog: catalogWith(cityLead('CityAlpha')),
      revenuePort: port,
    });
    assert.deepEqual(
      session.plan.platformPath,
      ['LEAD', 'QUALIFIED', 'QUOTED', 'BOOKED', 'COMPLETED']
    );
    assert.equal(confirmed.receipt.after.lifecycle, LIFECYCLE_STATE.COMPLETED);
    assert.ok(port.state.calls.some((c) => c.op === 'completeJob'));
    assert.equal(port.state.payments.length, 0);
  });

  it('10. lead → paid', async () => {
    const port = mockRevenuePort();
    const { confirmed } = await previewAndConfirm({
      rawIntent: {
        tenantId: 10,
        actorUserId: 'user-1',
        subjectReference: { kind: 'prospect_id', id: 'prospect-cityalpha' },
        requestedOutcome: 'PAID',
        monetaryValues: { collectedRevenueCents: 120000, completedValueCents: 120000 },
      },
      catalog: catalogWith(cityLead('CityAlpha')),
      revenuePort: port,
    });
    assert.equal(confirmed.receipt.after.lifecycle, LIFECYCLE_STATE.PAID);
    assert.ok(port.state.payments.length === 1);
    assert.equal(port.state.payments[0].amount_cents, 120000);
  });

  it('11. booked != collected', async () => {
    const port = mockRevenuePort();
    const { confirmed } = await previewAndConfirm({
      rawIntent: {
        tenantId: 10,
        actorUserId: 'user-1',
        subjectReference: { kind: 'prospect_id', id: 'prospect-citybeta' },
        requestedOutcome: 'BOOKED',
        monetaryValues: { bookedValueCents: 45000 },
      },
      catalog: catalogWith(cityLead('CityBeta')),
      revenuePort: port,
    });
    assert.equal(confirmed.receipt.monetary.bookedValue.cents, 45000);
    assert.equal(confirmed.receipt.monetary.collectedRevenue.status, MONEY_STATUS.UNKNOWN);
    assert.equal(confirmed.receipt.monetary.semantics.bookedMeansPaid, false);
    assert.equal(port.state.payments.length, 0);
  });

  it('12. completed != collected', async () => {
    const port = mockRevenuePort();
    const { confirmed } = await previewAndConfirm({
      rawIntent: {
        tenantId: 10,
        actorUserId: 'user-1',
        subjectReference: { kind: 'prospect_id', id: 'prospect-cityalpha' },
        requestedOutcome: 'COMPLETED',
        monetaryValues: { completedValueCents: 32500 },
      },
      catalog: catalogWith(cityLead('CityAlpha')),
      revenuePort: port,
    });
    assert.equal(confirmed.receipt.monetary.completedValue.cents, 32500);
    assert.equal(confirmed.receipt.monetary.collectedRevenue.status, MONEY_STATUS.UNKNOWN);
    assert.equal(confirmed.receipt.monetary.semantics.completedMeansPaid, false);
  });

  it('13. paid collected revenue', async () => {
    const port = mockRevenuePort();
    const { confirmed } = await previewAndConfirm({
      rawIntent: {
        tenantId: 10,
        actorUserId: 'user-1',
        subjectReference: { kind: 'prospect_id', id: 'prospect-dealership' },
        requestedOutcome: 'PAID',
        monetaryValues: { collectedRevenueCents: 120000, completedValueCents: 120000 },
        operatorStatement: 'Tony closed the dealership prospect for $1,200.',
      },
      catalog: catalogWith(cityLead('Dealership', { entityId: 'prospect-dealership' })),
      revenuePort: port,
    });
    assert.equal(confirmed.receipt.monetary.collectedRevenue.cents, 120000);
    assert.equal(confirmed.receipt.monetary.collectedRevenue.status, MONEY_STATUS.KNOWN);
  });

  it('14. lost', async () => {
    const port = mockRevenuePort();
    const { confirmed } = await previewAndConfirm({
      rawIntent: {
        tenantId: 10,
        actorUserId: 'user-1',
        subjectReference: { kind: 'prospect_id', id: 'prospect-bedford-dental' },
        requestedOutcome: 'LOST',
        notes: 'We lost the Bedford dental lead.',
      },
      catalog: catalogWith(cityLead('Bedford Dental', {
        entityId: 'prospect-bedford-dental',
        source: 'organic_search',
      })),
      revenuePort: port,
    });
    assert.equal(confirmed.receipt.after.lifecycle, LIFECYCLE_STATE.LOST);
    assert.ok(port.state.calls.some((c) => c.op === 'updateOpportunity' && c.input.stage === 'lost'));
  });

  it('15. cancelled', async () => {
    const port = mockRevenuePort();
    port.state.opportunities.push({ id: 'opp-existing', stage: 'booked', client_id: 10 });
    const lead = cityLead('CityGamma', { entityId: 'prospect-citygamma' });
    lead.opportunityId = 'opp-existing';
    lead.currentLifecycle = LIFECYCLE_STATE.BOOKED;
    const { confirmed } = await previewAndConfirm({
      rawIntent: {
        tenantId: 10,
        actorUserId: 'user-1',
        subjectReference: { kind: 'prospect_id', id: 'prospect-citygamma' },
        requestedOutcome: 'CANCELLED',
        notes: 'That job cancelled.',
      },
      catalog: catalogWith(lead),
      snapshot: {
        hasProspect: true,
        opportunityId: 'opp-existing',
        opportunityStage: 'booked',
        currentLifecycle: LIFECYCLE_STATE.BOOKED,
      },
      revenuePort: port,
    });
    assert.equal(confirmed.receipt.after.lifecycle, LIFECYCLE_STATE.CANCELLED);
    assert.ok(port.state.calls.some((c) => c.op === 'updateOpportunity' && c.input.stage === 'cancelled'));
  });

  it('16. idempotent repeated confirmation', async () => {
    const port = mockRevenuePort();
    const store = memoryReceiptStore();
    const rawIntent = {
      tenantId: 10,
      actorUserId: 'user-1',
      subjectReference: { kind: 'prospect_id', id: 'prospect-cityalpha' },
      requestedOutcome: 'COMPLETED',
      monetaryValues: { completedValueCents: 32500 },
      idempotencyKey: 'test-idem-completed-1',
    };
    const first = await previewAndConfirm({
      rawIntent,
      catalog: catalogWith(cityLead('CityAlpha')),
      revenuePort: port,
      receiptStore: store,
    });
    const second = await previewAndConfirm({
      rawIntent,
      catalog: catalogWith(cityLead('CityAlpha')),
      revenuePort: port,
      receiptStore: store,
    });
    assert.equal(first.confirmed.idempotentReplay, false);
    assert.equal(second.confirmed.idempotentReplay, true);
    assert.equal(second.confirmed.mutated, false);
    assert.equal(second.confirmed.receipt.receiptId, first.confirmed.receipt.receiptId);
    assert.equal(port.state.jobs.length, 1);
  });

  it('17. conflicting outcome handling', () => {
    const lead = cityLead('CityAlpha');
    assert.throws(
      () => outcome.previewOperatorOutcome({
        rawIntent: {
          tenantId: 10,
          actorUserId: 'user-1',
          subjectReference: { kind: 'prospect_id', id: lead.entityId },
          requestedOutcome: 'BOOKED',
          monetaryValues: { bookedValueCents: 10000 },
        },
        catalog: catalogWith(lead),
        snapshot: {
          hasProspect: true,
          opportunityId: 'opp-1',
          opportunityStage: 'lost',
          currentLifecycle: LIFECYCLE_STATE.LOST,
        },
        actor: actor(),
      }),
      (err) => err.code === ERROR.CONFLICTING_OUTCOME
    );
  });

  it('18. attribution preservation', async () => {
    const port = mockRevenuePort();
    await previewAndConfirm({
      rawIntent: {
        tenantId: 10,
        actorUserId: 'user-1',
        subjectReference: { kind: 'prospect_id', id: 'prospect-cityalpha' },
        requestedOutcome: 'COMPLETED',
        monetaryValues: { completedValueCents: 32500 },
      },
      catalog: catalogWith(cityLead('CityAlpha', { gclid: 'gclid-preserve-me' })),
      revenuePort: port,
    });
    const created = port.state.calls.find((c) => c.op === 'createOpportunity');
    assert.ok(created);
    assert.equal(created.input.source, 'google_ads');
    assert.equal(created.input.attributionMetadata.external.gclid, 'gclid-preserve-me');
    assert.equal(created.input.attributionMetadata.outcomeIngestion.preservedAcquisition, true);
  });

  it('19. operator provenance', async () => {
    const { confirmed } = await previewAndConfirm({
      rawIntent: {
        tenantId: 10,
        actorUserId: 'operator-42',
        subjectReference: { kind: 'prospect_id', id: 'prospect-cityalpha' },
        requestedOutcome: 'COMPLETED',
        monetaryValues: { completedValueCents: 32500 },
        operatorStatement: 'The CityAlpha Google lead completed for $325.',
      },
      catalog: catalogWith(cityLead('CityAlpha')),
      actorOverrides: { userId: 'operator-42' },
    });
    assert.equal(confirmed.receipt.actorUserId, 'operator-42');
    assert.equal(confirmed.receipt.source, 'operator_outcome_ingestion');
    assert.equal(
      confirmed.receipt.operatorStatement,
      'The CityAlpha Google lead completed for $325.'
    );
    assert.equal(confirmed.receipt.provenance.kind, PROVENANCE_KIND.OPERATOR_REPORTED);
  });

  it('20. derived intermediate-state provenance', () => {
    const session = outcome.previewOperatorOutcome({
      rawIntent: {
        tenantId: 10,
        actorUserId: 'user-1',
        subjectReference: { kind: 'prospect_id', id: 'prospect-cityalpha' },
        requestedOutcome: 'COMPLETED',
        monetaryValues: { completedValueCents: 32500 },
      },
      catalog: catalogWith(cityLead('CityAlpha')),
      actor: actor(),
    });
    const derived = session.plan.steps.filter(
      (s) => s.provenance.kind === PROVENANCE_KIND.DERIVED_FROM_CONFIRMED_OUTCOME
    );
    const reported = session.plan.steps.filter(
      (s) => s.provenance.kind === PROVENANCE_KIND.OPERATOR_REPORTED
    );
    assert.ok(derived.length >= 1, 'expected derived intermediate steps');
    assert.ok(reported.some((s) => s.action === 'complete_job'));
  });

  it('21. Gate 006 revenue traversal compatibility (booked/collected fields)', async () => {
    const port = mockRevenuePort();
    await previewAndConfirm({
      rawIntent: {
        tenantId: 10,
        actorUserId: 'user-1',
        subjectReference: { kind: 'prospect_id', id: 'prospect-cityalpha' },
        requestedOutcome: 'BOOKED',
        monetaryValues: { bookedValueCents: 45000 },
      },
      catalog: catalogWith(cityLead('CityAlpha')),
      revenuePort: port,
    });
    // Gate 006 read model consumes opportunities + jobs + outcomes.
    // Booked job with no payment → collected UNKNOWN/0 projection, booked known.
    const readModel = outcome.buildOutcomeReadModel({
      prospect: { id: 'prospect-cityalpha', acquisition_source: 'google_ads' },
      opportunity: {
        id: port.state.opportunities[0]?.id,
        stage: 'booked',
        source: 'google_ads',
        estimated_value_cents: 45000,
        attribution_metadata: {
          normalized: { lead_source: 'google_ads', attribution_status: 'deterministic' },
          external: { gclid: 'gclid-CityAlpha' },
        },
      },
      job: port.state.jobs[0],
      payments: [],
      outcome: {
        booked_revenue_cents: 45000,
        delivered_revenue_cents: 0,
        collected_revenue_cents: 0,
        outcome_status: 'booked',
      },
    });
    assert.equal(readModel.lifecycle.isBooked, true);
    assert.equal(readModel.lifecycle.isPaid, false);
    assert.equal(readModel.revenue.bookedValue.cents, 45000);
    assert.equal(readModel.revenue.collectedRevenue.status, MONEY_STATUS.KNOWN_ZERO);
    assert.equal(readModel.acquisition.source, 'google_ads');
  });

  it('22. Gate 007 performance diagnosis compatibility (ZERO vs UNKNOWN + no Penny patch)', () => {
    // Gate 007 contracts already distinguish ZERO vs UNKNOWN; operator outcomes
    // must feed the same money statuses without special-casing.
    const unknown = outcome.moneyValue(null);
    const zero = outcome.moneyValue(0);
    const known = outcome.moneyValue(32500);
    assert.equal(unknown.status, MONEY_STATUS.UNKNOWN);
    assert.equal(zero.status, MONEY_STATUS.KNOWN_ZERO);
    assert.equal(known.status, MONEY_STATUS.KNOWN);

    const gate7 = require('../../penny-paid-acquisition/visualWorkspaceGate7Contract');
    assert.equal(typeof gate7.buildVisualWorkspaceGate7Contract, 'function');
  });

  it('23. no city-name special casing in production package sources', () => {
    // Acceptance fixtures may be real cities in ops notes; production modules must
    // remain generic. Scan implementation files only (not this test file).
    const pkgDir = path.join(REPO_ROOT, 'packages/outcome-ingestion');
    const files = fs.readdirSync(pkgDir)
      .filter((f) => f.endsWith('.js'))
      .map((f) => path.join(pkgDir, f));
    const banned = /\b(nashua|milan)\b/i;
    for (const file of files) {
      const text = fs.readFileSync(file, 'utf8');
      assert.equal(banned.test(text), false, `${path.basename(file)} must not hard-code acceptance city names`);
    }
    const service = fs.readFileSync(path.join(REPO_ROOT, 'services/operatorOutcomeIngestion.js'), 'utf8');
    const route = fs.readFileSync(path.join(REPO_ROOT, 'routes/operatorOutcomes.js'), 'utf8');
    assert.equal(banned.test(service), false);
    assert.equal(banned.test(route), false);
  });

  it('24. ZERO vs UNKNOWN in intent + read model', () => {
    const intent = outcome.normalizeOutcomeIntent({
      tenantId: 10,
      actorUserId: 'user-1',
      subjectReference: 'x',
      requestedOutcome: 'BOOKED',
      monetaryValues: {
        bookedValueCents: 0,
        collectedRevenueCents: null,
      },
    });
    assert.equal(intent.monetaryValues.bookedValue.status, MONEY_STATUS.KNOWN_ZERO);
    assert.equal(intent.monetaryValues.collectedRevenue.status, MONEY_STATUS.UNKNOWN);

    const readModel = outcome.buildOutcomeReadModel({
      prospect: { id: 'p1' },
      opportunity: { id: 'o1', stage: 'booked', estimated_value_cents: 0 },
      job: { id: 'j1', status: 'scheduled', quoted_amount_cents: 0 },
      // No outcome row and no payments → collected is UNKNOWN, not zero.
      payments: [],
    });
    assert.equal(readModel.revenue.bookedValue.status, MONEY_STATUS.KNOWN_ZERO);
    assert.equal(readModel.revenue.collectedRevenue.status, MONEY_STATUS.UNKNOWN);
    assert.equal(readModel.knownVsUnknown.rule, 'ZERO != UNKNOWN');
  });

  it('25. Living Workspace object contract', () => {
    const session = outcome.previewOperatorOutcome({
      rawIntent: {
        tenantId: 10,
        actorUserId: 'user-1',
        subjectReference: { kind: 'prospect_id', id: 'prospect-cityalpha' },
        requestedOutcome: 'COMPLETED',
        monetaryValues: { completedValueCents: 32500 },
      },
      catalog: catalogWith(cityLead('CityAlpha')),
      actor: actor(),
    });
    const lw = session.livingWorkspace;
    assert.equal(lw.spec, SPEC);
    assert.equal(lw.outcome_resolution.object, 'outcome_resolution');
    assert.equal(lw.outcome_preview.object, 'outcome_preview');
    assert.equal(lw.outcome_confirmation.object, 'outcome_confirmation');
    assert.equal(lw.lifecycle_timeline.object, 'lifecycle_timeline');
    assert.equal(lw.revenue_state.object, 'revenue_state');
    assert.equal(lw.attribution_provenance.object, 'attribution_provenance');
    assert.equal(lw.attribution_provenance.preserved, true);
    assert.equal(lw.revenue_state.semantics.roasUsesCollectedRevenueOnly, true);
  });

  it('structured outcome-intent contract rejects brittle-missing fields', () => {
    assert.throws(
      () => outcome.normalizeOutcomeIntent({ tenantId: 10, requestedOutcome: 'BOOKED' }),
      (err) => err.code === ERROR.INVALID_INTENT
    );
  });

  it('Max cannot confirm outcomes', async () => {
    const session = outcome.previewOperatorOutcome({
      rawIntent: {
        tenantId: 10,
        actorUserId: 'user-1',
        subjectReference: { kind: 'prospect_id', id: 'prospect-cityalpha' },
        requestedOutcome: 'BOOKED',
        monetaryValues: { bookedValueCents: 1000 },
      },
      catalog: catalogWith(cityLead('CityAlpha')),
      actor: actor(),
    });
    await assert.rejects(
      () => outcome.confirmOperatorOutcome({
        previewSession: session,
        confirmation: { confirmed: true, confirmationToken: session.preview.confirmationToken },
        actor: actor({ actorType: 'max' }),
        revenuePort: mockRevenuePort(),
      }),
      (err) => err.code === ERROR.MAX_MUTATION_FORBIDDEN
    );
  });

  it('preview summary states matched/current/proposed/monetary/attribution', () => {
    const session = outcome.previewOperatorOutcome({
      rawIntent: {
        tenantId: 10,
        actorUserId: 'user-1',
        subjectReference: { kind: 'prospect_id', id: 'prospect-cityalpha' },
        requestedOutcome: 'COMPLETED',
        monetaryValues: { completedValueCents: 32500 },
      },
      catalog: catalogWith(cityLead('CityAlpha')),
      actor: actor(),
    });
    const lines = session.preview.summaryLines.join('\n');
    assert.match(lines, /Matched:/);
    assert.match(lines, /Current: LEAD/);
    assert.match(lines, /Proposed:.*COMPLETED/);
    assert.match(lines, /Completed value: \$325\.00/);
    assert.match(lines, /Collected revenue: UNKNOWN/);
    assert.match(lines, /Attribution: Preserved/);
  });
});
