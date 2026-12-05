'use strict';

/**
 * SPEC-OUTCOME-001 EntityCatalog production-schema compatibility.
 *
 * Proves the loader uses canonical deployed prospect columns, joins Gate 006
 * walkthrough attribution instead of nonexistent prospect mirrors, and never
 * converts a core catalog failure into NOT_FOUND.
 */

const { describe, it } = require('node:test');
const assert = require('node:assert/strict');

const outcome = require('../index');
const {
  RESOLUTION_STATUS,
  LIFECYCLE_STATE,
  PROVENANCE_KIND,
  MONEY_STATUS,
  ERROR,
  PROSPECTS_CATALOG_SQL,
  COMPANIES_CATALOG_SQL,
  CORE_CATALOG_SOURCES,
  AUXILIARY_CATALOG_SOURCES,
} = outcome;

/** Production-shaped tenant-10 website_walkthrough prospect (acceptance fixture). */
const MILAN_PROSPECT_ID = 'c4d34d78-c8a8-4b52-87dc-d08c802d6c15';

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

function productionShapedProspect(overrides = {}) {
  return {
    id: MILAN_PROSPECT_ID,
    first_name: 'Milan',
    last_name: null,
    email: 'milan@example.com',
    phone: null,
    company_id: null,
    source: 'website_walkthrough',
    status: 'warm',
    notes: 'Website Facility Assessment request.',
    setter_status: 'new',
    service_area_match: null,
    created_at: '2026-11-09T21:38:46.125484Z',
    updated_at: '2026-11-09T21:38:46.125484Z',
    // Intentionally absent optional fields — must still resolve:
    // location, city, acquisition_source, acquisition_metadata
    ...overrides,
  };
}

function googleWalkthrough(overrides = {}) {
  return {
    id: overrides.id || 'wt-action-1',
    created_at: '2026-11-09T21:38:40.000Z',
    payload: {
      source: 'website_walkthrough',
      prospect_id: overrides.prospectId || MILAN_PROSPECT_ID,
      contact: {
        name: 'Milan',
        business_name: 'Facility Client',
        email: 'milan@example.com',
        city: overrides.city || 'Manchester',
        space_type: 'law_office',
        space_type_label: 'Law office',
      },
      attribution: {
        sourceKind: 'FIRST_PARTY_ATTRIBUTION',
        raw: {
          gclid: overrides.gclid || 'Cj0KCQiA-gclid',
          gbraid: overrides.gbraid || null,
          wbraid: overrides.wbraid || null,
          campaign_id: overrides.campaignId || '1001',
          service_location: overrides.city || 'Manchester',
        },
        normalized: {
          lead_source: 'google_ads',
          attribution_status: 'deterministic',
        },
        provenance: { sourceKind: 'FIRST_PARTY_ATTRIBUTION' },
      },
      ...(overrides.payload || {}),
    },
  };
}

function mockPool(handlers) {
  return {
    async query(sql, params) {
      const normalized = String(sql).replace(/\s+/g, ' ').trim().toLowerCase();
      for (const handler of handlers) {
        if (handler.match(normalized, sql, params)) {
          return handler.run(sql, params);
        }
      }
      const err = new Error(`unexpected SQL: ${sql.slice(0, 120)}`);
      err.code = '42P01';
      throw err;
    },
  };
}

function assertNoStaleProspectColumns(sql) {
  const select = String(sql).toLowerCase();
  assert.equal(/\blocation\b/.test(select), false, 'prospects SQL must not select location');
  assert.equal(/\bcity\b/.test(select), false, 'prospects SQL must not select city');
  assert.equal(/\bacquisition_source\b/.test(select), false, 'prospects SQL must not select acquisition_source');
  assert.equal(/\bacquisition_metadata\b/.test(select), false, 'prospects SQL must not select acquisition_metadata');
}

describe('EntityCatalog production schema compatibility', () => {
  it('prospects catalog SQL uses production-safe columns only', () => {
    assertNoStaleProspectColumns(PROSPECTS_CATALOG_SQL);
    assert.match(PROSPECTS_CATALOG_SQL, /\bfirst_name\b/);
    assert.match(PROSPECTS_CATALOG_SQL, /\bsource\b/);
    assert.match(PROSPECTS_CATALOG_SQL, /\bsetter_status\b/);
    assert.match(PROSPECTS_CATALOG_SQL, /client_id\s*=\s*\$1/i);
  });

  it('companies catalog SQL does not select nonexistent city column', () => {
    const sql = String(COMPANIES_CATALOG_SQL).toLowerCase();
    assert.equal(/\bcity\b/.test(sql), false);
    assert.match(COMPANIES_CATALOG_SQL, /\bname\b/);
  });

  it('core vs auxiliary source classification is explicit', () => {
    assert.deepEqual([...CORE_CATALOG_SOURCES], ['prospects']);
    assert.ok(AUXILIARY_CATALOG_SOURCES.includes('walkthroughs'));
    assert.ok(AUXILIARY_CATALOG_SOURCES.includes('companies'));
  });

  it('production-shaped prospects schema loads and exact prospect_id resolves', async () => {
    const pool = mockPool([
      {
        match: (n) => n.includes('from prospects'),
        run: () => ({ rows: [productionShapedProspect()] }),
      },
      {
        match: (n) => n.includes('from companies'),
        run: () => ({ rows: [] }),
      },
      {
        match: (n) => n.includes('from opportunities'),
        run: () => ({ rows: [] }),
      },
      {
        match: (n) => n.includes('from agent_actions'),
        run: () => ({ rows: [googleWalkthrough()] }),
      },
      {
        match: (n) => n.includes('from revenue_jobs'),
        run: () => ({ rows: [] }),
      },
      {
        match: (n) => n.includes('from customers'),
        run: () => ({ rows: [] }),
      },
    ]);

    const catalog = await outcome.loadEntityCatalogFromDb(pool, 10);
    assert.equal(catalog.tenantId, 10);
    assert.equal(catalog.degradedSources.length, 0);

    const session = outcome.previewOperatorOutcome({
      rawIntent: {
        tenantId: 10,
        actorUserId: 'user-1',
        subjectReference: { kind: 'prospect_id', id: MILAN_PROSPECT_ID },
        requestedOutcome: 'COMPLETED',
        monetaryValues: { completedValueCents: 32500 },
      },
      catalog,
      actor: actor(),
    });

    assert.equal(session.resolution.status, RESOLUTION_STATUS.RESOLVED);
    assert.equal(session.resolution.reason, 'exact_id');
    assert.equal(session.resolution.matched.prospectId, MILAN_PROSPECT_ID);
    assert.match(session.resolution.matched.label, /Milan/i);
    assert.equal(session.preview.mutable, false);
  });

  it('absent optional geography does not remove the prospect', () => {
    const catalog = outcome.buildEntityCatalog({
      tenantId: 10,
      prospects: [productionShapedProspect({ service_area_match: null })],
      walkthroughs: [],
    });
    const resolution = outcome.resolveSubject(
      outcome.normalizeOutcomeIntent({
        tenantId: 10,
        actorUserId: 'user-1',
        subjectReference: { kind: 'prospect_id', id: MILAN_PROSPECT_ID },
        requestedOutcome: 'BOOKED',
        monetaryValues: { bookedValueCents: 1000 },
      }),
      catalog
    );
    assert.equal(resolution.status, RESOLUTION_STATUS.RESOLVED);
    assert.equal(resolution.matched.location, null);
  });

  it('absent optional attribution fields do not remove the prospect', () => {
    const catalog = outcome.buildEntityCatalog({
      tenantId: 10,
      prospects: [productionShapedProspect()],
      walkthroughs: [],
    });
    assert.equal(catalog.entities.some((e) => e.prospectId === MILAN_PROSPECT_ID), true);
    const resolution = outcome.resolveSubject(
      outcome.normalizeOutcomeIntent({
        tenantId: 10,
        actorUserId: 'user-1',
        subjectReference: { kind: 'prospect_id', id: MILAN_PROSPECT_ID },
        requestedOutcome: 'BOOKED',
        monetaryValues: { bookedValueCents: 1000 },
      }),
      catalog
    );
    assert.equal(resolution.status, RESOLUTION_STATUS.RESOLVED);
  });

  it('walkthrough agent_actions supply Google attribution without prospect mirrors', () => {
    const catalog = outcome.buildEntityCatalog({
      tenantId: 10,
      prospects: [productionShapedProspect()],
      walkthroughs: [googleWalkthrough({ gclid: 'gclid-preserve-prod' })],
    });
    const matched = catalog.entities.find((e) => e.entityType === 'prospect');
    assert.equal(matched.source, 'google_ads');
    assert.equal(matched.attribution.leadSource, 'google_ads');
    assert.equal(matched.attribution.metadata.raw.gclid, 'gclid-preserve-prod');
    assert.equal(matched.attribution.metadata.raw.campaign_id, '1001');
    assert.equal(matched.location, 'Manchester');
    assert.equal(matched.walkthroughActionId, 'wt-action-1');
  });

  it('malformed core prospects query cannot silently return []', async () => {
    const pool = mockPool([
      {
        match: (n) => n.includes('from prospects'),
        run: () => {
          const err = new Error('column "location" does not exist');
          err.code = '42703';
          throw err;
        },
      },
    ]);

    await assert.rejects(
      () => outcome.loadEntityCatalogFromDb(pool, 10),
      (err) => {
        assert.equal(err.code, ERROR.CATALOG_LOAD_FAILED);
        assert.equal(err.source, 'prospects');
        assert.equal(err.status, 503);
        assert.match(err.message, /location/);
        return true;
      }
    );
  });

  it('core catalog failure cannot become NOT_FOUND', async () => {
    const pool = mockPool([
      {
        match: (n) => n.includes('from prospects'),
        run: () => {
          throw Object.assign(new Error('relation "prospects" does not exist'), { code: '42P01' });
        },
      },
    ]);

    let loadErr = null;
    try {
      await outcome.loadEntityCatalogFromDb(pool, 10);
    } catch (err) {
      loadErr = err;
    }
    assert.ok(loadErr);
    assert.equal(outcome.isCatalogLoadError(loadErr), true);

    // Simulate the service boundary: catalog load failure must surface before
    // resolution, so NOT_FOUND is never produced for this failure class.
    assert.notEqual(loadErr.code, RESOLUTION_STATUS.NOT_FOUND);
    assert.equal(loadErr.code, ERROR.CATALOG_LOAD_FAILED);
  });

  it('legitimate no-match still produces NOT_FOUND', () => {
    const catalog = outcome.buildEntityCatalog({
      tenantId: 10,
      prospects: [productionShapedProspect()],
    });
    const resolution = outcome.resolveSubject(
      outcome.normalizeOutcomeIntent({
        tenantId: 10,
        actorUserId: 'user-1',
        subjectReference: { kind: 'prospect_id', id: '00000000-0000-4000-8000-000000000099' },
        requestedOutcome: 'BOOKED',
        monetaryValues: { bookedValueCents: 1000 },
      }),
      catalog
    );
    assert.equal(resolution.status, RESOLUTION_STATUS.NOT_FOUND);
    assert.equal(resolution.reason, 'no_deterministic_match');
  });

  it('legitimate ambiguity still produces AMBIGUOUS', () => {
    const twinA = productionShapedProspect({ id: 'aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaa1', first_name: 'Alex' });
    const twinB = productionShapedProspect({ id: 'bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbb2', first_name: 'Alex' });
    const catalog = outcome.buildEntityCatalog({
      tenantId: 10,
      prospects: [twinA, twinB],
      walkthroughs: [
        googleWalkthrough({
          id: 'wt-a',
          prospectId: twinA.id,
          city: 'TwinCity',
          payload: { contact: { name: 'Alex', city: 'TwinCity', business_name: 'Twin A' } },
        }),
        googleWalkthrough({
          id: 'wt-b',
          prospectId: twinB.id,
          city: 'TwinCity',
          payload: { contact: { name: 'Alex', city: 'TwinCity', business_name: 'Twin B' } },
        }),
      ],
    });
    // Force two location-equal candidates via text reference.
    for (const entity of catalog.entities.filter((e) => e.entityType === 'prospect')) {
      entity.location = 'TwinCity';
      entity.label = 'TwinCity Lead';
    }
    const resolution = outcome.resolveSubject(
      outcome.normalizeOutcomeIntent({
        tenantId: 10,
        actorUserId: 'user-1',
        subjectReference: { kind: 'text', text: 'TwinCity' },
        requestedOutcome: 'BOOKED',
        monetaryValues: { bookedValueCents: 1000 },
      }),
      catalog
    );
    assert.equal(resolution.status, RESOLUTION_STATUS.AMBIGUOUS);
  });

  it('tenant isolation: foreign tenant prospect never resolves under tenant 10', () => {
    const foreign = productionShapedProspect({ id: MILAN_PROSPECT_ID });
    const catalog = outcome.buildEntityCatalog({
      tenantId: 99,
      prospects: [foreign],
    });
    const resolution = outcome.resolveSubject(
      outcome.normalizeOutcomeIntent({
        tenantId: 10,
        actorUserId: 'user-1',
        subjectReference: { kind: 'prospect_id', id: MILAN_PROSPECT_ID },
        requestedOutcome: 'BOOKED',
        monetaryValues: { bookedValueCents: 1000 },
      }),
      catalog
    );
    assert.equal(resolution.status, RESOLUTION_STATUS.NOT_FOUND);
    assert.equal(resolution.reason, 'tenant_catalog_mismatch');
  });

  it('loader scopes prospects by client_id and ignores other tenants', async () => {
    const seen = [];
    const pool = mockPool([
      {
        match: (n) => n.includes('from prospects'),
        run: (_sql, params) => {
          seen.push(params[0]);
          assert.equal(params[0], 10);
          return {
            rows: [
              productionShapedProspect(),
              // Simulate a buggy pool that returns a foreign row: mapper still
              // trusts SQL scope; resolution stays tenant-bound via catalog.tenantId.
            ],
          };
        },
      },
      { match: () => true, run: () => ({ rows: [] }) },
    ]);
    const catalog = await outcome.loadEntityCatalogFromDb(pool, 10);
    assert.deepEqual(seen, [10]);
    assert.equal(catalog.tenantId, 10);
  });

  it('auxiliary companies schema failure degrades without emptying prospects', async () => {
    const pool = mockPool([
      {
        match: (n) => n.includes('from prospects'),
        run: () => ({ rows: [productionShapedProspect()] }),
      },
      {
        match: (n) => n.includes('from companies'),
        run: () => {
          throw Object.assign(new Error('column "city" does not exist'), { code: '42703' });
        },
      },
      { match: () => true, run: () => ({ rows: [] }) },
    ]);
    const catalog = await outcome.loadEntityCatalogFromDb(pool, 10);
    assert.equal(catalog.entities.some((e) => e.prospectId === MILAN_PROSPECT_ID), true);
    assert.equal(catalog.degradedSources.some((d) => d.source === 'companies'), true);

    const resolution = outcome.resolveSubject(
      outcome.normalizeOutcomeIntent({
        tenantId: 10,
        actorUserId: 'user-1',
        subjectReference: { kind: 'prospect_id', id: MILAN_PROSPECT_ID },
        requestedOutcome: 'BOOKED',
        monetaryValues: { bookedValueCents: 1000 },
      }),
      catalog
    );
    assert.equal(resolution.status, RESOLUTION_STATUS.RESOLVED);
  });

  it('preview performs no lifecycle/revenue mutation', () => {
    const catalog = outcome.buildEntityCatalog({
      tenantId: 10,
      prospects: [productionShapedProspect()],
      walkthroughs: [googleWalkthrough()],
    });
    const session = outcome.previewOperatorOutcome({
      rawIntent: {
        tenantId: 10,
        actorUserId: 'user-1',
        subjectReference: { kind: 'prospect_id', id: MILAN_PROSPECT_ID },
        requestedOutcome: 'COMPLETED',
        monetaryValues: { completedValueCents: 32500 },
      },
      catalog,
      actor: actor(),
    });
    assert.equal(session.mutable, false);
    assert.equal(session.preview.mutable, false);
    assert.equal(session.preview.requiresConfirmation, true);
    assert.equal(session.phase, 'preview');
  });

  it('original acquisition attribution is preserved (not replaced by OPERATOR_REPORTED)', () => {
    const catalog = outcome.buildEntityCatalog({
      tenantId: 10,
      prospects: [productionShapedProspect()],
      walkthroughs: [googleWalkthrough({ gclid: 'gclid-keep' })],
    });
    const session = outcome.previewOperatorOutcome({
      rawIntent: {
        tenantId: 10,
        actorUserId: 'user-1',
        subjectReference: { kind: 'prospect_id', id: MILAN_PROSPECT_ID },
        requestedOutcome: 'COMPLETED',
        monetaryValues: { completedValueCents: 32500 },
        operatorStatement: 'Operator reported completion.',
      },
      catalog,
      actor: actor(),
    });
    assert.equal(session.plan.attribution.preserved, true);
    assert.equal(session.plan.attribution.replaceAcquisitionProvenance, false);
    assert.equal(session.plan.attribution.attribution.leadSource, 'google_ads');
    assert.equal(session.plan.attribution.attribution.metadata.raw.gclid, 'gclid-keep');
    assert.notEqual(session.resolution.matched.source, 'OPERATOR_REPORTED');
    assert.equal(
      session.plan.steps.some((s) => s.provenance?.kind === PROVENANCE_KIND.OPERATOR_REPORTED),
      true
    );
  });

  it('ZERO != UNKNOWN semantics remain unchanged', () => {
    const unknown = outcome.moneyValue(null);
    const zero = outcome.moneyValue(0);
    assert.equal(unknown.status, MONEY_STATUS.UNKNOWN);
    assert.equal(zero.status, MONEY_STATUS.KNOWN_ZERO);

    const readModel = outcome.buildOutcomeReadModel({
      prospect: { id: MILAN_PROSPECT_ID, source: 'website_walkthrough' },
      opportunity: {
        id: 'opp-1',
        stage: 'booked',
        source: 'google_ads',
        estimated_value_cents: 0,
        attribution_metadata: {
          normalized: { lead_source: 'google_ads', attribution_status: 'deterministic' },
          external: { gclid: 'gclid-keep' },
        },
      },
      job: { id: 'job-1', status: 'scheduled', quoted_amount_cents: 0 },
      payments: [],
    });
    assert.equal(readModel.revenue.bookedValue.status, MONEY_STATUS.KNOWN_ZERO);
    assert.equal(readModel.revenue.collectedRevenue.status, MONEY_STATUS.UNKNOWN);
    assert.equal(readModel.acquisition.source, 'google_ads');
    assert.equal(readModel.lifecycle.state, LIFECYCLE_STATE.BOOKED);
  });

  it('empty successful catalog still yields NOT_FOUND for missing id', async () => {
    const pool = mockPool([
      { match: (n) => n.includes('from prospects'), run: () => ({ rows: [] }) },
      { match: () => true, run: () => ({ rows: [] }) },
    ]);
    const catalog = await outcome.loadEntityCatalogFromDb(pool, 10);
    assert.equal(catalog.entities.length, 0);
    const resolution = outcome.resolveSubject(
      outcome.normalizeOutcomeIntent({
        tenantId: 10,
        actorUserId: 'user-1',
        subjectReference: { kind: 'prospect_id', id: MILAN_PROSPECT_ID },
        requestedOutcome: 'BOOKED',
        monetaryValues: { bookedValueCents: 1000 },
      }),
      catalog
    );
    assert.equal(resolution.status, RESOLUTION_STATUS.NOT_FOUND);
  });
});
