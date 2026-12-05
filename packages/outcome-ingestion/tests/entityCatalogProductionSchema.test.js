'use strict';

/**
 * SPEC-OUTCOME-001 — EntityCatalog production-schema compatibility.
 *
 * Proves the loader uses live prospects columns (not stale location/city/
 * acquisition_*), exact prospect_id resolution, fail-closed catalog errors,
 * tenant isolation, and unchanged AMBIGUOUS/NOT_FOUND / no-mutation preview.
 */

const { describe, it } = require('node:test');
const assert = require('node:assert/strict');

const outcome = require('../index');
const {
  RESOLUTION_STATUS,
  ERROR,
  LIFECYCLE_STATE,
} = outcome;

const MILAN_ID = 'c4d34d78-c8a8-4b52-87dc-d08c802d6c15';
const TENANT_10 = 10;

/** Production-shaped prospect row (no location/city/acquisition_* columns). */
function productionProspect(overrides = {}) {
  return {
    id: MILAN_ID,
    company_id: null,
    first_name: 'Milan',
    last_name: null,
    email: 'milan@example.com',
    phone: null,
    source: 'website_walkthrough',
    status: 'warm',
    notes: 'Website Facility Assessment request. Office in Manchester.',
    service_area_match: null,
    setter_status: null,
    created_at: '2026-11-09T21:38:46.125484+00',
    updated_at: '2026-11-09T21:38:46.125484+00',
    client_id: TENANT_10,
    ...overrides,
  };
}

function walkthroughAttribution(overrides = {}) {
  return {
    sourceKind: 'FIRST_PARTY_ATTRIBUTION',
    normalized: {
      lead_source: 'google_ads',
      attribution_status: 'deterministic',
      ...(overrides.normalized || {}),
    },
    raw: {
      gclid: 'gclid-milan-test',
      service_location: 'Manchester',
      ...(overrides.raw || {}),
    },
    external: { gclid: 'gclid-milan-test', campaign_id: '1001' },
    ...(overrides.extra || {}),
  };
}

function mockPool(handlers) {
  const calls = [];
  return {
    calls,
    async query(sql, params) {
      calls.push({ sql, params });
      const text = String(sql);
      for (const [needle, handler] of Object.entries(handlers)) {
        if (text.includes(needle)) {
          if (typeof handler === 'function') return handler(sql, params);
          if (handler instanceof Error) throw handler;
          return { rows: handler };
        }
      }
      throw new Error(`Unexpected SQL in test pool: ${text.slice(0, 120)}`);
    },
  };
}

function productionHandlers(overrides = {}) {
  return {
    'FROM prospects': overrides.prospects || [productionProspect()],
    'FROM companies': overrides.companies || [],
    'FROM opportunities': overrides.opportunities || [],
    "action_type = 'walkthrough_request'": overrides.walkthroughs || [],
    'FROM revenue_jobs': overrides.jobs || [],
    'FROM customers': overrides.customers || [],
    ...overrides.extraHandlers,
  };
}

describe('EntityCatalog production schema loader', () => {
  it('loads production-shaped prospects without stale location/city/acquisition_* columns', async () => {
    const pool = mockPool(productionHandlers());
    const catalog = await outcome.loadEntityCatalogFromDb(pool, TENANT_10);

    const prospectSql = pool.calls.find((c) => c.sql.includes('FROM prospects')).sql;
    assert.doesNotMatch(prospectSql, /\blocation\b/);
    assert.doesNotMatch(prospectSql, /\bcity\b/);
    assert.doesNotMatch(prospectSql, /acquisition_source/);
    assert.doesNotMatch(prospectSql, /acquisition_metadata/);
    assert.match(prospectSql, /\bsource\b/);
    assert.match(prospectSql, /service_area_match/);
    assert.match(prospectSql, /client_id = \$1/);

    const companySql = pool.calls.find((c) => c.sql.includes('FROM companies')).sql;
    assert.doesNotMatch(companySql, /\bcity\b/);
    assert.match(companySql, /\blocation\b/);

    assert.equal(catalog.tenantId, TENANT_10);
    assert.equal(catalog.entities.length, 1);
    assert.equal(catalog.entities[0].entityId, MILAN_ID);
    assert.equal(catalog.entities[0].label, 'Milan');
    assert.equal(catalog.entities[0].source, 'website_walkthrough');
  });

  it('exact prospect_id resolves deterministically for tenant-10 Milan fixture', async () => {
    const pool = mockPool(productionHandlers({
      walkthroughs: [{
        id: 'wt-milan-1',
        created_at: '2026-11-09T21:38:46.125484+00',
        payload: {
          source: 'website_walkthrough',
          prospect_id: MILAN_ID,
          contact: { name: 'Milan', city: 'Manchester', email: 'milan@example.com' },
          attribution: walkthroughAttribution(),
        },
      }],
    }));
    const catalog = await outcome.loadEntityCatalogFromDb(pool, TENANT_10);

    const session = outcome.previewOperatorOutcome({
      rawIntent: {
        tenantId: TENANT_10,
        actorUserId: 'user-1',
        subjectReference: { kind: 'prospect_id', id: MILAN_ID },
        requestedOutcome: 'BOOKED',
        monetaryValues: { bookedValueCents: 45000 },
      },
      catalog,
      actor: {
        userId: 'user-1',
        role: 'manager',
        clientId: TENANT_10,
        activeClientId: TENANT_10,
        actorType: 'user',
      },
    });

    assert.equal(session.resolution.status, RESOLUTION_STATUS.RESOLVED);
    assert.equal(session.resolution.matched.entityId, MILAN_ID);
    assert.equal(session.resolution.matched.prospectId, MILAN_ID);
    assert.equal(session.resolution.matched.location, 'Manchester');
    assert.equal(session.resolution.matched.attribution?.metadata?.external?.gclid, 'gclid-milan-test');
    assert.equal(session.mutable, false);
    assert.ok(session.preview);
  });

  it('missing optional attribution/location does not remove the prospect', async () => {
    const catalog = outcome.buildEntityCatalog({
      tenantId: TENANT_10,
      prospects: [productionProspect({ service_area_match: null })],
      walkthroughs: [],
    });
    assert.equal(catalog.entities.length, 1);
    const entity = catalog.entities[0];
    assert.equal(entity.entityId, MILAN_ID);
    assert.equal(entity.location, null);
    assert.equal(entity.source, 'website_walkthrough');
    assert.equal(entity.attribution?.leadSource, 'website_walkthrough');
    assert.equal(entity.attribution?.metadata, null);
  });

  it('malformed core prospects SELECT cannot silently return []', async () => {
    const schemaErr = Object.assign(
      new Error('column "location" does not exist'),
      { code: '42703', severity: 'ERROR' }
    );
    const pool = mockPool(productionHandlers({
      extraHandlers: { 'FROM prospects': schemaErr },
    }));

    await assert.rejects(
      () => outcome.loadEntityCatalogFromDb(pool, TENANT_10),
      (err) => {
        assert.equal(err.code, ERROR.CATALOG_LOAD_FAILED);
        assert.equal(err.source, 'prospects');
        assert.match(err.message, /location/);
        assert.equal(err.detail?.sqlState, '42703');
        return true;
      }
    );
  });

  it('companies.city schema error also fails closed (not silent empty)', async () => {
    const schemaErr = Object.assign(
      new Error('column "city" does not exist'),
      { code: '42703' }
    );
    const pool = mockPool(productionHandlers({
      extraHandlers: { 'FROM companies': schemaErr },
    }));
    await assert.rejects(
      () => outcome.loadEntityCatalogFromDb(pool, TENANT_10),
      (err) => err.code === ERROR.CATALOG_LOAD_FAILED && err.source === 'companies'
    );
  });

  it('tenant isolation remains intact (client_id param + foreign tenant NOT_FOUND)', async () => {
    const pool = mockPool(productionHandlers());
    await outcome.loadEntityCatalogFromDb(pool, TENANT_10);
    for (const call of pool.calls) {
      assert.equal(call.params[0], TENANT_10);
    }

    const catalog = outcome.buildEntityCatalog({
      tenantId: TENANT_10,
      prospects: [productionProspect()],
    });
    const foreign = outcome.previewOperatorOutcome({
      rawIntent: {
        tenantId: 99,
        actorUserId: 'user-1',
        subjectReference: { kind: 'prospect_id', id: MILAN_ID },
        requestedOutcome: 'LOST',
      },
      catalog,
      actor: {
        userId: 'user-1',
        role: 'manager',
        clientId: 99,
        activeClientId: 99,
        actorType: 'user',
      },
    });
    // Authority binds to actor active tenant; catalog tenant mismatch → NOT_FOUND.
    assert.equal(foreign.resolution.status, RESOLUTION_STATUS.NOT_FOUND);
    assert.equal(foreign.mutable, false);
    assert.equal(foreign.preview, null);
  });

  it('typed prospect_id does not become AMBIGUOUS from a linked walkthrough row', () => {
    const catalog = outcome.buildEntityCatalog({
      tenantId: TENANT_10,
      prospects: [productionProspect()],
      walkthroughs: [{
        id: 'wt-linked',
        payload: {
          prospect_id: MILAN_ID,
          contact: { name: 'Milan', city: 'Manchester' },
          attribution: walkthroughAttribution(),
        },
      }],
    });
    assert.ok(catalog.entities.length >= 2, 'prospect + walkthrough both catalogued');
    const resolution = outcome.resolveSubject(
      outcome.normalizeOutcomeIntent({
        tenantId: TENANT_10,
        actorUserId: 'user-1',
        subjectReference: { kind: 'prospect_id', id: MILAN_ID },
        requestedOutcome: 'LOST',
      }),
      catalog
    );
    assert.equal(resolution.status, RESOLUTION_STATUS.RESOLVED);
    assert.equal(resolution.matched.entityType, 'prospect');
    assert.equal(resolution.matched.entityId, MILAN_ID);
  });

  it('AMBIGUOUS / NOT_FOUND semantics remain unchanged', () => {
    const a = outcome.buildCandidate({
      entityType: 'prospect',
      entityId: 'p-1',
      label: 'TwinCity Lead',
      prospectId: 'p-1',
      location: 'TwinCity',
      source: 'website_walkthrough',
      currentLifecycle: LIFECYCLE_STATE.LEAD,
    });
    const b = outcome.buildCandidate({
      entityType: 'prospect',
      entityId: 'p-2',
      label: 'TwinCity Lead',
      prospectId: 'p-2',
      location: 'TwinCity',
      source: 'website_walkthrough',
      currentLifecycle: LIFECYCLE_STATE.LEAD,
    });
    const ambiguous = outcome.previewOperatorOutcome({
      rawIntent: {
        tenantId: TENANT_10,
        actorUserId: 'user-1',
        subjectReference: 'TwinCity lead',
        requestedOutcome: 'BOOKED',
        monetaryValues: { bookedValueCents: 10000 },
      },
      catalog: { tenantId: TENANT_10, entities: [a, b] },
      actor: {
        userId: 'user-1', role: 'manager', clientId: TENANT_10,
        activeClientId: TENANT_10, actorType: 'user',
      },
    });
    assert.equal(ambiguous.resolution.status, RESOLUTION_STATUS.AMBIGUOUS);
    assert.equal(ambiguous.preview, null);

    const missing = outcome.previewOperatorOutcome({
      rawIntent: {
        tenantId: TENANT_10,
        actorUserId: 'user-1',
        subjectReference: { kind: 'prospect_id', id: '00000000-0000-0000-0000-000000000000' },
        requestedOutcome: 'LOST',
      },
      catalog: outcome.buildEntityCatalog({
        tenantId: TENANT_10,
        prospects: [productionProspect()],
      }),
      actor: {
        userId: 'user-1', role: 'manager', clientId: TENANT_10,
        activeClientId: TENANT_10, actorType: 'user',
      },
    });
    assert.equal(missing.resolution.status, RESOLUTION_STATUS.NOT_FOUND);
    assert.equal(missing.preview, null);
  });

  it('preview path performs no mutation when catalog loads successfully', async () => {
    const mutations = [];
    const pool = mockPool(productionHandlers());
    const catalog = await outcome.loadEntityCatalogFromDb(pool, TENANT_10);
    const revenuePort = {
      async createCustomer(...args) { mutations.push(['createCustomer', args]); },
      async createOpportunity(...args) { mutations.push(['createOpportunity', args]); },
      async updateOpportunity(...args) { mutations.push(['updateOpportunity', args]); },
      async createJob(...args) { mutations.push(['createJob', args]); },
      async completeJob(...args) { mutations.push(['completeJob', args]); },
      async recordPayment(...args) { mutations.push(['recordPayment', args]); },
    };

    const session = outcome.previewOperatorOutcome({
      rawIntent: {
        tenantId: TENANT_10,
        actorUserId: 'user-1',
        subjectReference: { kind: 'prospect_id', id: MILAN_ID },
        requestedOutcome: 'COMPLETED',
        monetaryValues: { completedValueCents: 32500 },
      },
      catalog,
      actor: {
        userId: 'user-1', role: 'manager', clientId: TENANT_10,
        activeClientId: TENANT_10, actorType: 'user',
      },
    });

    assert.equal(session.resolution.status, RESOLUTION_STATUS.RESOLVED);
    assert.equal(session.mutable, false);
    assert.equal(mutations.length, 0);
    assert.ok(pool.calls.every((c) => /^\s*SELECT/i.test(c.sql)));
  });

  it('enrichProspectsFromWalkthroughs prefers Gate 006 walkthrough attribution over intake source', () => {
    const [enriched] = outcome.enrichProspectsFromWalkthroughs(
      [productionProspect()],
      [{
        id: 'wt-1',
        payload: {
          prospect_id: MILAN_ID,
          contact: { city: 'Bedford' },
          attribution: walkthroughAttribution(),
        },
      }]
    );
    assert.equal(enriched._walkthrough_action_id, 'wt-1');
    assert.equal(enriched._service_location, 'Bedford');
    assert.equal(enriched._walkthrough_attribution.normalized.lead_source, 'google_ads');

    const catalog = outcome.buildEntityCatalog({
      tenantId: TENANT_10,
      prospects: [productionProspect()],
      walkthroughs: [{
        id: 'wt-1',
        payload: {
          prospect_id: MILAN_ID,
          contact: { city: 'Bedford' },
          attribution: walkthroughAttribution(),
        },
      }],
    });
    assert.equal(catalog.entities[0].source, 'google_ads');
    assert.equal(catalog.entities[0].location, 'Bedford');
    assert.equal(catalog.entities[0].walkthroughActionId, 'wt-1');
  });
});
