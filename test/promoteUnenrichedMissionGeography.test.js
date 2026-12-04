'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const {
  promotionServiceAreaMatch,
  promoteRecord,
} = require('../scripts/promoteUnenriched');
const {
  admissionContextFromConfig,
  permanentMissionMismatch,
} = require('../utils/scoutUnenrichedQueueHygiene');

const LEGACY_CLIENT_SERVICE_AREA = [
  'Manchester', 'Bedford', 'Goffstown', 'Hooksett', 'Londonderry', 'Auburn',
];

const ANCHOR_FACILITY_MISSION_PAYLOAD = {
  structuredMission: {
    market: { segment: 'short_term_rental', eligibleSubsegments: ['managed_facilities', 'restaurant_foh'] },
    geography: {
      cities: [
        'Manchester', 'Bedford', 'Londonderry', 'Hooksett', 'Auburn', 'Goffstown', 'Nashua', 'Merrimack',
      ],
    },
  },
};

const clientConfig = { service_area: LEGACY_CLIENT_SERVICE_AREA };

function facilityRow(overrides = {}) {
  return {
    id: 'row-1',
    client_id: 10,
    company: overrides.company || 'Example PM',
    domain: overrides.domain || 'example-pm.com',
    website_url: 'https://example-pm.com',
    vertical: 'property_management_manchester_nh',
    location: overrides.location || 'Manchester, NH',
    notes: overrides.notes || '',
    ...overrides,
  };
}

test('promotion geography uses mission cities over legacy six-city service_area', () => {
  const nashua = facilityRow({
    company: 'Real Property Management Absolute',
    location: '2 Wellman Ave #250, Nashua, NH 03064',
  });
  const merrimack = facilityRow({
    company: 'Great North Property Management',
    location: '636 Daniel Webster Hwy, Merrimack, NH 03054',
  });
  const boston = facilityRow({ location: 'Boston, MA' });

  assert.ok(promotionServiceAreaMatch(nashua, clientConfig, ANCHOR_FACILITY_MISSION_PAYLOAD));
  assert.ok(promotionServiceAreaMatch(merrimack, clientConfig, ANCHOR_FACILITY_MISSION_PAYLOAD));
  assert.equal(promotionServiceAreaMatch(boston, clientConfig, ANCHOR_FACILITY_MISSION_PAYLOAD), null);

  const staleOnly = promotionServiceAreaMatch(nashua, clientConfig, {});
  assert.equal(staleOnly, null);
});

test('permanentMissionMismatch and promotion geography agree for tenant 10 facility rows', () => {
  const nashua = facilityRow({
    company: 'Real Property Management Absolute',
    location: '2 Wellman Ave #250, Nashua, NH 03064',
  });
  const mismatch = permanentMissionMismatch(nashua, clientConfig, ANCHOR_FACILITY_MISSION_PAYLOAD);
  assert.equal(mismatch, null);
  assert.ok(promotionServiceAreaMatch(nashua, clientConfig, ANCHOR_FACILITY_MISSION_PAYLOAD));
});

test('promoteRecord passes Nashua with mission payload before enrichment', async () => {
  let enriched = false;
  let verified = false;
  const nashua = facilityRow({
    company: 'Real Property Management Absolute',
    domain: 'rpmabsolute.example',
    website_url: 'https://rpmabsolute.example',
    location: '2 Wellman Ave #250, Nashua, NH 03064',
  });
  const result = await promoteRecord(nashua, {
    db: {
      query: async (sql, params) => {
        if (/acquisition_outbound_programs/.test(sql)) {
          return { rows: [{ payload: ANCHOR_FACILITY_MISSION_PAYLOAD }] };
        }
        if (/acquisition_missions/.test(sql)) return { rows: [] };
        if (/FROM clients/.test(sql)) return { rows: [] };
        if (/UPDATE scout_unenriched/.test(sql)) return { rowCount: 1 };
        throw new Error(`unexpected query: ${sql}`);
      },
    },
    loadClientConfig: async () => clientConfig,
    enrich: async () => { enriched = true; return { email: null }; },
    verify: async () => { verified = true; throw new Error('verify should not run for no email'); },
  });
  assert.equal(result.reason, 'email_unresolved');
  assert.equal(enriched, true);
  assert.equal(verified, false);
  assert.notEqual(result.reason, 'outside_geography');
});

test('promoteRecord still rejects Boston with active mission geography', async () => {
  let enriched = false;
  const result = await promoteRecord(facilityRow({ location: 'Boston, MA' }), {
    db: {
      query: async (sql) => {
        if (/acquisition_outbound_programs/.test(sql)) {
          return { rows: [{ payload: ANCHOR_FACILITY_MISSION_PAYLOAD }] };
        }
        if (/acquisition_missions/.test(sql)) return { rows: [] };
        if (/UPDATE scout_unenriched/.test(sql)) return { rowCount: 1 };
        throw new Error(`unexpected query: ${sql}`);
      },
    },
    loadClientConfig: async () => clientConfig,
    enrich: async () => { enriched = true; return {}; },
    verify: async () => { throw new Error('verify should not run'); },
  });
  assert.equal(result.reason, 'outside_geography');
  assert.equal(enriched, false);
});

test('operator and synthetic emails never invoke Bouncer verify', async () => {
  for (const email of ['jacob@gopulseforge.com', 'test@testtesty.com']) {
    let verified = false;
    const row = facilityRow({
      domain: 'acme-facility.example',
      website_url: 'https://acme-facility.example',
      location: 'Manchester, NH',
    });
    const result = await promoteRecord(row, {
      db: {
        query: async (sql) => {
          if (/acquisition_outbound_programs/.test(sql)) {
            return { rows: [{ payload: ANCHOR_FACILITY_MISSION_PAYLOAD }] };
          }
          if (/acquisition_missions/.test(sql)) return { rows: [] };
          throw new Error(`unexpected query: ${sql}`);
        },
      },
      loadClientConfig: async () => clientConfig,
      enrich: async () => ({
        email,
        contact: 'Test',
        source: ['hunter'],
      }),
      verify: async () => {
        verified = true;
        throw new Error('Bouncer verify must not run');
      },
    });
    assert.equal(verified, false, email);
    assert.equal(result.emailResolved, true);
    assert.match(result.reason, /operator_email_domain|synthetic_test_domain/);
  }
});

test('personal Gmail is not blocked before Bouncer', () => {
  const { blockPaidVerificationBeforeBouncer } = require('../utils/scoutUnenrichedQueueHygiene');
  assert.equal(blockPaidVerificationBeforeBouncer('owner.person@gmail.com'), null);
  assert.equal(blockPaidVerificationBeforeBouncer('map0876@yahoo.com'), null);
});