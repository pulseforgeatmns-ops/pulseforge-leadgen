'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const { planRepair } = require('../scripts/repairStalePromotionGeographyTerminal');
const { admissionContextFromConfig } = require('../utils/scoutUnenrichedQueueHygiene');

const LEGACY_CLIENT_SERVICE_AREA = [
  'Manchester', 'Bedford', 'Goffstown', 'Hooksett', 'Londonderry', 'Auburn',
];

const MISSION = {
  structuredMission: {
    market: { eligibleSubsegments: ['managed_facilities'] },
    geography: {
      cities: [
        'Manchester', 'Bedford', 'Londonderry', 'Hooksett', 'Auburn', 'Goffstown', 'Nashua', 'Merrimack',
      ],
    },
  },
};

const admissionContext = {
  ...admissionContextFromConfig({ service_area: LEGACY_CLIENT_SERVICE_AREA }, MISSION),
  allowedCities: ['manchester', 'bedford', 'londonderry', 'hooksett', 'auburn', 'goffstown', 'nashua', 'merrimack'],
  sourceMissionId: 'mission_anchor_facility_buyers_test',
};

test('plans repair for Nashua/Merrimack outside_geography terminals admitted by mission', () => {
  const rows = [
    {
      id: 'rpm',
      client_id: 10,
      company: 'Real Property Management Absolute',
      domain: 'rpmabsolute.example',
      vertical: 'property_management_nashua_nh',
      location: '2 Wellman Ave #250, Nashua, NH 03064',
      notes: 'x | queue_terminal: {"reason":"outside_geography","at":"2026-12-01T00:00:00.000Z"}',
    },
    {
      id: 'gnpm',
      client_id: 10,
      company: 'Great North Property Management',
      domain: 'greatnorthpm.example',
      vertical: 'property_management_merrimack_nh',
      location: '636 Daniel Webster Hwy, Merrimack, NH 03054',
      notes: 'x | queue_terminal: {"reason":"outside_geography"}',
    },
    {
      id: 'boston',
      client_id: 10,
      company: 'Boston Property Management LLC',
      domain: 'bostonpm.example',
      vertical: 'property_management_boston_ma',
      location: 'Boston, MA',
      notes: 'x | queue_terminal: {"reason":"outside_geography"}',
    },
  ];

  const plan = planRepair(rows, admissionContext, { dryRun: true });
  assert.equal(plan.summary.repair, 2);
  assert.equal(plan.summary.skip, 1);
  assert.ok(plan.repair.every(item => item.notesAfter.includes('queue_terminal_archived:')));
  assert.ok(plan.repair.every(item => item.notesAfter.includes('geography_terminal_repair:')));
  assert.equal(plan.skip.find(s => s.id === 'boston')?.reason, 'outside_geography');
});