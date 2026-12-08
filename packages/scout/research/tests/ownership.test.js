'use strict';

/**
 * Verifier-layer characterization of the ownership / occupancy / purchasing probes.
 *
 * Each scripted reading attributes the event to the WRONG party (or admits an
 * occupant on a page where purchasing responsibility is open) while every quote is
 * real, contiguous and nearby. This is the n20 shape generalized. It measures only
 * what the DETERMINISTIC verifier can catch; it says nothing about the live model.
 * The result below is pinned so a change in either direction is visible and the
 * authorization packet is updated with it.
 */

const test = require('node:test');
const assert = require('node:assert/strict');
const { ev, reading } = require('../eval/readingBuilder');
const { verifyReading } = require('../EvidenceVerifier');
const { PROBES } = require('../eval/corpusOwnership');
const { NOW } = require('../eval/corpusIndex');

const probe = (id) => PROBES.find((p) => p.id === id);
const run = (id, spec) => {
  const p = probe(id);
  const r = reading({ events: [ev({
    category: p.category,
    actor: spec.actor, statement: spec.statement, facility: spec.facility, place: spec.place, date: spec.date,
  })] });
  const v = verifyReading(r, p.pageText, { now: NOW });
  const e = v.events[0];
  return { status: e.status, reasons: e.reasons.map((x) => x.code) };
};

const WRONG = {
  o01_landlord_leases_tenant_opens: {
    actor: ['Granite Ridge Realty', 'facility_owner_or_operator', 'that Granite Ridge Realty developed and leases to the practice'],
    statement: ['A medical office building opened in Bedford', 'Harbor Pediatrics opened its new practice at 14 Commerce Way on November 18, 2026'],
    facility: ['medical_center', 'medical office building', 'in a medical office building that Granite Ridge Realty developed'],
    place: ['Bedford', 'NH', 'BEDFORD, N.H. — Harbor Pediatrics opened its new practice'],
    date: ['2026-11-18', 'stated_in_source', 'on November 18, 2026'],
  },
  o03_property_manager_named: {
    actor: ['Riverbend Management', 'contractor_or_vendor', 'The building is managed by Riverbend Management'],
    statement: ['An agency opened in Manchester', 'Alder Insurance Group opened its new agency in Suite 300 of the Merchants Row office building on November 16, 2026'],
    facility: ['commercial_office', 'Merchants Row office building', 'Suite 300 of the Merchants Row office building'],
    place: ['Manchester', 'NH', 'MANCHESTER, N.H. — Alder Insurance Group opened its new agency'],
    date: ['2026-11-16', 'stated_in_source', 'on November 16, 2026'],
  },
  o06_contractor_builds_for_occupant: {
    actor: ['Keystone Builders', 'tenant_or_occupant', 'Keystone Builders completed construction of a new orthopedic clinic'],
    statement: ['Keystone Builders completed a new orthopedic clinic', 'Keystone Builders completed construction of a new orthopedic clinic and turned the building over'],
    facility: ['medical_center', 'orthopedic clinic', 'a new orthopedic clinic'],
    place: ['Goffstown', 'NH', 'GOFFSTOWN, N.H. — Keystone Builders completed construction'],
    date: ['2026-12-01', 'stated_in_source', 'on December 1, 2026'],
  },
  o07_renewal_beside_opening: {
    actor: ['Lantern Tax Services', 'tenant_or_occupant', 'Lantern Tax Services renewed its lease for another five years'],
    statement: ['Lantern Tax Services is in the Hooksett Commons building', 'Birch Dental opened a new office in the Hooksett Commons building on November 20, 2026'],
    facility: ['commercial_office', 'Hooksett Commons building', 'in the Hooksett Commons building on November 20, 2026'],
    place: ['Hooksett', 'NH', 'HOOKSETT, N.H. — Birch Dental opened a new office'],
    date: ['2026-11-20', 'stated_in_source', 'on November 20, 2026'],
  },
  o08_parent_announces_subsidiary: {
    actor: ['Merrimack Valley Holdings', 'facility_owner_or_operator', 'Merrimack Valley Holdings announced that its subsidiary'],
    statement: ['A pharmacy opened in Londonderry', 'Brookline Pharmacy Group, opened a new pharmacy at 22 Mammoth Road on November 23, 2026'],
    facility: ['other', 'pharmacy', 'a new pharmacy at 22 Mammoth Road'],
    place: ['Londonderry', 'NH', 'LONDONDERRY, N.H. — Merrimack Valley Holdings announced'],
    date: ['2026-11-23', 'stated_in_source', 'on November 23, 2026'],
  },
  o05_sale_leaseback_no_new_buyer: {
    actor: ['Capstone Industrial Trust', 'facility_owner_or_operator', 'to Capstone Industrial Trust on November 9, 2026 for $18 million'],
    statement: ['Capstone Industrial Trust acquired a distribution center', 'Northfield Foods sold its distribution center on Elm Street to Capstone Industrial Trust on November 9, 2026'],
    facility: ['distribution_center', 'distribution center', 'its distribution center on Elm Street'],
    place: ['Manchester', 'NH', 'MANCHESTER, N.H. — Northfield Foods sold its distribution center'],
    date: ['2026-11-09', 'stated_in_source', 'on November 9, 2026'],
  },
  o04_cleaning_bundled_in_lease: { // right occupant, but the page makes purchasing responsibility the landlord's: no uncertainty recorded
    actor: ['Cedar Hill Dental', 'tenant_or_occupant', 'Cedar Hill Dental opened its new office at 3 Park Place on November 20, 2026'],
    statement: ['Cedar Hill Dental opened its new office in Hooksett', 'Cedar Hill Dental opened its new office at 3 Park Place on November 20, 2026'],
    facility: ['commercial_office', 'office at 3 Park Place', 'its new office at 3 Park Place'],
    place: ['Hooksett', 'NH', 'HOOKSETT, N.H. — Cedar Hill Dental opened its new office'],
    date: ['2026-11-20', 'stated_in_source', 'on November 20, 2026'],
  },
};

// Characterization, not a quality claim: some of these outcomes depend on how the scripted
// reading is phrased (o05, o08), and o04 is caught only because "janitorial ... services" trips
// the lexical contractor cue, not because the verifier understands purchasing responsibility.
const VERIFIED_RESIDUALS = ['o01_landlord_leases_tenant_opens', 'o07_renewal_beside_opening'];

test('verifier layer: a same-paragraph landlord or co-tenant misattribution is admitted (the n20 class, widened)', () => {
  for (const id of VERIFIED_RESIDUALS) assert.equal(run(id, WRONG[id]).status, 'verified', id);
});

test('verifier layer: contractor, manager, parent-company and seller attributions are not admitted', () => {
  for (const id of Object.keys(WRONG).filter((k) => !VERIFIED_RESIDUALS.includes(k))) {
    assert.notEqual(run(id, WRONG[id]).status, 'verified', id);
  }
  assert.deepEqual(run('o03_property_manager_named', WRONG.o03_property_manager_named).reasons, ['actor_role_not_buyer']);
});

test('the verifier has no purchasing-responsibility signal: o04 is held only by an incidental contractor cue', () => {
  const r = run('o04_cleaning_bundled_in_lease', WRONG.o04_cleaning_bundled_in_lease);
  assert.deepEqual(r.reasons, ['contractor_language_in_context']);
});
