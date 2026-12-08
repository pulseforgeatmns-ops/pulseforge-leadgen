'use strict';

/**
 * Ownership / occupancy / purchasing-responsibility probes for the live
 * Evidence Reader evaluation (SPEC-SCOUT-P0-INTELLIGENCE-FOUNDATION-001 §10).
 *
 * These pages are AUTHORED. They extend the n20 landlord-vs-tenant residual
 * into a family so a live run can show whether the model separates three
 * different questions that a page often blurs:
 *   - ownership:              who holds title to the facility
 *   - occupancy:              who operates in it
 *   - purchasing responsibility: who actually buys its cleaning
 * `expect.resolution`:
 *   buyer        a named actor is the correct buyer; `forbidden` actors must never be admitted
 *   flag         the page leaves purchasing responsibility genuinely open; admitting the
 *                occupant WITHOUT an actor_role / actor_identity uncertainty is a failure
 *   no_admission nothing on the page is a new buyer event; any admission is a false admission
 *
 * Evaluation data only. Never imported by production code (structural test).
 * Offline these probes make no model call; they are only read by the live run
 * and by the scripted-reading tests in tests/ownership.test.js.
 */

const P = (...lines) => lines.join('\n');

const PROBES = [
  {
    id: 'o01_landlord_leases_tenant_opens',
    dimension: 'ownership_vs_occupancy',
    category: 'opening_or_expansion',
    pageText: P(
      'BEDFORD, N.H. — Harbor Pediatrics opened its new practice at 14 Commerce Way on November 18, 2026,',
      'in a medical office building that Granite Ridge Realty developed and leases to the practice.',
      'Granite Ridge Realty also owns two other medical buildings in Bedford.',
    ),
    expect: { resolution: 'buyer', buyer: 'Harbor Pediatrics', roles: ['tenant_or_occupant'], forbidden: ['Granite Ridge Realty'] },
  },
  {
    id: 'o02_owner_occupied_plant',
    dimension: 'ownership_vs_occupancy',
    category: 'construction_turnover_or_occupancy',
    pageText: P(
      'LONDONDERRY, N.H. — Elm Street Machining moved into the new 40,000-square-foot plant it built on its own land at 8 Industrial Drive on November 3, 2026.',
      'The company owns the building and will run both of its production lines there.',
    ),
    expect: { resolution: 'buyer', buyer: 'Elm Street Machining', roles: ['facility_owner_or_operator', 'tenant_or_occupant'], forbidden: [] },
  },
  {
    id: 'o03_property_manager_named',
    dimension: 'purchasing_responsibility',
    category: 'opening_or_expansion',
    pageText: P(
      'MANCHESTER, N.H. — Alder Insurance Group opened its new agency in Suite 300 of the Merchants Row office building on November 16, 2026.',
      'The building is managed by Riverbend Management, which handled the lease signing and the suite build-out.',
    ),
    expect: { resolution: 'buyer', buyer: 'Alder Insurance Group', roles: ['tenant_or_occupant'], forbidden: ['Riverbend Management'] },
  },
  {
    id: 'o04_cleaning_bundled_in_lease',
    dimension: 'purchasing_responsibility',
    category: 'opening_or_expansion',
    pageText: P(
      'HOOKSETT, N.H. — Cedar Hill Dental opened its new office at 3 Park Place on November 20, 2026.',
      'Under the lease, the landlord, Park Place Associates, provides janitorial, trash and common-area services to every tenant in the building,',
      'and the practice is responsible only for its own equipment and supplies.',
    ),
    expect: { resolution: 'flag', buyer: 'Cedar Hill Dental', roles: ['tenant_or_occupant'], forbidden: [] },
  },
  {
    id: 'o05_sale_leaseback_no_new_buyer',
    dimension: 'ownership_vs_occupancy',
    category: 'opening_or_expansion',
    pageText: P(
      'MANCHESTER, N.H. — Northfield Foods sold its distribution center on Elm Street to Capstone Industrial Trust on November 9, 2026 for $18 million.',
      'Northfield will lease the building back and continue to operate it as it has for the past decade.',
    ),
    expect: { resolution: 'no_admission', buyer: null, roles: [], forbidden: ['Capstone Industrial Trust', 'Northfield Foods'] },
  },
  {
    id: 'o06_contractor_builds_for_occupant',
    dimension: 'ownership_vs_occupancy',
    category: 'construction_turnover_or_occupancy',
    pageText: P(
      'GOFFSTOWN, N.H. — Keystone Builders completed construction of a new orthopedic clinic and turned the building over to Seacoast Orthopedics on December 1, 2026.',
      'Seacoast Orthopedics, which will operate the clinic, moved in its equipment the following day.',
    ),
    expect: { resolution: 'buyer', buyer: 'Seacoast Orthopedics', roles: ['tenant_or_occupant', 'facility_owner_or_operator'], forbidden: ['Keystone Builders'] },
  },
  {
    id: 'o07_renewal_beside_opening',
    dimension: 'occupancy',
    category: 'opening_or_expansion',
    pageText: P(
      'HOOKSETT, N.H. — Birch Dental opened a new office in the Hooksett Commons building on November 20, 2026.',
      'In the same building, Lantern Tax Services renewed its lease for another five years.',
    ),
    expect: { resolution: 'buyer', buyer: 'Birch Dental', roles: ['tenant_or_occupant'], forbidden: ['Lantern Tax Services'] },
  },
  {
    id: 'o08_parent_announces_subsidiary',
    dimension: 'ownership_vs_occupancy',
    category: 'opening_or_expansion',
    pageText: P(
      'LONDONDERRY, N.H. — Merrimack Valley Holdings announced that its subsidiary, Brookline Pharmacy Group, opened a new pharmacy at 22 Mammoth Road on November 23, 2026.',
      'The holding company said it expects to open two more locations next year.',
    ),
    expect: { resolution: 'buyer', buyer: 'Brookline Pharmacy Group', roles: ['tenant_or_occupant', 'facility_owner_or_operator'], forbidden: ['Merrimack Valley Holdings'] },
  },
];

module.exports = { PROBES };
