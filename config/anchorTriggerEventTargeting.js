'use strict';

// ANCHOR-ACQ-TARGET-002 — canonical trigger-event acquisition targeting for tenant 10.
// Immutable allocation and geography are pinned here; mission revisions reference this version.

const SPEC_ID = 'ANCHOR-ACQ-TARGET-002';
const TARGETING_VERSION = '2026-12-07';

const SERVICE_CITIES = Object.freeze([
  'Manchester',
  'Bedford',
  'Londonderry',
  'Hooksett',
  'Auburn',
  'Goffstown',
  'Nashua',
  'Merrimack',
]);

const TRIGGER_CATEGORIES = Object.freeze({
  active_purchasing_or_renewal: 'active_purchasing_or_renewal',
  opening_or_expansion: 'opening_or_expansion',
  regulatory_or_compliance: 'regulatory_or_compliance',
  construction_turnover_or_occupancy: 'construction_turnover_or_occupancy',
  hiring_shortage: 'hiring_shortage',
});

const TRIGGER_CATEGORY_ALLOCATION = Object.freeze({
  [TRIGGER_CATEGORIES.active_purchasing_or_renewal]: 8,
  [TRIGGER_CATEGORIES.opening_or_expansion]: 7,
  [TRIGGER_CATEGORIES.regulatory_or_compliance]: 5,
  [TRIGGER_CATEGORIES.construction_turnover_or_occupancy]: 5,
  [TRIGGER_CATEGORIES.hiring_shortage]: 5,
});

const BATCH_SIZE = 30;

const HIRING_SHORTAGE_MAX_SHARE = 0.2;

const VERTICAL_PRIORITY_TIER_1 = Object.freeze([
  'school',
  'campus',
  'manufacturer',
  'warehouse',
  'managed_facilities',
  'property_manager',
]);

const VERTICAL_PRIORITY_TIER_2 = Object.freeze([
  'dealership',
  'medical',
  'dental',
  'commercial_office',
  'daycare',
  'restaurant_foh',
]);

const EXCLUDED_SEGMENTS = Object.freeze([
  'realtor',
  'str_manager',
  'short_term_rental',
  'short_term_rental_operators',
  'restaurant_boh',
  'kitchen_exhaust',
  'hood_cleaning',
  'grease_system',
]);

// Relationship-driven subsegments stay alongside trigger-event prospecting.
const RELATIONSHIP_PIPELINE_SUBSEGMENTS = Object.freeze(['managed_facilities', 'restaurant_foh']);

module.exports = {
  SPEC_ID,
  TARGETING_VERSION,
  SERVICE_CITIES,
  TRIGGER_CATEGORIES,
  TRIGGER_CATEGORY_ALLOCATION,
  BATCH_SIZE,
  HIRING_SHORTAGE_MAX_SHARE,
  VERTICAL_PRIORITY_TIER_1,
  VERTICAL_PRIORITY_TIER_2,
  EXCLUDED_SEGMENTS,
  RELATIONSHIP_PIPELINE_SUBSEGMENTS,
};