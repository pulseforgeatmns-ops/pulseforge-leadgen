'use strict';

/**
 * PEC-116 — Canonical business vertical registry.
 *
 * A client's business vertical is what they sell (commercial cleaning, coaching,
 * legal services, etc.). ICP / target segments live in Client Intelligence and AIM.
 *
 * This module is the single source of truth for tenant onboarding selectors,
 * server validation, and the clients.vertical CHECK constraint.
 */

const { normalizeVertical } = require('./normalize');
const { segmentToSearchKey } = require('../packages/acquisition-mission/MissionNaming');

/**
 * Mission segment keys (AIM / Scout) → CRM prospect vertical (PEC-116 registry).
 * Target segments are not CRM verticals; admission must project before INSERT.
 */
const MISSION_SEGMENT_TO_CRM_VERTICAL = Object.freeze({
  short_term_rental: 'property_management',
  str_manager: 'property_management',
  str: 'property_management',
  property_manager: 'property_management',
  law_firm: 'legal',
  facility_management: 'facility_services',
  auto_repair: 'auto',
});

/** @type {ReadonlyArray<{ value: string, label: string }>} */
const CANONICAL_BUSINESS_VERTICALS = Object.freeze([
  { value: 'accounting', label: 'Accounting' },
  { value: 'architecture_engineering', label: 'Architecture & Engineering' },
  { value: 'auto', label: 'Auto Repair' },
  { value: 'business_coaching', label: 'Business Coaching' },
  { value: 'cleaning', label: 'Cleaning' },
  { value: 'commercial_cleaning', label: 'Commercial Cleaning' },
  { value: 'commercial_hvac', label: 'Commercial HVAC' },
  { value: 'commercial_insurance', label: 'Commercial Insurance' },
  { value: 'commercial_landscaping', label: 'Commercial Landscaping' },
  { value: 'commercial_roofing', label: 'Commercial Roofing' },
  { value: 'dental', label: 'Dental' },
  { value: 'electrical', label: 'Electrical' },
  { value: 'equipment_rental', label: 'Equipment Rental' },
  { value: 'facility_services', label: 'Facility Services' },
  { value: 'fitness', label: 'Fitness' },
  { value: 'freight_brokerage', label: 'Freight Brokerage' },
  { value: 'home_renovation', label: 'Home Renovation' },
  { value: 'home_services', label: 'Home Services' },
  { value: 'hvac', label: 'HVAC' },
  { value: 'janitorial', label: 'Janitorial' },
  { value: 'landscaping', label: 'Landscaping' },
  { value: 'legal', label: 'Legal' },
  { value: 'marketing_automation', label: 'Marketing Automation' },
  { value: 'med_spa', label: 'Med Spa' },
  { value: 'msp_it_services', label: 'IT / Managed Services' },
  { value: 'pest_control', label: 'Pest Control' },
  { value: 'plumbing', label: 'Plumbing' },
  { value: 'private_lending', label: 'Private Lending' },
  { value: 'property_management', label: 'Property Management' },
  { value: 'restaurant', label: 'Restaurant' },
  { value: 'restoration', label: 'Restoration' },
  { value: 'roofing', label: 'Roofing' },
  { value: 'salon', label: 'Salon' },
  { value: 'staffing_recruiting', label: 'Staffing & Recruiting' },
  { value: 'web_design', label: 'Web Design & Development' },
  { value: 'wholesale_distribution', label: 'Wholesale Distribution' },
]);

const CANONICAL_VALUE_SET = new Set(CANONICAL_BUSINESS_VERTICALS.map((v) => v.value));
const LABEL_BY_VALUE = Object.freeze(
  CANONICAL_BUSINESS_VERTICALS.reduce((map, entry) => {
    map[entry.value] = entry.label;
    return map;
  }, {})
);

function listCanonicalBusinessVerticals() {
  return CANONICAL_BUSINESS_VERTICALS.map((entry) => ({ ...entry }));
}

function isCanonicalBusinessVertical(value) {
  const normalized = normalizeVertical(value);
  return Boolean(normalized && CANONICAL_VALUE_SET.has(normalized));
}

function labelForBusinessVertical(value) {
  const normalized = normalizeVertical(value);
  return normalized ? LABEL_BY_VALUE[normalized] || null : null;
}

function unsupportedVerticalMessage(rawValue) {
  const text = String(rawValue == null ? '' : rawValue).trim();
  const label = labelForBusinessVertical(text) || text || 'That selection';
  return `"${label}" is not currently a supported business vertical.`;
}

function assertCanonicalBusinessVertical(rawValue) {
  const normalized = normalizeVertical(rawValue);
  if (!normalized) {
    const err = new Error('Business vertical is required');
    err.code = 'tenant_validation';
    err.status = 400;
    err.missing = ['vertical'];
    throw err;
  }
  if (!CANONICAL_VALUE_SET.has(normalized)) {
    const err = new Error(unsupportedVerticalMessage(rawValue));
    err.code = 'tenant_validation';
    err.status = 400;
    throw err;
  }
  return normalized;
}

function resolveMissionBoundCrmVertical(mission = {}, candidate = {}) {
  const plan = mission.structuredMission || mission.missionPlanDraft || {};
  const candidates = [
    plan.market?.segment,
    plan.market?.label,
    mission.targetSegment,
    candidate.vertical,
  ].filter(Boolean);

  for (const raw of candidates) {
    if (isCanonicalBusinessVertical(raw)) {
      return normalizeVertical(raw);
    }

    const segmentKey = segmentToSearchKey(raw);
    if (segmentKey && MISSION_SEGMENT_TO_CRM_VERTICAL[segmentKey]) {
      return MISSION_SEGMENT_TO_CRM_VERTICAL[segmentKey];
    }
    if (segmentKey && isCanonicalBusinessVertical(segmentKey)) {
      return normalizeVertical(segmentKey);
    }

    const normalized = normalizeVertical(raw);
    if (normalized && MISSION_SEGMENT_TO_CRM_VERTICAL[normalized]) {
      return MISSION_SEGMENT_TO_CRM_VERTICAL[normalized];
    }
    if (normalized && isCanonicalBusinessVertical(normalized)) {
      return normalized;
    }
  }

  return null;
}

function mapVerticalConstraintError(err) {
  if (err && err.code === '23514' && /vertical_canonical_chk/.test(err.constraint || '')) {
    const mapped = new Error('The selected business vertical is not currently supported.');
    mapped.code = 'tenant_validation';
    mapped.status = 400;
    return mapped;
  }
  return err;
}

function sqlInList(values) {
  return values.map((value) => `'${String(value).replace(/'/g, "''")}'`).join(', ');
}

function canonicalVerticalSqlInList() {
  return sqlInList(CANONICAL_BUSINESS_VERTICALS.map((entry) => entry.value));
}

async function ensureCanonicalVerticalConstraint(pool) {
  if (require('./runtimeSchema').managedSchema()) return;
  if (process.env.PF_PREPARED_RUNTIME_SCHEMA === '1') {
    const { requireConstraint } = require('./preparedRuntimeSchema');
    await requireConstraint(pool, 'clients', 'clients_vertical_canonical_chk');
    return;
  }
  const allowedList = canonicalVerticalSqlInList();
  await pool.query(`
    DO $canonical$
    DECLARE
      constraint_definition TEXT;
    BEGIN
      SELECT pg_get_constraintdef(oid)
        INTO constraint_definition
      FROM pg_constraint
      WHERE conname = 'clients_vertical_canonical_chk'
        AND conrelid = 'clients'::regclass;

      IF constraint_definition IS NOT NULL
         AND POSITION('''private_lending''' IN constraint_definition) = 0 THEN
        ALTER TABLE clients DROP CONSTRAINT clients_vertical_canonical_chk;
        constraint_definition := NULL;
      END IF;

      IF constraint_definition IS NULL THEN
        ALTER TABLE clients ADD CONSTRAINT clients_vertical_canonical_chk
          CHECK (vertical IS NULL OR vertical IN (${allowedList}));
      END IF;
    END $canonical$;
  `);
}

async function ensureProspectsCanonicalVerticalConstraint(pool) {
  if (require('./runtimeSchema').managedSchema()) return;
  if (process.env.PF_PREPARED_RUNTIME_SCHEMA === '1') {
    const { requireConstraint } = require('./preparedRuntimeSchema');
    await requireConstraint(pool, 'prospects', 'prospects_vertical_canonical_chk');
    return;
  }
  const allowedList = canonicalVerticalSqlInList();
  await pool.query(`
    DO $canonical$
    DECLARE
      constraint_definition TEXT;
    BEGIN
      SELECT pg_get_constraintdef(oid)
        INTO constraint_definition
      FROM pg_constraint
      WHERE conname = 'prospects_vertical_canonical_chk'
        AND conrelid = 'prospects'::regclass;

      IF constraint_definition IS NOT NULL
         AND POSITION('''private_lending''' IN constraint_definition) = 0 THEN
        ALTER TABLE prospects DROP CONSTRAINT prospects_vertical_canonical_chk;
        constraint_definition := NULL;
      END IF;

      IF constraint_definition IS NULL THEN
        ALTER TABLE prospects ADD CONSTRAINT prospects_vertical_canonical_chk
          CHECK (vertical IS NULL OR vertical IN (${allowedList}));
      END IF;
    END $canonical$;
  `);
}

module.exports = {
  CANONICAL_BUSINESS_VERTICALS,
  MISSION_SEGMENT_TO_CRM_VERTICAL,
  listCanonicalBusinessVerticals,
  isCanonicalBusinessVertical,
  labelForBusinessVertical,
  unsupportedVerticalMessage,
  assertCanonicalBusinessVertical,
  resolveMissionBoundCrmVertical,
  mapVerticalConstraintError,
  ensureCanonicalVerticalConstraint,
  ensureProspectsCanonicalVerticalConstraint,
};
