'use strict';

/**
 * Build a tenant-scoped entity catalog for deterministic resolution.
 * Pure mapper over already-loaded rows (injectable for tests).
 *
 * Production loader uses the canonical deployed schema only.
 * Acquisition attribution for walkthrough leads is read from
 * agent_actions (Gate 006/007 / SPEC-255 path), not prospect mirrors.
 */

const { ENTITY_TYPE, ERROR } = require('./types');
const { buildCandidate, uniqueCandidates } = require('./EntityResolution');
const { deriveCurrentLifecycle } = require('./LifecyclePlan');

/** Core sources: failure must not degrade to an empty catalog / NOT_FOUND. */
const CORE_CATALOG_SOURCES = Object.freeze(['prospects']);

/**
 * Auxiliary sources: may degrade with an explicit degradedSources entry.
 * Designed and covered by schema-compat tests.
 */
const AUXILIARY_CATALOG_SOURCES = Object.freeze([
  'companies',
  'opportunities',
  'walkthroughs',
  'jobs',
  'customers',
]);

/**
 * Prospects SELECT — columns that exist on the deployed production schema.
 * Do NOT select location/city/acquisition_source/acquisition_metadata:
 * those are not reliable production prospect columns (see SPEC-OUTCOME-001 fix).
 */
const PROSPECTS_CATALOG_SQL = `
SELECT id, first_name, last_name, email, phone, company_id, source, status,
       notes, setter_status, service_area_match, created_at, updated_at
  FROM prospects
 WHERE client_id = $1
 ORDER BY updated_at DESC NULLS LAST, created_at DESC
 LIMIT $2`;

const COMPANIES_CATALOG_SQL = `
SELECT id, name, location
  FROM companies
 WHERE client_id = $1
 LIMIT $2`;

const OPPORTUNITIES_CATALOG_SQL = `
SELECT id, prospect_id, company_id, service_type, stage, source,
       lead_source_detail, attribution_status, attribution_metadata,
       estimated_value_cents
  FROM opportunities
 WHERE client_id = $1
 ORDER BY updated_at DESC
 LIMIT $2`;

const WALKTHROUGHS_CATALOG_SQL = `
SELECT id, payload, created_at
  FROM agent_actions
 WHERE client_id = $1
   AND action_type = 'walkthrough_request'
 ORDER BY created_at DESC
 LIMIT $2`;

const JOBS_CATALOG_SQL = `
SELECT id, opportunity_id, customer_id, service_type, service_address, status,
       quoted_amount_cents, final_amount_cents
  FROM revenue_jobs
 WHERE client_id = $1
 ORDER BY updated_at DESC
 LIMIT $2`;

const CUSTOMERS_CATALOG_SQL = `
SELECT id, display_name, source_prospect_id, company_id, status
  FROM customers
 WHERE client_id = $1
 LIMIT $2`;

function asText(value) {
  return value == null ? '' : String(value).trim();
}

function catalogLoadError(source, cause) {
  const message = cause && cause.message
    ? String(cause.message)
    : 'unknown catalog load failure';
  const err = new Error(`Entity catalog load failed (${source}): ${message}`);
  err.code = ERROR.CATALOG_LOAD_FAILED;
  err.status = 503;
  err.source = source;
  err.cause = cause || null;
  return err;
}

function isCatalogLoadError(err) {
  return Boolean(err && err.code === ERROR.CATALOG_LOAD_FAILED);
}

function prospectLabel(row, walkthroughEvidence = null) {
  const name = [row.first_name, row.last_name].filter(Boolean).join(' ').trim();
  return name
    || asText(row.email)
    || asText(walkthroughEvidence?.companyName)
    || asText(row.company_name)
    || asText(row.id);
}

/**
 * Index walkthrough agent_actions by payload.prospect_id.
 * Rows are assumed newest-first; first entry wins (most recent evidence).
 * Canonical Gate 006/007 attribution lives on payload.attribution.
 */
function walkthroughEvidenceByProspectId(walkthroughs) {
  const map = new Map();
  for (const row of walkthroughs || []) {
    const payload = row.payload || {};
    const prospectId = asText(payload.prospect_id);
    if (!prospectId || map.has(prospectId)) continue;
    const attribution = payload.attribution || null;
    const contact = payload.contact || {};
    map.set(prospectId, {
      walkthroughActionId: row.id,
      attribution,
      location: asText(contact.city)
        || asText(payload.service_location)
        || asText(payload.city)
        || asText(payload.location)
        || asText(attribution?.raw?.service_location)
        || null,
      leadSource: asText(attribution?.normalized?.lead_source) || null,
      companyName: asText(contact.business_name)
        || asText(payload.business_name)
        || asText(payload.company_name)
        || null,
    });
  }
  return map;
}

function attributionFromWalkthroughOrRow(row, walkthroughEvidence) {
  const fromWalkthrough = walkthroughEvidence?.attribution || null;
  const fromMirror = row.acquisition_metadata?.attribution || null;
  const attribution = fromWalkthrough || fromMirror || null;
  if (attribution) {
    return {
      leadSource: attribution.normalized?.lead_source
        || walkthroughEvidence?.leadSource
        || row.acquisition_source
        || row.source
        || null,
      attributionStatus: attribution.normalized?.attribution_status || null,
      metadata: attribution,
    };
  }
  if (row.acquisition_source) {
    return {
      leadSource: row.acquisition_source,
      attributionStatus: null,
      metadata: null,
    };
  }
  return null;
}

function buildEntityCatalog({
  tenantId,
  prospects = [],
  companies = [],
  opportunities = [],
  walkthroughs = [],
  jobs = [],
  customers = [],
  degradedSources = [],
} = {}) {
  const entities = [];
  const walkthroughByProspect = walkthroughEvidenceByProspectId(walkthroughs);

  for (const row of prospects) {
    const walkthroughEvidence = walkthroughByProspect.get(asText(row.id)) || null;
    const attribution = attributionFromWalkthroughOrRow(row, walkthroughEvidence);
    const location = walkthroughEvidence?.location
      || row.location
      || row.city
      || row.service_area_match
      || attribution?.metadata?.raw?.service_location
      || null;
    const source = attribution?.leadSource
      || walkthroughEvidence?.leadSource
      || row.acquisition_source
      || row.source
      || null;

    entities.push(buildCandidate({
      entityType: ENTITY_TYPE.PROSPECT,
      entityId: row.id,
      label: prospectLabel(row, walkthroughEvidence),
      prospectId: row.id,
      companyId: row.company_id || null,
      walkthroughActionId: walkthroughEvidence?.walkthroughActionId || null,
      location,
      source,
      attribution,
      currentLifecycle: deriveCurrentLifecycle({
        hasProspect: true,
        opportunityStage: row._opportunity_stage || null,
        jobStatus: row._job_status || null,
        qualificationStatus: row._qualification_status || null,
      }),
      evidence: [
        { field: 'name', value: prospectLabel(row, walkthroughEvidence) },
        row.email ? { field: 'email', value: row.email } : null,
        location ? { field: 'location', value: location } : null,
        source ? { field: 'source', value: source } : null,
      ].filter(Boolean),
    }));
  }

  for (const row of companies) {
    entities.push(buildCandidate({
      entityType: ENTITY_TYPE.COMPANY,
      entityId: row.id,
      label: row.name || row.id,
      companyId: row.id,
      location: row.location || row.city || null,
      source: null,
      evidence: [
        { field: 'name', value: row.name },
        row.location ? { field: 'location', value: row.location } : null,
      ].filter(Boolean),
    }));
  }

  for (const row of opportunities) {
    entities.push(buildCandidate({
      entityType: ENTITY_TYPE.OPPORTUNITY,
      entityId: row.id,
      label: row.service_type || row.id,
      opportunityId: row.id,
      prospectId: row.prospect_id || null,
      companyId: row.company_id || null,
      source: row.source || null,
      attribution: row.attribution_metadata
        ? {
          leadSource: row.attribution_metadata.normalized?.lead_source || row.source,
          attributionStatus: row.attribution_status,
          metadata: row.attribution_metadata,
        }
        : { leadSource: row.source, attributionStatus: row.attribution_status, metadata: null },
      currentLifecycle: deriveCurrentLifecycle({
        hasProspect: Boolean(row.prospect_id),
        opportunityStage: row.stage,
      }),
      evidence: [
        { field: 'service_type', value: row.service_type },
        row.lead_source_detail ? { field: 'detail', value: row.lead_source_detail } : null,
      ].filter(Boolean),
    }));
  }

  for (const row of walkthroughs) {
    const payload = row.payload || {};
    const attribution = payload.attribution || null;
    const location = payload.service_location
      || payload.city
      || payload.location
      || payload.contact?.city
      || attribution?.raw?.service_location
      || null;
    const label = payload.business_name
      || payload.company_name
      || payload.contact?.business_name
      || [payload.first_name, payload.last_name].filter(Boolean).join(' ')
      || [payload.contact?.name].filter(Boolean).join(' ')
      || location
      || row.id;
    entities.push(buildCandidate({
      entityType: ENTITY_TYPE.WALKTHROUGH_REQUEST,
      entityId: row.id,
      label,
      walkthroughActionId: row.id,
      prospectId: payload.prospect_id || null,
      location,
      source: attribution?.normalized?.lead_source || null,
      attribution: attribution
        ? {
          leadSource: attribution.normalized?.lead_source || null,
          attributionStatus: attribution.normalized?.attribution_status || null,
          metadata: attribution,
        }
        : null,
      evidence: [
        { field: 'label', value: label },
        location ? { field: 'location', value: location } : null,
        (payload.email || payload.contact?.email)
          ? { field: 'email', value: payload.email || payload.contact.email }
          : null,
      ].filter(Boolean),
    }));
  }

  for (const row of jobs) {
    entities.push(buildCandidate({
      entityType: ENTITY_TYPE.JOB,
      entityId: row.id,
      label: row.service_type || row.service_address || row.id,
      jobId: row.id,
      opportunityId: row.opportunity_id || null,
      location: row.service_address || null,
      currentLifecycle: deriveCurrentLifecycle({
        hasProspect: true,
        jobStatus: row.status,
        opportunityStage: row._opportunity_stage || null,
      }),
      evidence: [
        row.service_address ? { field: 'address', value: row.service_address } : null,
      ].filter(Boolean),
    }));
  }

  for (const row of customers) {
    entities.push(buildCandidate({
      entityType: ENTITY_TYPE.CUSTOMER,
      entityId: row.id,
      label: row.display_name || row.id,
      prospectId: row.source_prospect_id || null,
      companyId: row.company_id || null,
      evidence: [{ field: 'display_name', value: row.display_name }],
    }));
  }

  return {
    tenantId: Number(tenantId),
    entities: uniqueCandidates(entities),
    degradedSources: [...(degradedSources || [])],
  };
}

async function queryRequired(pool, source, sql, params) {
  try {
    return await pool.query(sql, params);
  } catch (err) {
    throw catalogLoadError(source, err);
  }
}

async function queryOptional(pool, source, sql, params, degradedSources) {
  try {
    return await pool.query(sql, params);
  } catch (err) {
    degradedSources.push({
      source,
      reason: 'query_failed',
      message: asText(err && err.message) || 'query failed',
    });
    return { rows: [] };
  }
}

/**
 * Default SQL loader for production. Injectable pool.
 * Prospects are core: schema/programming failures throw CATALOG_LOAD_FAILED.
 * Auxiliary sources degrade with an explicit degradedSources entry only.
 */
async function loadEntityCatalogFromDb(pool, tenantId, { limit = 500 } = {}) {
  const clientId = Number(tenantId);
  if (!Number.isInteger(clientId) || clientId <= 0) {
    throw catalogLoadError('tenant', new Error('Valid tenantId is required'));
  }
  if (!pool || typeof pool.query !== 'function') {
    throw catalogLoadError('pool', new Error('Database pool is unavailable'));
  }

  const bound = Math.max(1, Math.min(Number(limit) || 500, 5000));
  const degradedSources = [];

  // Core: never swallow into [].
  const prospects = await queryRequired(pool, 'prospects', PROSPECTS_CATALOG_SQL, [clientId, bound]);

  const [companies, opportunities, walkthroughs, jobs, customers] = await Promise.all([
    queryOptional(pool, 'companies', COMPANIES_CATALOG_SQL, [clientId, bound], degradedSources),
    queryOptional(pool, 'opportunities', OPPORTUNITIES_CATALOG_SQL, [clientId, bound], degradedSources),
    queryOptional(pool, 'walkthroughs', WALKTHROUGHS_CATALOG_SQL, [clientId, bound], degradedSources),
    queryOptional(pool, 'jobs', JOBS_CATALOG_SQL, [clientId, bound], degradedSources),
    queryOptional(pool, 'customers', CUSTOMERS_CATALOG_SQL, [clientId, bound], degradedSources),
  ]);

  return buildEntityCatalog({
    tenantId: clientId,
    prospects: prospects.rows || [],
    companies: companies.rows || [],
    opportunities: opportunities.rows || [],
    walkthroughs: walkthroughs.rows || [],
    jobs: jobs.rows || [],
    customers: customers.rows || [],
    degradedSources,
  });
}

module.exports = {
  buildEntityCatalog,
  loadEntityCatalogFromDb,
  catalogLoadError,
  isCatalogLoadError,
  walkthroughEvidenceByProspectId,
  CORE_CATALOG_SOURCES,
  AUXILIARY_CATALOG_SOURCES,
  PROSPECTS_CATALOG_SQL,
  COMPANIES_CATALOG_SQL,
  OPPORTUNITIES_CATALOG_SQL,
  WALKTHROUGHS_CATALOG_SQL,
  JOBS_CATALOG_SQL,
  CUSTOMERS_CATALOG_SQL,
};
