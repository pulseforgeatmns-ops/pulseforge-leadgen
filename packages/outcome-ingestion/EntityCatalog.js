'use strict';

/**
 * Build a tenant-scoped entity catalog for deterministic resolution.
 * Pure mapper over already-loaded rows (injectable for tests).
 *
 * Production prospect SELECT must match the live prospects schema
 * (source / service_area_match — not location/city/acquisition_* columns).
 * Gate 006/007 attribution + service location come from walkthrough
 * agent_actions.payload (authoritative), not invented prospect columns.
 */

const { ENTITY_TYPE, ERROR } = require('./types');
const { buildCandidate, uniqueCandidates } = require('./EntityResolution');
const { deriveCurrentLifecycle } = require('./LifecyclePlan');

function asText(value) {
  return value == null ? '' : String(value).trim();
}

function prospectLabel(row) {
  const name = [row.first_name, row.last_name].filter(Boolean).join(' ').trim();
  return name || asText(row.email) || asText(row.company_name) || asText(row.id);
}

function walkthroughProspectId(row) {
  const payload = row?.payload || {};
  return asText(payload.prospect_id)
    || asText(payload.identity?.prospectId)
    || asText(payload.identity?.prospect_id)
    || '';
}

function walkthroughServiceLocation(payload = {}, attribution = null) {
  return asText(payload.contact?.city)
    || asText(payload.service_location)
    || asText(payload.city)
    || asText(payload.location)
    || asText(attribution?.raw?.service_location)
    || asText(attribution?.raw?.city)
    || '';
}

/**
 * Attach Gate 006/007 walkthrough attribution + service location onto
 * production-shaped prospect rows without inventing DB columns.
 * Walkthroughs are expected newest-first; first hit wins.
 */
function enrichProspectsFromWalkthroughs(prospects, walkthroughs) {
  const byProspect = new Map();
  for (const wt of walkthroughs || []) {
    const pid = walkthroughProspectId(wt);
    if (!pid || byProspect.has(pid)) continue;
    byProspect.set(pid, wt);
  }

  return (prospects || []).map((row) => {
    const wt = byProspect.get(asText(row.id));
    const payload = wt?.payload || {};
    const attribution = payload.attribution || null;
    const fromWalkthrough = walkthroughServiceLocation(payload, attribution);
    return {
      ...row,
      _walkthrough_attribution: attribution,
      _walkthrough_action_id: wt?.id || null,
      _service_location: fromWalkthrough
        || asText(row.service_area_match)
        || null,
    };
  });
}

function prospectSource(row, attribution) {
  return asText(attribution?.normalized?.lead_source)
    || asText(row.acquisition_source)
    || asText(row.source)
    || '';
}

function prospectLocation(row, attribution) {
  return asText(row._service_location)
    || asText(row.service_area_match)
    || asText(row.location)
    || asText(row.city)
    || asText(attribution?.raw?.service_location)
    || '';
}

function buildEntityCatalog({
  tenantId,
  prospects = [],
  companies = [],
  opportunities = [],
  walkthroughs = [],
  jobs = [],
  customers = [],
} = {}) {
  const entities = [];
  const enrichedProspects = enrichProspectsFromWalkthroughs(prospects, walkthroughs);

  for (const row of enrichedProspects) {
    const attribution = row._walkthrough_attribution
      || row.acquisition_metadata?.attribution
      || null;
    const location = prospectLocation(row, attribution) || null;
    const source = prospectSource(row, attribution) || null;
    entities.push(buildCandidate({
      entityType: ENTITY_TYPE.PROSPECT,
      entityId: row.id,
      label: prospectLabel(row),
      prospectId: row.id,
      companyId: row.company_id || null,
      walkthroughActionId: row._walkthrough_action_id || null,
      location,
      source,
      attribution: attribution
        ? {
          leadSource: attribution.normalized?.lead_source || source,
          attributionStatus: attribution.normalized?.attribution_status || null,
          metadata: attribution,
        }
        : (source
          ? { leadSource: source, attributionStatus: null, metadata: null }
          : null),
      currentLifecycle: deriveCurrentLifecycle({
        hasProspect: true,
        opportunityStage: row._opportunity_stage || null,
        jobStatus: row._job_status || null,
        qualificationStatus: row._qualification_status || null,
      }),
      evidence: [
        { field: 'name', value: prospectLabel(row) },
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
    const location = walkthroughServiceLocation(payload, attribution) || null;
    const label = payload.business_name
      || payload.company_name
      || payload.contact?.business_name
      || [payload.first_name, payload.last_name].filter(Boolean).join(' ')
      || asText(payload.contact?.name)
      || location
      || row.id;
    entities.push(buildCandidate({
      entityType: ENTITY_TYPE.WALKTHROUGH_REQUEST,
      entityId: row.id,
      label,
      walkthroughActionId: row.id,
      prospectId: walkthroughProspectId(row) || null,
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
  };
}

function catalogLoadError(source, err) {
  const message = asText(err?.message) || 'unknown error';
  const error = new Error(`Entity catalog load failed (${source}): ${message}`);
  error.code = ERROR.CATALOG_LOAD_FAILED;
  error.source = source;
  error.cause = err;
  error.status = 503;
  // Distinguish schema/programming failures from empty result sets.
  error.detail = {
    source,
    sqlState: err?.code || null,
    severity: err?.severity || null,
  };
  return error;
}

async function queryCatalogSource(pool, source, sql, params) {
  try {
    return await pool.query(sql, params);
  } catch (err) {
    throw catalogLoadError(source, err);
  }
}

/**
 * Default SQL loader for production. Injectable pool.
 *
 * Core prospects SELECT uses only columns present on the live production
 * schema. Attribution / click identifiers / service location are joined from
 * walkthrough agent_actions (Gate 006/007 canonical path). Schema or
 * programming errors fail closed — they never become an empty catalog.
 */
async function loadEntityCatalogFromDb(pool, tenantId, { limit = 500 } = {}) {
  const clientId = Number(tenantId);
  if (!Number.isInteger(clientId) || clientId <= 0) {
    throw catalogLoadError('tenant', new Error('Valid tenantId is required'));
  }

  const [prospects, companies, opportunities, walkthroughs, jobs, customers] = await Promise.all([
    queryCatalogSource(
      pool,
      'prospects',
      `SELECT id, first_name, last_name, email, company_id, source,
              service_area_match, setter_status, status,
              created_at, updated_at
         FROM prospects
        WHERE client_id = $1
        ORDER BY updated_at DESC NULLS LAST, created_at DESC
        LIMIT $2`,
      [clientId, limit]
    ),
    queryCatalogSource(
      pool,
      'companies',
      // companies.location exists (SPEC-249); companies.city does not.
      `SELECT id, name, location FROM companies WHERE client_id = $1 LIMIT $2`,
      [clientId, limit]
    ),
    queryCatalogSource(
      pool,
      'opportunities',
      `SELECT id, prospect_id, company_id, service_type, stage, source,
              lead_source_detail, attribution_status, attribution_metadata,
              estimated_value_cents
         FROM opportunities
        WHERE client_id = $1
        ORDER BY updated_at DESC
        LIMIT $2`,
      [clientId, limit]
    ),
    queryCatalogSource(
      pool,
      'walkthroughs',
      `SELECT id, payload, created_at
         FROM agent_actions
        WHERE client_id = $1
          AND action_type = 'walkthrough_request'
        ORDER BY created_at DESC
        LIMIT $2`,
      [clientId, limit]
    ),
    queryCatalogSource(
      pool,
      'revenue_jobs',
      `SELECT id, opportunity_id, customer_id, service_type, service_address, status,
              quoted_amount_cents, final_amount_cents
         FROM revenue_jobs
        WHERE client_id = $1
        ORDER BY updated_at DESC
        LIMIT $2`,
      [clientId, limit]
    ),
    queryCatalogSource(
      pool,
      'customers',
      `SELECT id, display_name, source_prospect_id, company_id, status
         FROM customers
        WHERE client_id = $1
        LIMIT $2`,
      [clientId, limit]
    ),
  ]);

  return buildEntityCatalog({
    tenantId: clientId,
    prospects: prospects.rows || [],
    companies: companies.rows || [],
    opportunities: opportunities.rows || [],
    walkthroughs: walkthroughs.rows || [],
    jobs: jobs.rows || [],
    customers: customers.rows || [],
  });
}

module.exports = {
  buildEntityCatalog,
  loadEntityCatalogFromDb,
  enrichProspectsFromWalkthroughs,
  catalogLoadError,
};
