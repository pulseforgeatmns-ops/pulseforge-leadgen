'use strict';

/**
 * Build a tenant-scoped entity catalog for deterministic resolution.
 * Pure mapper over already-loaded rows (injectable for tests).
 */

const { ENTITY_TYPE } = require('./types');
const { buildCandidate, uniqueCandidates } = require('./EntityResolution');
const { deriveCurrentLifecycle } = require('./LifecyclePlan');

function asText(value) {
  return value == null ? '' : String(value).trim();
}

function prospectLabel(row) {
  const name = [row.first_name, row.last_name].filter(Boolean).join(' ').trim();
  return name || asText(row.email) || asText(row.company_name) || asText(row.id);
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

  for (const row of prospects) {
    const attribution = row.acquisition_metadata?.attribution || null;
    entities.push(buildCandidate({
      entityType: ENTITY_TYPE.PROSPECT,
      entityId: row.id,
      label: prospectLabel(row),
      prospectId: row.id,
      companyId: row.company_id || null,
      location: row.location || row.city || row.service_area || attribution?.raw?.service_location || null,
      source: row.acquisition_source || attribution?.normalized?.lead_source || null,
      attribution: attribution
        ? {
          leadSource: attribution.normalized?.lead_source || row.acquisition_source || null,
          attributionStatus: attribution.normalized?.attribution_status || null,
          metadata: attribution,
        }
        : (row.acquisition_source
          ? { leadSource: row.acquisition_source, attributionStatus: null, metadata: null }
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
        row.location || row.city ? { field: 'location', value: row.location || row.city } : null,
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
      || attribution?.raw?.service_location
      || null;
    const label = payload.business_name
      || payload.company_name
      || [payload.first_name, payload.last_name].filter(Boolean).join(' ')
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
        payload.email ? { field: 'email', value: payload.email } : null,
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

/**
 * Default SQL loader for production. Injectable pool.
 */
async function loadEntityCatalogFromDb(pool, tenantId, { limit = 500 } = {}) {
  const clientId = Number(tenantId);
  const [prospects, companies, opportunities, walkthroughs, jobs, customers] = await Promise.all([
    pool.query(
      `SELECT id, first_name, last_name, email, company_id, location, city,
              acquisition_source, acquisition_metadata, setter_status
         FROM prospects
        WHERE client_id = $1
        ORDER BY updated_at DESC NULLS LAST, created_at DESC
        LIMIT $2`,
      [clientId, limit]
    ).catch(() => ({ rows: [] })),
    pool.query(
      `SELECT id, name, location, city FROM companies WHERE client_id = $1 LIMIT $2`,
      [clientId, limit]
    ).catch(() => ({ rows: [] })),
    pool.query(
      `SELECT id, prospect_id, company_id, service_type, stage, source,
              lead_source_detail, attribution_status, attribution_metadata,
              estimated_value_cents
         FROM opportunities
        WHERE client_id = $1
        ORDER BY updated_at DESC
        LIMIT $2`,
      [clientId, limit]
    ).catch(() => ({ rows: [] })),
    pool.query(
      `SELECT id, payload, created_at
         FROM agent_actions
        WHERE client_id = $1
          AND action_type = 'walkthrough_request'
        ORDER BY created_at DESC
        LIMIT $2`,
      [clientId, limit]
    ).catch(() => ({ rows: [] })),
    pool.query(
      `SELECT id, opportunity_id, customer_id, service_type, service_address, status,
              quoted_amount_cents, final_amount_cents
         FROM revenue_jobs
        WHERE client_id = $1
        ORDER BY updated_at DESC
        LIMIT $2`,
      [clientId, limit]
    ).catch(() => ({ rows: [] })),
    pool.query(
      `SELECT id, display_name, source_prospect_id, company_id, status
         FROM customers
        WHERE client_id = $1
        LIMIT $2`,
      [clientId, limit]
    ).catch(() => ({ rows: [] })),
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
};
