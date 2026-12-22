'use strict';

/** Read-only Command Deck projection of existing tenant-owned records. */
const { listProspectIdentitiesForProjection } = require('./prospectWorkspace');
const { listObjectivesForProjection } = require('./operatorObjectives');
const { listMissionRowsForProjection } = require('./acquisitionMission');
const { buildLivingWorkspaceOutcomeObjects } = require('../packages/outcome-ingestion/LivingWorkspaceContract');
const { deriveCanonicalStage } = require('./lifecycleService');
const { assertAuthorizedClientSwitch } = require('../utils/tenantAuthorization');

const ROLES = new Set(['admin', 'manager', 'viewer', 'client']);
const INTERNAL = new Set(['admin', 'manager']);

function forbidden(message) {
  const error = new Error(message);
  error.status = 403;
  error.code = 'living_workspace_forbidden';
  return error;
}

function positiveId(value) {
  if (!/^[1-9]\d*$/.test(String(value ?? ''))) return null;
  const id = Number(value);
  return Number.isSafeInteger(id) ? id : null;
}

// This view accepts only SELECTs even if a source helper changes later.
function readOnlyPool(pool) {
  return Object.freeze({
    query(sql, params) {
      if (!/^\s*SELECT\b/i.test(String(sql))) throw new Error('living_workspace_write_denied');
      return pool.query(sql, params);
    },
  });
}

async function resolveProjectionTenant(req, pool) {
  const user = req.authenticatedUser || req.session?.user || req.user;
  const role = user?.role;
  if (!ROLES.has(role) || user?.active === false || req.impersonation?.active) {
    throw forbidden('Role cannot read this projection');
  }
  const requested = req.query?.client_id == null || req.query.client_id === ''
    ? null : positiveId(req.query.client_id);
  if (req.query?.client_id != null && req.query.client_id !== '' && requested == null) {
    throw forbidden('Invalid tenant selection');
  }
  const assigned = positiveId(user.client_id);
  const selected = positiveId(req.session?.active_client_id);
  const tenantId = role === 'client' ? assigned : (requested || selected || assigned || 1);
  if (!tenantId || (role === 'client' && requested && requested !== assigned)
    || (role === 'viewer' && requested && requested !== (selected || assigned || 1))) {
    throw forbidden('Tenant selection not authorized');
  }
  if (!assertAuthorizedClientSwitch(user, tenantId).ok) throw forbidden('Tenant selection not authorized');
  const result = await pool.query(`SELECT id FROM clients WHERE id = $1 AND active = true
    ${role === 'client' ? '' : 'AND COALESCE(operator_switchable, true) = true'} LIMIT 1`, [tenantId]);
  if (!result.rows.length) throw forbidden('Tenant is unavailable');
  return { tenantId: String(tenantId), clientId: tenantId, role };
}

function identity(tenantId, type, sourceId) {
  return `${tenantId}:${type}:${String(sourceId)}`;
}

function object(tenantId, type, sourceSystem, row, state, extras = {}) {
  const sourceId = String(row.id);
  return {
    id: identity(tenantId, type, sourceId),
    type,
    tenantId,
    source: { system: sourceSystem, recordId: sourceId, provenance: 'stored_record' },
    state: state || null,
    lifecycle: { status: state || null, stage: extras.stage || null },
    related: extras.related || [],
    verification: extras.verification || 'unsupported',
    uncertainty: extras.uncertainty || [],
    missing: extras.missing || [],
    title: extras.title || null,
  };
}

function assertTenant(rowTenant, tenantId) {
  if (String(rowTenant) !== tenantId) throw forbidden('Cross-tenant record reference');
}

function sourceUnavailable(error) {
  return { status: 'unavailable', reason: error?.code === '42P01' || error?.code === '42703'
    ? 'source_schema_unavailable' : 'source_read_failed', objects: [] };
}

async function readSource(fn) {
  try { return { status: 'available', objects: await fn() }; }
  catch (error) {
    if (error?.code === 'living_workspace_forbidden' || error?.status === 403) throw error;
    return sourceUnavailable(error);
  }
}

async function buildLivingWorkspaceProjection({ req, pool }) {
  const db = readOnlyPool(pool);
  const { tenantId, clientId, role } = await resolveProjectionTenant(req, db);
  const relatedCompanies = new Map();
  const prospects = role === 'client' ? { status: 'restricted', reason: 'prospect_workspace_role', objects: [] }
    : await readSource(async () => {
      const rows = await listProspectIdentitiesForProjection({ pool: db, clientId });
      return rows.map(row => {
        assertTenant(row.client_id, tenantId);
        if (row.related_company_id != null) assertTenant(row.related_company_client_id, tenantId);
        if (row.company_id != null && (row.related_company_id == null
          || String(row.company_id) !== String(row.related_company_id))) {
          throw forbidden('Cross-tenant or missing company reference');
        }
        if (row.company_id != null && typeof row.related_company_name === 'string' && row.related_company_name.trim()) {
          const recordId = String(row.related_company_id);
          const id = identity(tenantId, 'company', recordId);
          relatedCompanies.set(id, { id, type: 'company', tenantId, name: row.related_company_name,
            source: { system: 'prospect_workspace', recordId, provenance: 'stored_record' } });
        }
        const stage = deriveCanonicalStage(row);
        return object(tenantId, 'prospect', 'prospect_workspace', row,
          stage, {
            title: [row.first_name, row.last_name].filter(Boolean).join(' ') || null,
            stage,
            related: row.related_company_id == null ? [] : [{
              id: identity(tenantId, 'company', row.related_company_id), type: 'company',
            }],
            uncertainty: row.setter_status ? [] : ['stage_derived_from_legacy_status'],
            missing: row.company_id == null ? ['company'] : [],
          });
      });
    });
  const objectives = await readSource(async () => {
    const rows = await listObjectivesForProjection({
      tenantId, clientId, includeOperator: INTERNAL.has(role), pool: db,
    });
    return rows.map(row => {
      assertTenant(row.tenantId, tenantId);
      if (row.scope === 'client' && Number(row.clientId) !== clientId) throw forbidden('Cross-tenant objective');
      return object(tenantId, 'strategic_objective', 'operator_objectives', row, row.status, {
        title: row.title, stage: row.currentPhase || null, missing: ['execution_state'],
      });
    });
  });
  const missions = await readSource(async () => {
    const rows = await listMissionRowsForProjection({ tenantId, pool: db });
    return rows.map(row => {
      assertTenant(row.tenant_id, tenantId);
      if (row.client_id != null) assertTenant(row.client_id, tenantId);
      if (row.payload?.tenantId != null) assertTenant(row.payload.tenantId, tenantId);
      if (row.payload?.clientId != null) assertTenant(row.payload.clientId, tenantId);
      return object(tenantId, 'executable_mission', 'acquisition_mission', row,
        row.status, { title: row.title || row.objective, stage: row.stage,
          uncertainty: row.stage == null ? ['stage_unavailable'] : [],
          missing: ['verified_outcome'],
        });
    });
  });
  return {
    version: 'living_workspace_projection.v1', tenantId,
    outcomeContractSpec: buildLivingWorkspaceOutcomeObjects().spec,
    objects: [...prospects.objects, ...objectives.objects, ...missions.objects],
    ...(prospects.status === 'available' && relatedCompanies.size
      ? { relatedCompanies: [...relatedCompanies.values()] } : {}),
    sources: { prospects: { status: prospects.status, reason: prospects.reason || null },
      objectives: { status: objectives.status, reason: objectives.reason || null },
      missions: { status: missions.status, reason: missions.reason || null },
      outcomes: { status: 'unavailable', reason: 'outcome_record_resolution_not_in_projection' } },
  };
}

module.exports = { buildLivingWorkspaceProjection, resolveProjectionTenant, readOnlyPool };
