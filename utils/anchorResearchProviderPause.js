'use strict';

const { AsyncLocalStorage } = require('node:async_hooks');
const authority = new AsyncLocalStorage();
const CONTROL_CODES = new Set(['anchor_research_provider_paused', 'research_provider_tenant_required', 'research_provider_tenant_mismatch',
  'research_only_google_spend_denied', 'research_only_scope_required', 'tenant_pilot_policy_denied']);

function armed() { return process.env.ANCHOR_RESEARCH_PROVIDERS_PAUSED === 'true'; }
function normalize(value) {
  if (!['string', 'number'].includes(typeof value) || !/^[1-9][0-9]*$/.test(String(value))) return null;
  const number = Number(value);
  return Number.isSafeInteger(number) ? String(number) : null;
}
function reject(code) { const error = new Error(code); error.code = code; throw error; }
function hasResearchProviderScope() { return Boolean(authority.getStore()); }
// Prospecting-only pilot tenants never reach a paid research provider, whether
// or not the Anchor pause is armed. Independent of the AIM, enabled_agents and
// request parameters (utils/tenantPilotPolicy.js).
function assertPilotPaidResearchAllowed(provider, explicitTenant) {
  const scoped = [...(authority.getStore()?.tenants || []), ...(explicitTenant == null ? [] : [explicitTenant])];
  if (!scoped.length) return;
  // Loaded at call time so this guard's module imports stay node:async_hooks only.
  const pilotPolicy = require('./tenantPilotPolicy');
  const denied = pilotPolicy.anyTenantDenies(scoped, pilotPolicy.CAPABILITY.PAID_RESEARCH, { provider });
  if (denied) throw pilotPolicy.denialError(denied, { provider });
}
function assertResearchProviderAllowed(provider, explicitTenant, permit) {
  assertPilotPaidResearchAllowed(provider, explicitTenant);
  if (!armed()) return;
  const values = [...(authority.getStore()?.tenants || []), ...(explicitTenant == null ? [] : [explicitTenant])];
  const tenants = values.map(normalize);
  if (!tenants.length || tenants.some(value => value === null)) reject('research_provider_tenant_required');
  if (new Set(tenants).size !== 1) reject('research_provider_tenant_mismatch');
  if (tenants[0] === '10' && provider === 'bouncer' && permit &&
    require('../services/anchorMonidCandidate').consumeFitVerifier(permit)) return;
  if (tenants[0] === '10' && provider === 'monid') {
    if (!permit || !require('../services/anchorMonidCandidate').consumePermit(permit))
      reject('anchor_research_provider_paused');
    return;
  }
  if (tenants[0] === '10'
    && !((process.env.SCOUT_P0_QUEUE_ENABLED === 'true' || process.env.SCOUT_P0_AUTONOMOUS_ENABLED === 'true') &&
      require('../services/scoutQueueRecovery').allows(provider, tenants[0]))
    && !require('../services/scoutBoundedResearchAuthority').allowsBoundedPlacesResearch(provider, tenants[0])
    && !require('../services/scoutResearchOnlyGrant').allowsResearchOnlyProvider(provider, tenants[0])) {
    reject('anchor_research_provider_paused');
  }
}
function withResearchProviderScope(tenantId, fn, provider = 'research') {
  const parent = authority.getStore();
  const tenants = Object.freeze([...(parent?.tenants || []),
    ...((tenantId == null && parent) ? [] : [tenantId])]);
  return authority.run(Object.freeze({ tenants }), () => {
    assertResearchProviderAllowed(provider);
    return fn();
  });
}
// Only a transaction in the private, fenced promotion context can retain
// a completed queue record. No caller-supplied option can select that path.
function isQueuePromotion(row,db) {
  return (process.env.SCOUT_P0_QUEUE_ENABLED === 'true' || process.env.SCOUT_P0_AUTONOMOUS_ENABLED === 'true') &&
    require('../services/scoutQueueRecovery').isPromoting(row,db);
}
function isResearchProviderControlError(error) { return CONTROL_CODES.has(error?.code); }
function rethrowResearchProviderControl(error) { if (isResearchProviderControlError(error)) throw error; }

function resolveScopedTenantId(explicitTenant) {
  const explicit = normalize(explicitTenant);
  if (explicit) return Number(explicit);
  const scoped = [...(authority.getStore()?.tenants || [])].map(normalize).filter(Boolean);
  if (scoped.length === 1) return Number(scoped[0]);
  return null;
}

module.exports = { isQueuePromotion, armed, hasResearchProviderScope, assertResearchProviderAllowed, assertPilotPaidResearchAllowed, withResearchProviderScope,
  isResearchProviderControlError, rethrowResearchProviderControl, resolveScopedTenantId };
