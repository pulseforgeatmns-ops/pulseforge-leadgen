'use strict';

/**
 * SPEC-PENNY-GADS-005 Gate 2 production verifier — pass / execution / attribution semantics.
 */

const { AVAILABILITY } = require('./types');
const { REVENUE_ATTRIBUTION_CLASS } = require('./pulseforgeOutcomeLinkageAudit');
const { DIAGNOSIS } = require('./googleAdsGate2Audit');

const SPEC = 'SPEC-PENNY-GADS-005';

function buildProductionGate2Verdict(report, productionMeta = {}) {
  const safetyOk = Boolean(
    report.safety?.tenantIsolation
    && report.safety?.googleAdsMutateEndpointsUsed === false
  );
  const platform = report.platformEvidence || {};
  const customerOk = productionMeta.customerIdMatches !== false;
  const platformOk = platform.availability === AVAILABILITY.AVAILABLE;
  const hasCampaigns = (platform.campaigns?.length || 0) > 0;

  const blockers = [
    !safetyOk ? 'safety_contract_failed' : null,
    !customerOk
      ? `linked customer_id ${productionMeta.linkedCustomerId || 'missing'} !== ${productionMeta.expectedCustomerId}`
      : null,
    !platformOk ? `platform availability ${platform.availability || 'missing'}` : null,
    !hasCampaigns ? 'no campaign evidence returned' : null,
  ].filter(Boolean);

  const pass = blockers.length === 0;

  const executionStatus = report.error
    ? 'FAILED'
    : (platformOk || report.firstPartyLeads?.availability === AVAILABILITY.AVAILABLE
      ? 'SUCCESS'
      : 'PARTIAL');

  const revenueClass = report.pulseforgeLinkage?.revenueAttribution?.classification;
  const diagnosisCodes = (report.diagnoses || []).map((row) => row.code);
  const hasHealthyChain = diagnosisCodes.includes(DIAGNOSIS.HEALTHY_ATTRIBUTION_CHAIN);

  let attributionStatus = 'UNKNOWN';
  if (hasHealthyChain) attributionStatus = 'COMPLETE';
  else if (revenueClass === REVENUE_ATTRIBUTION_CLASS.FULL_REVENUE_ATTRIBUTION) attributionStatus = 'COMPLETE';
  else if (revenueClass === REVENUE_ATTRIBUTION_CLASS.PARTIAL_ATTRIBUTION) attributionStatus = 'PARTIAL';
  else if (revenueClass === REVENUE_ATTRIBUTION_CLASS.LEAD_ATTRIBUTION_ONLY) attributionStatus = 'PARTIAL';
  else if (revenueClass === REVENUE_ATTRIBUTION_CLASS.NO_ATTRIBUTION) attributionStatus = 'MISSING';
  else if (diagnosisCodes.length > 0) attributionStatus = 'PARTIAL';

  const attributionBlockers = (report.diagnoses || [])
    .filter((row) => row.code !== DIAGNOSIS.HEALTHY_ATTRIBUTION_CHAIN)
    .map((row) => ({
      code: row.code,
      boundary: row.boundary,
      evidence: row.evidence,
    }));

  return {
    spec: SPEC,
    pass,
    blockers,
    executionStatus,
    attributionStatus,
    attributionBlockers,
    semantics: {
      pass: 'Infrastructure/read-only audit readiness (customer link, platform evidence, safety). Not full attribution chain completion.',
      executionStatus: 'Whether the Gate 2 audit run completed and returned evidence.',
      attributionStatus: 'Whether first-party → revenue linkage is complete (separate from pass).',
      priorInconsistency: 'pass=false with blockers=[] occurred when safety failed but was omitted from blockers; blockers now include safety_contract_failed.',
    },
  };
}

module.exports = {
  SPEC,
  buildProductionGate2Verdict,
};