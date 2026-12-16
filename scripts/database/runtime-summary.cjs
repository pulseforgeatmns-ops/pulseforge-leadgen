'use strict';

// Local redaction only. This script never opens a database connection.
const { createHash } = require('node:crypto');
const { readFileSync } = require('node:fs');
const { permissions } = require('./runtime-policy.cjs');

function summarize(bytes) {
  const plan = JSON.parse(bytes);
  const { identity, access, memberships, databases, defaults, rls, sequences, routines, triggers } = plan.catalog;
  if (plan.applied !== false || identity.read_only !== 'on' || identity.database !== plan.database ||
      !['pulseforge_production','runtime_fixture'].includes(plan.database)) throw Error('Wrong source');
  const tally = keys => {
    const totals = Object.create(null);
    for (const key of keys) totals[key] = (totals[key] || 0) + 1;
    return totals;
  };
  const focus = new Set(['acquisition_outbound_lifecycle','max_spreadsheet_suppressions','scout_queue',
    'knowledge_claims','knowledge_evidence','knowledge_edges','ao_prospect_activity',
    'prospect_notes','prospect_lifecycle_events','max_spreadsheet_contacts','max_spreadsheet_relationships',
    'verifier_call_log','emmett_warmup_config','max_conversation_memory','activity_log']);
  const known = name => permissions.has(name);
  return {
    planSha256: createHash('sha256').update(bytes).digest('hex'),
    database: plan.database, observed: new Date(identity.observed).toISOString(),
    postgres: identity.version.match(/^\d+(\.\d+)?/)[0], readOnly: true, applied: false,
    roleExists: identity.role_exists, memberships: memberships.length,
    existingRoleOtherConnect: identity.role_exists
      ? databases.filter(d=>d.datname!==plan.database && d.runtime_can_connect).length : null,
    publicGrants: tally(access.flatMap(a => a.rights.map(r => a.kind+'.'+r))),
    publicDefaults: tally(defaults.flatMap(a => a.public_rights.map(r => a.kind+'.'+r))),
    objects: plan.objects, sequences: sequences.length, routines: routines.length, triggers: triggers.length,
    policyRows: rls.length, mappedRls: plan.rowSecurity.filter(known),
    missingRequired: plan.missingRequired.filter(known), optionalAbsent: plan.optionalAbsent.filter(known),
    unmappedCount: plan.unmapped.length, blockers: plan.blockers.length,
    pendingOperations: plan.operationsToInstall ?? null,
    grantDelta: tally(plan.changes.map(c => c.type)),
    reviewedTableDeltas: plan.changes.filter(c => c.type==='TABLE' && focus.has(c.name)),
  };
}
if (require.main === module) {
  try { console.log(JSON.stringify(summarize(readFileSync(0)),null,2)); }
  catch { console.error('Incomplete or invalid read-only plan'); process.exitCode=1; }
}
module.exports = { summarize };
