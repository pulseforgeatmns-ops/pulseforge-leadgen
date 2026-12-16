'use strict';

// Same idempotent boot helpers as server.js, invoked in order with the
// administrator's isolated process environment. No listener or worker import
// from server.js, demo data, agent execution, or provider initialization.
async function initialize(pool) {
  if (process.env.PF_DB_RUNTIME_ROLE || process.env.PF_DISABLE_BACKGROUND_WORKERS !== '1'
      || pool !== require('../../db')) throw Error('Offline initialization only');
  const steps = [
    ['middleware/auth', 'ensureUsersTable'],
    ['utils/clientContext', 'ensureClientArchitecture'],
    ['utils/maxAttentionSchema', 'ensureMaxAttentionSchema', pool],
    ['utils/maxVoiceSchema', 'ensureMaxVoiceSchema', pool],
    ['services/tenantMailbox', 'ensureTenantMailboxSchema', pool],
    ['utils/maxConversationMemorySchema', 'ensureMaxConversationMemorySchema', pool],
    ['utils/scoutQueueSchema', 'initializeScoutQueue', pool],
    ['packages/knowledge/repositories/ensureKnowledgeSchema', 'ensureKnowledgeSchema', pool],
    ['packages/knowledge/dualWrite/flightRecorder', 'ensureDualWriteSchema', pool],
    ['utils/anchorPortalSchema', 'ensureAnchorPortalSchema'],
    ['services/registration', 'ensureRegistrationSchema', pool],
    ['utils/emmettAutosend', 'ensureEmmettAutosendSchema'],
    ['utils/aoFieldSchema', 'ensureAoFieldSchema'],
    ['utils/aoProspectRoutingSchema', 'ensureAoProspectRoutingSchema'],
    ['utils/aoCrmSchema', 'ensureAoCrmSchema'],
    ['utils/closerSchema', 'ensureCloserSchema'],
    ['scoutExpansion', 'ensureScoutExpansionTables'],
    ['utils/icpScoring', 'ensureIcpScoreHistoryTable'],
    ['utils/emailVerificationSchema', 'ensureEmailVerificationColumns'],
    ['utils/scoutUnenrichedSchema', 'ensureScoutUnenrichedTable'],
    ['utils/scoutLock', 'ensureScoutLockTable'],
    ['calBatchAgent', 'ensureCallDispositionSchema'],
    ['utils/miraSchema', 'ensureMiraSchema'],
    ['utils/lifecycleSchema', 'ensureLifecycleSchema', pool],
    ['utils/setterSchema', 'ensureSetterSchema', pool],
    ['utils/placesCostAttribution', 'ensurePlacesAttributionSchema', pool],
    ['utils/apiSpendControl', 'ensureApiUsageSchema', pool],
    ['packages/signal-v1/storage/ensureSignalSchema', 'ensureSignalSchema', pool],
  ];
  await require('../../utils/agentActionsSchema').ensureAgentActionsTable(pool);
  for (const [path, name, ...args] of steps) {
    try {
      await require('../../' + path)[name](...args);
    } catch (cause) {
      console.error('Initialization stopped at', name, cause.code || 'schema_error');
      throw cause;
    }
  }
}
module.exports = { initialize };
