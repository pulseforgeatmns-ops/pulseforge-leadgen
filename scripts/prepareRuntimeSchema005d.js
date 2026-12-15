'use strict';

// Explicit, migration-owner-side preparation for the auth and tenant paths
// converted in 005D. This is not called by server.js or a request handler.
async function prepare({ pool, ensureUsersTable, ensureClientArchitecture,
  preSteps = [], steps = [], onStep = () => {} }) {
  const { rows: [identity] } = await pool.query(`
    SELECT current_user AS role_name,
      has_schema_privilege(current_user, 'public', 'CREATE') AS can_create
  `);
  if (!identity?.can_create) throw new Error('schema_preparation_owner_required');
  if (!process.env.PF_SCHEMA_PREPARATION_EXPECTED_ROLE
      || identity.role_name !== process.env.PF_SCHEMA_PREPARATION_EXPECTED_ROLE) {
    throw new Error('schema_preparation_role_mismatch');
  }
  const components = [];
  for (const [name, action] of [
    ['users', ensureUsersTable],
    ...preSteps,
    ['client_architecture', ensureClientArchitecture],
    ...steps,
  ]) {
    try {
      await action();
      components.push(name);
      onStep({ component: name, outcome: 'prepared' });
    } catch (error) {
      onStep({ component: name, outcome: 'failed',
        sqlstate: error.code || 'unknown', partialApplicationPossible: true });
      throw error;
    }
  }
  return { role: identity.role_name, components };
}

async function prepareMaxCalQueue(pool) {
  if (process.env.PF_SCHEMA_PREPARATION_APPROVED !== '1'
      || process.env.PF_PREPARED_RUNTIME_SCHEMA === '1') {
    throw new Error('explicit_schema_preparation_required');
  }
  const { rows: [identity] } = await pool.query(`SELECT current_user AS role_name,
    has_schema_privilege(current_user,'public','CREATE') AS can_create`);
  if (!identity?.can_create || !process.env.PF_SCHEMA_PREPARATION_EXPECTED_ROLE
      || identity.role_name !== process.env.PF_SCHEMA_PREPARATION_EXPECTED_ROLE) {
    throw new Error('schema_preparation_role_mismatch');
  }
  const { rows } = await pool.query(`SELECT data_type FROM information_schema.columns
    WHERE table_schema='public' AND table_name='cal_queue'
      AND column_name='prospect_id'`);
  if (rows[0]?.data_type === 'integer') {
    const populated = await pool.query('SELECT EXISTS (SELECT 1 FROM cal_queue) AS populated');
    if (populated.rows[0].populated) {
      throw new Error('schema_preparation_populated_legacy_cal_queue');
    }
  }
  await require('../maxAgent').ensureCalQueueTable();
}

async function main() {
  if (process.env.PF_SCHEMA_PREPARATION_APPROVED !== '1'
      || process.env.PF_PREPARED_RUNTIME_SCHEMA === '1') {
    throw new Error('explicit_schema_preparation_required');
  }
  // Importing the existing Setter router for its schema function must not
  // launch a second unrecorded preparation alongside the sequenced step.
  globalThis.__pfSchemaPreparationEntryPoint = true;
  const pool = require('../db');
  try {
    const result = await prepare({
      pool,
      ensureUsersTable: require('../middleware/auth').ensureUsersTable,
      ensureClientArchitecture: require('../utils/clientContext').ensureClientArchitecture,
      preSteps: [
        ['agent_actions', async () => {
          await pool.query(`CREATE TABLE IF NOT EXISTS agent_actions (
            id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
            created_by TEXT DEFAULT 'max', action_type TEXT NOT NULL,
            title TEXT NOT NULL, description TEXT NOT NULL, payload JSONB,
            status TEXT DEFAULT 'pending', executed_at TIMESTAMPTZ,
            result TEXT, created_at TIMESTAMPTZ DEFAULT NOW()
          )`);
        }],
      ],
      steps: [
        ['call_disposition', require('../calBatchAgent').ensureCallDispositionSchema],
        ['closer', require('../utils/closerSchema').ensureCloserSchema],
        ['email_verification', require('../utils/emailVerificationSchema').ensureEmailVerificationColumns],
        ['scout_unenriched', require('../utils/scoutUnenrichedSchema').ensureScoutUnenrichedTable],
        ['scout_lock', require('../utils/scoutLock').ensureScoutLockTable],
        ['icp_score_history', require('../utils/icpScoring').ensureIcpScoreHistoryTable],
        ['lifecycle', () => require('../utils/lifecycleSchema').ensureLifecycleSchema(pool)],
        ['scout_expansion', require('../scoutExpansion').ensureScoutExpansionTables],
        ['places_attribution', require('../utils/placesCostAttribution').ensurePlacesAttributionSchema],
        ['signal_v1', () => require('../packages/signal-v1').ensureSignalSchema(pool)],
        ['mira', require('../utils/miraSchema').ensureMiraSchema],
        ['emmett_autosend', require('../utils/emmettAutosend').ensureEmmettAutosendSchema],
        ['ao_field', require('../utils/aoFieldSchema').ensureAoFieldSchema],
        ['ao_prospect_routing', require('../utils/aoProspectRoutingSchema').ensureAoProspectRoutingSchema],
        ['ao_crm', require('../utils/aoCrmSchema').ensureAoCrmSchema],
        ['tenant_mailbox', () => require('../services/tenantMailbox').ensureTenantMailboxSchema(pool)],
        ['ao_communication_identity', () => require('../utils/aoCommunicationIdentitySchema').ensureAoCommunicationIdentitySchema(pool)],
        ['anchor_portal', require('../utils/anchorPortalSchema').ensureAnchorPortalSchema],
        ['tenant_workspace', () => require('../services/tenantWorkspace').ensureTenantWorkspaceSchema(pool)],
        ['registration', () => require('../services/registration').ensureRegistrationSchema(pool)],
        ['setter_visibility', () => require('../utils/setterVisibility').ensureSetterVisibilitySchema(pool)],
        ['setter', () => require('../routes/setter').prepareRuntimeSchema()],
        ['tiered_enrichment', require('../utils/tieredEnrichmentSchema').ensureTieredEnrichmentSchema],
        ['business_name_short', () => require('../utils/businessNameShort').ensureBusinessNameShortColumns(pool)],
        ['api_routes', () => require('../routes/api').prepareRuntimeSchema()],
        ['api_usage', () => require('../utils/apiSpendControl').ensureApiUsageSchema(pool)],
        ['mission_engine', () => require('../packages/mission-engine/PostgresMissionStore').ensureMissionSchema(pool)],
        ['acquisition_mission', () => require('../services/acquisitionMissionPersistence').ensureAcquisitionMissionSchema(pool)],
        ['acquisition_knowledge', () => require('../services/acquisitionKnowledgePersistence').ensureAcquisitionKnowledgeSchema(pool)],
        ['acquisition_execution_audit', () => require('../services/acquisitionMissionPersistence').ensureExecutionAuditSchema(pool)],
        ['acquisition_outbound_persistence', () => require('../services/acquisitionMissionOutboundPersistence').ensureOutboundExecutionSchema(pool)],
        ['max_state_ingestion', () => require('../utils/maxStateIngestionSchema').ensureMaxStateIngestionSchema(pool)],
        ['max_decision_execution', () => require('../utils/maxDecisionExecutionSchema').ensureMaxDecisionExecutionSchema(pool)],
        ['max_attention', () => require('../utils/maxAttentionSchema').ensureMaxAttentionSchema(pool)],
        ['acquisition_prospect_operationalization', () => require('../services/acquisitionProspectOperationalization').ensureOperationalizationSchema(pool)],
        ['health', () => require('../utils/healthSchema').ensureHealthSchema()],
        ['linkedin_scout', () => require('../utils/linkedinScoutSchema').ensureLinkedInScoutSchema()],
        ['agent_lessons', () => require('../utils/agentLessons').ensureAgentLessonsSchema()],
        ['monitor_state', () => pool.query(`CREATE TABLE IF NOT EXISTS monitor_state (
          id BIGSERIAL PRIMARY KEY, snapshot JSONB NOT NULL, digest TEXT,
          alert_level TEXT, checked_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
        )`)],
        ['operator_scorecards', () => require('../services/operatorScorecardPersistence').ensureOperatorScorecardSchema(pool)],
        ['emmett_outbound', () => require('../services/emmettOutboundPersistence').ensureEmmettOutboundSchema(pool)],
        ['command_deck_priority', () => require('../services/commandDeckPriority').ensureTable()],
        ['mission_bound_crm', () => require('../utils/missionBoundCrmSchema').ensureMissionBoundCrmSchema(pool)],
        ['open_signal', () => require('../utils/openSignalGate').ensureOpenSignalSchema(pool)],
        ['scout_memory', () => require('../packages/scout/memory/MemoryStore').createPostgresIntelligenceStore(pool).ensureSchema()],
        ['aic', () => require('../services/aicPersistence').ensureAicPersistenceSchema(pool)],
        ['cog', () => require('../utils/cogSchema').ensureCogSchema(pool)],
        ['prepared_cadence', () => require('../services/preparedCadenceAnnotationPersistence').ensurePreparedCadenceAnnotationSchema(pool)],
        ['acquisition_targets', () => require('../utils/acquisitionTargetsSchema').ensureAcquisitionTargetsSchema(pool)],
        ['scout_skip_log', () => require('../utils/scoutSkipLog').ensureScoutSkipLogTable()],
        ['agent_observability', () => require('../utils/agentObservability').ensureAgentObservabilitySchema()],
        ['scout_personalization', () => require('../utils/scoutPersonalizationEvidence').ensureScoutPersonalizationSchema(pool)],
        ['prospeo_usage', () => require('../utils/prospeoBreaker').ensureUsageTable()],
        ['email_event_identity', () => require('../utils/emailEventIdentitySchema').ensureSenderIdentityEventSchema(pool)],
        ['client_playbooks', () => require('../packages/capabilities/playbook/PostgresClientPlaybookStore').ensureClientPlaybookSchema(pool)],
        ['discovery_profiles', () => require('../packages/capabilities/discovery/PostgresDiscoveryProfileStore').ensureDiscoveryProfileSchema(pool)],
        ['social_content', () => require('../packages/capabilities/contentGeneration/SocialContentStore').ensureSocialContentArtifactsTable(pool)],
        ['organic_social', () => require('../packages/capabilities/paigeOrganicSocial/store').ensureOrganicSocialSchema(pool)],
        ['acquisition_intelligence', () => require('../packages/max/scoutAcquisition/AcquisitionState').createPostgresAcquisitionState(pool).ensureSchema()],
        ['penny_ad_accounts', () => require('../packages/penny-paid-acquisition/accountResolution').ensureAdAccountsSchema(pool)],
        ['website_opportunities', () => require('../services/websiteOpportunityPersistence').ensureWebsiteOpportunitySchema(pool)],
        ['studio_substral', () => require('../utils/studioSubstralScoutSchema').ensureStudioSubstralScoutSchema(pool)],
        ['tenant_mailbox_capacity', () => require('../services/emmettTenantMailboxCapacity').ensureCapacitySchema(pool)],
        ['tenant_outreach_scheduler', () => require('../services/tenantOutreachScheduler').ensureSchedulerSchema(pool.query.bind(pool))],
        ['pending_comment_publish', () => pool.query(`ALTER TABLE pending_comments
          ADD COLUMN IF NOT EXISTS posted_at TIMESTAMPTZ`)],
        ['scout_agent_queue', () => require('../leadgen').prepareRuntimeSchema(pool)],
        ['max_cal_queue', () => prepareMaxCalQueue(pool)],
        ['paige_pending_comments', () => require('../paigeAgent').ensurePendingCommentsLinkedInColumns()],
        ['analytics_agent', () => require('../analyticsAgent').ensureSchema()],
        ['vera_last_review', () => pool.query(`ALTER TABLE companies
          ADD COLUMN IF NOT EXISTS last_review_check TIMESTAMPTZ`)],
        ['setter_handoff', () => require('../setterHandoffAgent').ensureSetterQueueColumns()],
      ],
      onStep: entry => process.stdout.write(JSON.stringify({ schemaPreparationStep: entry }) + '\n'),
    });
    process.stdout.write(JSON.stringify({ outcome: 'prepared', ...result }) + '\n');
  } finally {
    await pool.end();
  }
}

if (require.main === module) main().catch(error => {
  process.stderr.write(`${error.message}\n`);
  process.exitCode = 1;
});

module.exports = { prepare, prepareMaxCalQueue };
