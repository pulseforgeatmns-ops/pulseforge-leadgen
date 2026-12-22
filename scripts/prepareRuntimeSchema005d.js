'use strict';

// Explicit, migration-owner-side preparation for the auth and tenant paths
// converted in 005D. This is not called by server.js or a request handler.
async function prepare({ pool, ensureUsersTable, ensureClientArchitecture,
  preSteps = [], steps = [], onStep = () => {}, receiptRevision = null }) {
  const { rows: [identity] } = await pool.query(`
    SELECT current_user AS role_name,
      has_schema_privilege(current_user, 'public', 'CREATE') AS can_create
  `);
  if (!identity?.can_create) throw new Error('schema_preparation_owner_required');
  if (!process.env.PF_SCHEMA_PREPARATION_EXPECTED_ROLE
      || identity.role_name !== process.env.PF_SCHEMA_PREPARATION_EXPECTED_ROLE) {
    throw new Error('schema_preparation_role_mismatch');
  }
  const receipts = receiptRevision
    ? await require('./lib/runtimePreparationReceipts005k').createReceiptStore(pool,
      { role: identity.role_name, revision: receiptRevision })
    : null;
  const components = [];
  for (const [name, action, options = {}] of [
    ['users', db => ensureUsersTable(db, { ownerPreparation: true }),
      { transactional: true }],
    ...preSteps,
    ['client_architecture', db => ensureClientArchitecture(db,
      { ownerPreparation: true }), { transactional: true }],
    ...steps,
  ]) {
    let client;
    let transactionOpen = false;
    let commitAttempted = false;
    let receiptId;
    try {
      if (receipts) receiptId = await receipts.start(name);
      if (options.transactional) {
        client = await pool.connect();
        await client.query('BEGIN');
        transactionOpen = true;
        await client.query('SELECT pg_advisory_xact_lock(20261216, 5)');
      }
      if (options.transactional) await action(client);
      else await action();
      if (transactionOpen) {
        if (receipts) await receipts.committed(receiptId, client);
        commitAttempted = true;
        await client.query('COMMIT');
        transactionOpen = false;
      } else if (receipts) {
        // An autocommit helper can have partially applied earlier statements.
        // Its completion is not an atomic success receipt.
        await receipts.conclude(receiptId, 'recovery_required');
      }
    } catch (error) {
      let rolledBack = false;
      if (transactionOpen) {
        try {
          await client.query('ROLLBACK');
          rolledBack = !commitAttempted;
        } catch { /* unknown commit state */ }
      }
      const errorClass = require('./lib/runtimePreparationReceipts005k')
        .errorClassification(error.code);
      let durableOutcome = 'unknown';
      if (receipts && receiptId) {
        durableOutcome = options.transactional && rolledBack
          ? 'failed' : 'recovery_required';
        await receipts.conclude(receiptId, durableOutcome, errorClass)
          .catch(() => { durableOutcome = 'unknown'; });
      }
      onStep({ component: name, outcome: 'failed',
        sqlstate: errorClass,
        partialApplicationPossible: Boolean(!receipts || receiptId)
          && (!options.transactional || !rolledBack),
        ...(receipts ? { durableOutcome } : {}),
        ...(options.transactional ? { rolledBack } : {}) });
      throw error;
    } finally {
      client?.release();
    }
    components.push(name);
    onStep({ component: name, outcome: 'prepared',
      ...(options.transactional ? { committed: true } : {}),
      ...(receiptId ? { evidenceRef: receiptId,
        durableOutcome: options.transactional ? 'committed' : 'recovery_required' } : {}) });
  }
  return { role: identity.role_name, components,
    ...(receipts ? { receiptRunId: receipts.runId } : {}) };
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
  await require('../maxAgent').ensureCalQueueTable(pool);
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
      receiptRevision: process.env.PF_SCHEMA_PREPARATION_SOURCE_REVISION
        || process.env.RENDER_GIT_COMMIT
        || require('node:child_process').execFileSync('git', ['rev-parse', 'HEAD'],
          { cwd: require('node:path').resolve(__dirname, '..'), encoding: 'utf8' }).trim(),
      ensureUsersTable: require('../middleware/auth').ensureUsersTable,
      ensureClientArchitecture: require('../utils/clientContext').ensureClientArchitecture,
      preSteps: [
        ['agent_actions', db => db.query(`CREATE TABLE IF NOT EXISTS agent_actions (
            id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
            created_by TEXT DEFAULT 'max', action_type TEXT NOT NULL,
            title TEXT NOT NULL, description TEXT NOT NULL, payload JSONB,
            status TEXT DEFAULT 'pending', executed_at TIMESTAMPTZ,
            result TEXT, created_at TIMESTAMPTZ DEFAULT NOW()
          )`), { transactional: true }],
      ],
      steps: [
        ['call_disposition', db => require('../calBatchAgent').ensureCallDispositionSchema(db),
          { transactional: true }],
        ['closer', db => require('../utils/closerSchema').ensureCloserSchema(db,
          { ownerPreparation: true }), { transactional: true }],
        ['email_verification', db => require('../utils/emailVerificationSchema').ensureEmailVerificationColumns(db),
          { transactional: true }],
        ['scout_unenriched', db => require('../utils/scoutUnenrichedSchema').ensureScoutUnenrichedTable(db),
          { transactional: true }],
        ['scout_lock', db => require('../utils/scoutLock').ensureScoutLockTable(db),
          { transactional: true }],
        ['icp_score_history', db => require('../utils/icpScoring').ensureIcpScoreHistoryTable(db),
          { transactional: true }],
        ['lifecycle', db => require('../utils/lifecycleSchema').ensureLifecycleSchema(db,
          { ownerPreparation: true }), { transactional: true }],
        ['scout_expansion', db => require('../scoutExpansion').ensureScoutExpansionTables(db),
          { transactional: true }],
        ['places_attribution', db => require('../utils/placesCostAttribution').ensurePlacesAttributionSchema(db,
          { ownerPreparation: true }), { transactional: true }],
        ['signal_v1', db => require('../packages/signal-v1').ensureSignalSchema(db),
          { transactional: true }],
        ['mira', db => require('../utils/miraSchema').ensureMiraSchema(db),
          { transactional: true }],
        ['emmett_autosend', db => require('../utils/emmettAutosend').ensureEmmettAutosendSchema(db.query.bind(db)),
          { transactional: true }],
        ['ao_field', db => require('../utils/aoFieldSchema').ensureAoFieldSchema(db,
          { ownerPreparation: true }), { transactional: true }],
        ['ao_prospect_routing', db => require('../utils/aoProspectRoutingSchema').ensureAoProspectRoutingSchema(db,
          { ownerPreparation: true }), { transactional: true }],
        ['ao_crm', db => require('../utils/aoCrmSchema').ensureAoCrmSchema(db,
          { ownerPreparation: true }), { transactional: true }],
        ['tenant_mailbox', db => require('../services/tenantMailbox').ensureTenantMailboxSchema(db),
          { transactional: true }],
        ['ao_communication_identity', db => require('../utils/aoCommunicationIdentitySchema').ensureAoCommunicationIdentitySchema(db,
          { ownerPreparation: true }), { transactional: true }],
        ['anchor_portal', async db => {
          const portal = require('../utils/anchorPortalSchema').createPortalSchema(db);
          await require('../utils/usersRoleConstraint').refreshUsersRoleConstraintOnClient(db);
          await portal.ensureAnchorPortalTables(db);
          await portal.verifyAnchorPortalUpgrade(db);
        }, { transactional: true }],
        ['tenant_workspace', db => require('../services/tenantWorkspace').ensureTenantWorkspaceSchema(db),
          { transactional: true }],
        ['registration', db => require('../services/registration').ensureRegistrationSchema(db),
          { transactional: true }],
        ['setter_visibility', db => require('../utils/setterVisibility').ensureSetterVisibilitySchema(db,
          { ownerPreparation: true }), { transactional: true }],
        ['setter', db => require('../routes/setter').prepareRuntimeSchema(db,
          { ownerPreparation: true }), { transactional: true }],
        ['tiered_enrichment', db => require('../utils/tieredEnrichmentSchema').ensureTieredEnrichmentSchema(db,
          { ownerPreparation: true }), { transactional: true }],
        ['business_name_short', db => require('../utils/businessNameShort').ensureBusinessNameShortColumns(db),
          { transactional: true }],
        ['api_routes', db => require('../routes/api').prepareRuntimeSchema(db,
          { ownerPreparation: true }), { transactional: true }],
        ['api_usage', db => require('../utils/apiSpendControl').ensureApiUsageSchema(db,
          { ownerPreparation: true }), { transactional: true }],
        ['mission_engine', db => require('../packages/mission-engine/PostgresMissionStore').ensureMissionSchema(db),
          { transactional: true }],
        ['acquisition_mission', db => require('../services/acquisitionMissionPersistence').ensureAcquisitionMissionSchema(db),
          { transactional: true }],
        ['acquisition_knowledge', db => require('../services/acquisitionKnowledgePersistence').ensureAcquisitionKnowledgeSchema(db),
          { transactional: true }],
        ['acquisition_execution_audit', db => require('../services/acquisitionMissionPersistence').ensureExecutionAuditSchema(db),
          { transactional: true }],
        ['acquisition_outbound_persistence', db => require('../services/acquisitionMissionOutboundPersistence').ensureOutboundExecutionSchema(db),
          { transactional: true }],
        ['max_state_ingestion', db => require('../utils/maxStateIngestionSchema').ensureMaxStateIngestionSchema(db,
          { ownerPreparation: true }), { transactional: true }],
        ['max_decision_execution', db => require('../utils/maxDecisionExecutionSchema').ensureMaxDecisionExecutionSchema(db,
          { ownerPreparation: true }), { transactional: true }],
        ['max_attention', db => require('../utils/maxAttentionSchema').ensureMaxAttentionSchema(db,
          { ownerPreparation: true }), { transactional: true }],
        ['acquisition_prospect_operationalization', db => require('../services/acquisitionProspectOperationalization').ensureOperationalizationSchema(db),
          { transactional: true }],
        ['health', db => require('../utils/healthSchema').ensureHealthSchema(db),
          { transactional: true }],
        ['linkedin_scout', db => require('../utils/linkedinScoutSchema').ensureLinkedInScoutSchema(db),
          { transactional: true }],
        ['agent_lessons', db => require('../utils/agentLessons').ensureAgentLessonsSchema(db,
          { ownerPreparation: true }), { transactional: true }],
        ['monitor_state', db => db.query(`CREATE TABLE IF NOT EXISTS monitor_state (
          id BIGSERIAL PRIMARY KEY, snapshot JSONB NOT NULL, digest TEXT,
          alert_level TEXT, checked_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
        )`), { transactional: true }],
        ['operator_scorecards', db => require('../services/operatorScorecardPersistence').ensureOperatorScorecardSchema(db),
          { transactional: true }],
        ['emmett_outbound', db => require('../services/emmettOutboundPersistence').ensureEmmettOutboundSchema(db),
          { transactional: true }],
        ['command_deck_priority', db => require('../services/commandDeckPriority').ensureTable(db,
          { ownerPreparation: true }), { transactional: true }],
        ['mission_bound_crm', db => require('../utils/missionBoundCrmSchema').ensureMissionBoundCrmSchema(db,
          { ownerPreparation: true }), { transactional: true }],
        ['open_signal', db => require('../utils/openSignalGate').ensureOpenSignalSchema(db,
          { ownerPreparation: true }), { transactional: true }],
        ['scout_memory', db => require('../packages/scout/memory/MemoryStore').createPostgresIntelligenceStore(db).ensureSchema(),
          { transactional: true }],
        ['aic', db => require('../services/aicPersistence').ensureAicPersistenceSchema(db),
          { transactional: true }],
        ['cog', db => require('../utils/cogSchema').ensureCogSchema(db),
          { transactional: true }],
        ['prepared_cadence', db => require('../services/preparedCadenceAnnotationPersistence').ensurePreparedCadenceAnnotationSchema(db),
          { transactional: true }],
        ['acquisition_targets', db => require('../utils/acquisitionTargetsSchema').ensureAcquisitionTargetsSchema(db),
          { transactional: true }],
        ['scout_skip_log', db => require('../utils/scoutSkipLog').ensureScoutSkipLogTable(db),
          { transactional: true }],
        ['agent_observability', db => require('../utils/agentObservability').ensureAgentObservabilitySchema(db),
          { transactional: true }],
        ['scout_personalization', db => require('../utils/scoutPersonalizationEvidence').ensureScoutPersonalizationSchema(db),
          { transactional: true }],
        ['prospeo_usage', db => require('../utils/prospeoBreaker').ensureUsageTable(db),
          { transactional: true }],
        ['email_event_identity', db => require('../utils/emailEventIdentitySchema').ensureSenderIdentityEventSchema(db,
          { ownerPreparation: true }), { transactional: true }],
        ['client_playbooks', db => require('../packages/capabilities/playbook/PostgresClientPlaybookStore').ensureClientPlaybookSchema(db),
          { transactional: true }],
        ['discovery_profiles', db => require('../packages/capabilities/discovery/PostgresDiscoveryProfileStore').ensureDiscoveryProfileSchema(db),
          { transactional: true }],
        ['social_content', db => require('../packages/capabilities/contentGeneration/SocialContentStore').ensureSocialContentArtifactsTable(db),
          { transactional: true }],
        ['organic_social', db => require('../packages/capabilities/paigeOrganicSocial/store').ensureOrganicSocialSchema(db),
          { transactional: true }],
        ['acquisition_intelligence', db => require('../packages/max/scoutAcquisition/AcquisitionState').createPostgresAcquisitionState(db).ensureSchema(),
          { transactional: true }],
        ['penny_ad_accounts', db => require('../packages/penny-paid-acquisition/accountResolution').ensureAdAccountsSchema(db),
          { transactional: true }],
        ['website_opportunities', db => require('../services/websiteOpportunityPersistence').ensureWebsiteOpportunitySchema(db),
          { transactional: true }],
        ['studio_substral', db => require('../utils/studioSubstralScoutSchema').ensureStudioSubstralScoutSchema(db,
          { ownerPreparation: true }), { transactional: true }],
        ['tenant_mailbox_capacity', db => require('../services/emmettTenantMailboxCapacity').ensureCapacitySchema(db,
          { ownerPreparation: true }), { transactional: true }],
        ['tenant_outreach_scheduler', db => require('../services/tenantOutreachScheduler').ensureSchedulerSchema(db.query.bind(db)),
          { transactional: true }],
        ['pending_comment_publish', db => db.query(`ALTER TABLE pending_comments
          ADD COLUMN IF NOT EXISTS posted_at TIMESTAMPTZ`), { transactional: true }],
        ['scout_agent_queue', db => require('../leadgen').prepareRuntimeSchema(db),
          { transactional: true }],
        ['max_cal_queue', db => prepareMaxCalQueue(db), { transactional: true }],
        ['paige_pending_comments', db => require('../paigeAgent').ensurePendingCommentsLinkedInColumns(db),
          { transactional: true }],
        ['analytics_agent', db => require('../analyticsAgent').ensureSchema(db),
          { transactional: true }],
        ['vera_last_review', db => db.query(`ALTER TABLE companies
          ADD COLUMN IF NOT EXISTS last_review_check TIMESTAMPTZ`), { transactional: true }],
        ['setter_handoff', db => require('../setterHandoffAgent').ensureSetterQueueColumns(db),
          { transactional: true }],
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
