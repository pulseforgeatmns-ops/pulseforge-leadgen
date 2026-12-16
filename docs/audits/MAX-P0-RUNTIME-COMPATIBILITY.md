# MAX-P0 runtime compatibility review

Review `XMMGm1sf5Y3iMqS1YGxwsB` covers draft #1331 at `04a0b07ad9ba1035f456db0ba3b9893f55f68975`. Line numbers below refer to that revision, before the queue and setter helpers moved. The 95 managed-schema checks span 85 files. Thirteen enclosing functions contain direct write or sequence operations. Referenced migrations and helper calls are owner responsibilities where they create or upgrade schema.

## How to use the inventory

* **Owner setup** means the existing initializer or a nested schema helper owns the DDL. The web login never receives the owner connection. Review the helper's data effects before a separately authorized operation.
* **Feature migration** means the named lazy initializer or its existing migration is an offline prerequisite if that feature is used. The common initializer does not turn on optional features. Reconcile installed objects and columns with the enabled paths. A missing dependency on an active path blocks transition.
* The other rows describe the split between setup, runtime repair and verification. The catalog cannot establish feature usage. Keep the dedicated Signal path and Atlas C/D/E offline review authority separate. No Atlas execution, worker or publishing control changes are part of this review.

## Before and after

The original restricted PostgreSQL 18.7 probes returned SQLSTATE `42501` on lifecycle insert, spreadsheet suppression reads and inserts, six SHARE ROW EXCLUSIVE locks and claim reads and inserts. The absent-role planner missed PUBLIC table access. The original managed path skipped maintenance together with DDL. The [PostgreSQL suite](../../test/databaseRuntimePostgres.test.js) and [compatibility cases](../../test/helpers/runtimeCompatibility.cjs) compare negative controls, corrected operations and rollback in a disposable database. The synthetic schema does not establish the production object inventory.

## Review by site

| # | Original path and line | Entry point | Disposition |
|---|---|---|---|
| 1 | `analyticsAgent.js#46` | `ensureSchema` | Feature migration |
| 2 | `analyticsAgent.js#101` | `ensureBufferMetricsSchema` | Feature migration |
| 3 | `calBatchAgent.js#226` | `ensureCallDispositionSchema` | Owner setup |
| 4 | `dbClient.js#10` | `ensurePendingCommentPublishSchema` | Feature migration |
| 5 | `leadgen.js#2957` | `ensureSetterQueueColumns` | Feature migration |
| 6 | `leadgen.js#2979` | `ensureCompanyColumns` | Feature migration |
| 7 | `leadgen.js#2994` | `ensureScoutQueue` | Owner installs table and index. Each refresh still ranks duplicates per client, deletes only redundant rows and normalizes fields and thresholds. |
| 8 | `maxAgent.js#2377` | `ensureCalQueueTable` | Reconcile cal_queue with the owner call disposition setup before use. |
| 9 | `middleware/auth.js#19` | `ensureUsersTable` | Owner installs columns. Authentication keeps the NULL-only email repair. |
| 10 | `packages/capabilities/contentGeneration/SocialContentStore.js#173` | `ensureSocialContentArtifactsTable` | Owner installs artifact schema before use. Runtime normalizes legacy publication state. |
| 11 | `packages/capabilities/discovery/PostgresDiscoveryProfileStore.js#269` | `ensureDiscoveryProfileSchema` | Feature migration |
| 12 | `packages/capabilities/paigeOrganicSocial/store.js#79` | `ensureOrganicSocialSchema` | Feature migration |
| 13 | `packages/capabilities/playbook/PostgresClientPlaybookStore.js#265` | `ensureClientPlaybookSchema` | Feature migration |
| 14 | `packages/knowledge/dualWrite/flightRecorder.js#15` | `ensureDualWriteSchema` | Owner setup · `2026-07-26-knowledge-dual-write.sql` |
| 15 | `packages/knowledge/repositories/ensureKnowledgeSchema.js#14` | `ensureKnowledgeSchema` | Owner setup · `2026-07-26-knowledge-graph-persistent.sql` |
| 16 | `packages/max/scoutAcquisition/AcquisitionState.js#176` | `ensureTable` | Feature migration |
| 17 | `packages/mission-engine/PostgresMissionStore.js#297` | `ensureMissionSchema` | Feature migration |
| 18 | `packages/penny-paid-acquisition/accountResolution.js#10` | `ensureAdAccountsSchema` | Feature migration |
| 19 | `packages/scout/memory/MemoryStore.js#204` | `ensureTables` | Feature migration |
| 20 | `packages/signal-v1/storage/ensureSignalSchema.js#12` | `ensureSignalSchema` | Owner prepares shared Signal. The separate pool keeps its independent initialization. · `2026-10-04-signal-v1-market-observations.sql`, `2026-10-04-signal-v1-research-candidates.sql`, `2026-10-04-signal-v1-research.sql`, `2026-10-04-signal-v1.sql`, `2026-10-05-signal-v1-prospective-shadow.sql`, `2026-10-07-signal-v1-prospective-persistence.sql` |
| 21 | `paigeAgent.js#2876` | `ensurePendingCommentsLinkedInColumns` | Feature migration |
| 22 | `routes/api.js#83` | `ensureProspectSetterAssignmentSchema` | Feature migration |
| 23 | `routes/api.js#97` | `ensureAgentLogStatusSchema` | Feature migration |
| 24 | `routes/api.js#113` | `ensureLinkedInSlotTestSchema` | Feature migration |
| 25 | `routes/client.js#91` | `ensureClientsTable` | Owner prepares clients and enabled_agents through client architecture. |
| 26 | `routes/cron.js#492` | `handlePulseHealthCron` | Owner prepares monitor_state before use. The existing snapshot INSERT is outside the DDL guard. |
| 27 | `routes/setter.js#105` | `ensureSetterSchema` | The shared setter helper runs schema setup offline and retains Scout setter row repair on startup and access. |
| 28 | `scoutExpansion.js#52` | `ensureScoutExpansionTables` | Owner setup |
| 29 | `services/acquisitionKnowledgePersistence.js#36` | `ensureAcquisitionKnowledgeSchema` | Owner prepares acquisition knowledge before use. Retain both blank-state repairs. |
| 30 | `services/acquisitionMissionOutboundPersistence.js#90` | `ensureOutboundExecutionSchema` | Feature migration |
| 31 | `services/acquisitionMissionPersistence.js#80` | `ensureAcquisitionMissionSchema` | Feature migration |
| 32 | `services/acquisitionMissionPersistence.js#172` | `ensureObserveReactionSchema` | Feature migration |
| 33 | `services/acquisitionMissionPersistence.js#260` | `ensureOutcomeLearningSchema` | Feature migration |
| 34 | `services/acquisitionMissionPersistence.js#949` | `ensureExecutionAuditSchema` | Feature migration |
| 35 | `services/acquisitionProspectOperationalization.js#225` | `ensureOperationalizationSchema` | Feature migration |
| 36 | `services/aicPersistence.js#12` | `ensureAicPersistenceSchema` | Feature migration |
| 37 | `services/commandDeckPriority.js#14` | `ensureTable` | Feature migration |
| 38 | `services/emmettOutboundPersistence.js#10` | `ensureEmmettOutboundSchema` | Feature migration |
| 39 | `services/emmettTenantMailboxCapacity.js#76` | `applyCapacitySchema` | Feature migration |
| 40 | `services/operatorScorecardPersistence.js#10` | `ensureOperatorScorecardSchema` | Feature migration |
| 41 | `services/preparedCadenceAnnotationPersistence.js#18` | `ensurePreparedCadenceAnnotationSchema` | Feature migration |
| 42 | `services/registration.js#257` | `ensureRegistrationSchema` | Owner initializes tenant workspace, columns and defaults. Registration retains NULL-only verification repair. |
| 43 | `services/studioSubstralPersistence.js#11` | `ensureStudioSubstralSchema` | Feature migration · `2026-09-30-studio-substral-pf-001.sql` |
| 44 | `services/tenantMailbox.js#1054` | `ensureTenantMailboxSchema` | Owner setup |
| 45 | `services/tenantOutreachScheduler.js#190` | `applySchedulerSchema` | Feature migration |
| 46 | `services/tenantWorkspace.js#438` | `ensureTenantWorkspaceSchema` | Owner setup |
| 47 | `services/websiteOpportunityPersistence.js#7` | `ensureWebsiteOpportunitySchema` | Feature migration · `2026-09-24-spec-web-001-website-opportunity.sql` |
| 48 | `setterHandoffAgent.js#16` | `ensureSetterQueueColumns` | Feature migration |
| 49 | `utils/acquisitionTargetsSchema.js#4` | `ensureAcquisitionTargetsSchema` | Feature migration |
| 50 | `utils/agentActionsSchema.js#4` | `ensureAgentActionsTable` | Owner setup |
| 51 | `utils/agentLessons.js#20` | `ensureAgentLessonsSchema` | Feature migration |
| 52 | `utils/agentObservability.js#67` | `ensureAgentObservabilitySchema` | Feature migration |
| 53 | `utils/anchorPortalSchema.js#442` | `ensureAnchorPortalSchema` | Owner upgrades portal. Runtime checks the upgrade without seeding. |
| 54 | `utils/aoCommunicationIdentitySchema.js#9` | `ensureAoCommunicationIdentitySchemaOnce` | Feature migration · `2026-10-06-ao-mailbox-001.sql` |
| 55 | `utils/aoCrmSchema.js#14` | `ensureAoCrmSchemaOnce` | Owner setup · `2026-09-28-ao-crm-001.sql`, `2026-09-29-ao-followup-001.sql`, `2026-09-30-ao-workflow-002-flags.sql`, `2026-10-06-ao-flag-inbox-001.sql`, `2026-10-06-ao-flag-inbox-002-conversation.sql`, `2026-10-07-max-spreadsheet-reliability.sql` |
| 56 | `utils/aoDispositionSchema.js#12` | `ensureAoDispositionSchemaOnce` | Owner setup · `2026-10-05-ao-queue-dead-001.sql` |
| 57 | `utils/aoFieldSchema.js#46` | `ensureAoFieldSchemaOnce` | Owner prepares AO tables. Runtime repairs completed active sessions. |
| 58 | `utils/aoProspectRoutingSchema.js#14` | `ensureAoProspectRoutingSchemaOnce` | Owner setup · `2026-09-22-ao-prospect-routing.sql` |
| 59 | `utils/aoRosterSchema.js#14` | `ensureAoRosterSchemaOnce` | Owner setup · `2026-10-05-ao-roster-reassign-001.sql` |
| 60 | `utils/apiSpendControl.js#39` | `ensureApiUsageSchema` | Owner applies spend schema. Runtime checks accounting availability. · `2026-10-14-api-usage-control.sql`, `2026-12-03-bouncer-api-spend.sql`, `2026-12-09-paige-openai-api-spend.sql` |
| 61 | `utils/businessNameShort.js#85` | `ensureBusinessNameShortColumns` | Feature migration |
| 62 | `utils/callDispositions.js#214` | `ensureCallDispositionSchema` | Owner prepares the legacy call schema. Runtime still detects the controlled phase and cannot enable it. |
| 63 | `utils/canonicalVerticals.js#169` | `ensureCanonicalVerticalConstraint` | Owner setup |
| 64 | `utils/canonicalVerticals.js#197` | `ensureProspectsCanonicalVerticalConstraint` | Feature migration |
| 65 | `utils/clientContext.js#120` | `ensureClientArchitectureOnce` | Owner installs constraints and resets the sequence. Runtime retains seeds and client backfills, including the fixed NULL activity repair. |
| 66 | `utils/clientContext.js#440` | `ensureProspectStatusConstraint` | Runtime normalizes legacy prospect statuses. Owner manages the constraint. |
| 67 | `utils/closerSchema.js#6` | `ensureCloserSchema` | Owner setup |
| 68 | `utils/cogSchema.js#44` | `ensureCogSchema` | Feature migration |
| 69 | `utils/emailEventIdentitySchema.js#7` | `ensureSenderIdentityEventSchema` | Feature migration |
| 70 | `utils/emailVerificationSchema.js#4` | `ensureEmailVerificationColumns` | Owner repairs NULL verifier status before enforcing NOT NULL. Runtime only appends log entries. |
| 71 | `utils/emmettAutosend.js#81` | `applyEmmettAutosendSchema` | Owner seeds warmup and the one-time migration marker. Runtime reads limits without seed access. |
| 72 | `utils/healthSchema.js#4` | `ensureHealthSchema` | Feature migration |
| 73 | `utils/icpScoring.js#49` | `ensureIcpScoreHistoryTable` | Owner setup |
| 74 | `utils/lifecycleSchema.js#29` | `applyLifecycleSchema` | Owner setup |
| 75 | `utils/linkedinScoutSchema.js#4` | `ensureLinkedInScoutSchema` | Feature migration |
| 76 | `utils/maxAttentionSchema.js#13` | `ensureMaxAttentionSchemaOnce` | Owner setup · `2026-10-05-max-reliability-attention.sql` |
| 77 | `utils/maxConversationMemorySchema.js#11` | `ensureMaxConversationMemorySchemaOnce` | Owner installs memory. Required columns are checked and tenant-scoped lazy upserts remain available. · `2026-10-06-max-conversation-memory.sql` |
| 78 | `utils/maxDecisionExecutionSchema.js#13` | `ensureMaxDecisionExecutionSchemaOnce` | Owner setup · `2026-10-05-max-reliability-decision-execution.sql` |
| 79 | `utils/maxStateIngestionSchema.js#12` | `ensureMaxStateIngestionSchemaOnce` | Owner setup · `2026-10-05-max-reliability-state-ingestion.sql` |
| 80 | `utils/maxVoiceSchema.js#12` | `ensureMaxVoiceSchemaOnce` | Owner setup · `2026-10-06-max-voice-recordings.sql` |
| 81 | `utils/miraSchema.js#4` | `ensureMiraSchema` | Owner creates Mira tables. Runtime still repairs unbound daily anchors. |
| 82 | `utils/missionBoundCrmSchema.js#11` | `ensureMissionBoundCrmSchema` | Feature migration |
| 83 | `utils/openSignalGate.js#75` | `ensureOpenSignalSchema` | Feature migration |
| 84 | `utils/placesCostAttribution.js#367` | `ensurePlacesAttributionSchema` | Owner setup |
| 85 | `utils/prospeoBreaker.js#9` | `ensureUsageTable` | Feature migration |
| 86 | `utils/publishPipeline.js#39` | `ensurePendingCommentPublishSchema` | Feature migration |
| 87 | `utils/scoutLock.js#11` | `ensureScoutLockTable` | Owner setup |
| 88 | `utils/scoutPersonalizationEvidence.js#347` | `ensureScoutPersonalizationSchema` | Feature migration |
| 89 | `utils/scoutSkipLog.js#13` | `ensureScoutSkipLogTable` | Feature migration |
| 90 | `utils/scoutUnenrichedSchema.js#4` | `ensureScoutUnenrichedTable` | Owner setup |
| 91 | `utils/setterVisibility.js#66` | `ensureSetterVisibilitySchema` | Owner setup |
| 92 | `utils/studioSubstralScoutSchema.js#8` | `ensureStudioSubstralScoutSchema` | Feature migration |
| 93 | `utils/tieredEnrichmentSchema.js#6` | `ensureTieredEnrichmentSchema` | Feature migration |
| 94 | `utils/usersRoleConstraint.js#59` | `refreshUsersRoleConstraint` | Owner setup |
| 95 | `veraAgent.js#46` | `ensureSchema` | Feature migration |
