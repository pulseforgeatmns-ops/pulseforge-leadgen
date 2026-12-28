# 005W runtime reconciliation

**Partial. Repository NO-GO. Production NO-GO.** Three reproduced failures remain. The tests that characterize them pass when they observe the failure. They cannot count as functional acceptance.

The isolated branch `feat/living-workspace-runtime-authority-005w` has release parent `fe621bb9fe235c9cfbeb25bf25089acfd9a0e9e0` and 005V parent `485abca5260cb86f7b3df83da6aaa0268222e8e4`. Both remote heads matched before integration. The merge base was `8b9527c1dfaaa8923fc995b45647c0127ee2214d`. No source branch changed. 67 files had conflicts across 81 regions. The matrices below cover all 79 common paths, 57 recovery phases and the full diff.

## Failures that block acceptance

1. A verified synthetic Prospeo response reaches `scripts/promoteUnenriched.js`. The prospect insert commits before line 524 tries DELETE on `scout_unenriched`. The release role receives 42501. Repeating the promotion reaches the existing prospect update, then the DELETE at line 512 fails too. One verified prospect and the source queue row survive both attempts. This permits repeated enrichment costs. Resolve the approved terminal queue disposition and its transaction boundary before resuming this worker. Do not infer DELETE authority from CRM write permission.
2. In the separate minimal Scout fixture the release relation grants allow research mission installation and grant preview. `services/scoutResearchOnlyGrant.js` liveBindings at line 191 requires FOR SHARE on `anchor_email_quarantines`. PostgreSQL requires UPDATE privilege on a column to take this lock. Release grants SELECT only. Grant installation rolls back with 42501 and zero grants, cycles or spend. Preserve permanent quarantine and the lock. Approval and verification of a constrained lock operation are outstanding. This test uses the release inventory against the subset of installed relations, omits unrelated outbound lifecycle INSERT because its columns are absent, and never claims full runtime preflight on that fixture. Full preflight runs separately.
3. The authenticated Max evaluator writes the decision before the action intent. An owner-installed synthetic constraint on the first decision write yields HTTP 500 with zero decision rows and successful retry after removal. Moving the fault to intent insertion yields HTTP 500 but leaves the decision committed. A repeat is classified duplicate, has no persisted intent and does not report EXECUTED. The existing service does not supply a single transaction across the stores. Recovery needs a reviewed atomicity or reconciliation decision that preserves one-use effects and receipt truth. No new execution behavior was added.

## Authority and operational evidence

The release entry point `scripts/database/start-runtime.cjs` verifies the shared pool before server import. `utils/runtimeSchema.js` and the server assertion retain pool identity. The catalog, runtime-role, runtime-operations, runtime-policy and runtime-grants files are unchanged. Offline initialization stays in `scripts/database/initialize.cjs`. Release routines still own Scout deduplication and activity backfill. Owner preparation in `scripts/prepareRuntimeSchema005d.js` retains role checks, advisory lock 20261216/5, transaction clients, durable receipts and linked retries. Owner preparation and checked runtime operate in separate processes. PF_PREPARED_RUNTIME_SCHEMA remains a catalog-check mode and supplies no authentication. The 005G fixture remains disposable. No policy union or production grant change occurred.

The release database test provisions the existing policy in a fresh synthetic database before creating the protected domain. The same checked API login passes verifyRuntime after all four migrations in persistence, authority, session snapshot and challenge order. No protected column access or membership in the owner, key, challenge or gateway roles is observed. Prepared Express also checks protected functions and direct denials. The separate gateway suites cover signed, one-use evidence, immutable history, cross-instance session changes and review-only receipts. Issuer and gateway remain off. 004G, AMO, outbound hold, operational alerts and interim retention remain in force.

### SQL and grant evidence

S, I, U and D mean SELECT, INSERT, UPDATE and DELETE. Release rights are policy ceilings. Requirements describe exercised SQL, without claiming every granted column was necessary. The fixture column refers to runtimePrivileges005g.sql. The 005W database tests use the actual release role, with no fixture grants added. See test/helpers/runtimeAuthority005w.js and test/databaseRuntimePostgres.test.js for stimuli, row assertions and controlled fault placement.

| Caller and operation | Release | Fixture | Evidence and limit |
|---|---|---|---|
| reserveApiCall / settleApiCall | api_spend_policies S and api_usage_events SIU available | policy S, ledger S and named I/U | Advisory lock, policy and totals read, reservation I and conditional status, cost, usage, HTTP, model and finish U. Paused and exhausted daily request limits prevent transport. |
| legacyTextSearch, legacyPlaceDetails, v1SearchText, v1PlaceDetails, geocodeAddress / recordPlacesRequest | places_api_requests SI and owned sequence USAGE | S and 32 named I columns plus sequence USAGE | Three stub attempts per endpoint. Mission-correlated ledger and attribution 200/503/200. Legacy thrown responses settle uncertain, returned v1/geocode HTTP errors settle error. 005V also shows strict attribution denial after settlement. No request-level deduplication guarantee. |
| enrichProspects.run / meteredHunterDomainSearch | companies S, prospects SU, agent_log SI, ledger SIU available | same operations with limited log reads | Tenant 1 synthetic HTTP failure then success. Phone update, failed and successful audit by prospect. Six-case Hunter spend suite also ran. No claim of exhaustive alternate Hunter callers. |
| enrichWithProspeo / runEnrichmentChain / promoteRecord | api_usage SIU, agent_log SI, companies and prospects SIU, scout_unenriched SIU | quota api/day/count SI and count U, log I and id/ran_at S, companies SU, prospects SIU, no scout_unenriched | Failure then success counts two quota calls. Method audit, company and verified prospect insert and replay tested. Verification response stubbed. No dedicated dollar settlement here. Queue DELETE blocked. No proof for every rate-limit branch. |
| tieredEnrichmentAgent.processProspect / persistOutcome / upsertManualQueue | prospects SU and enrichment_manual_queue SIU available | prospects SU, no manual queue | Two incomplete bucket A attempts, one open queue record. Status, tier, checked time and provenance U, queue conflict key client_id/prospect_id. Full website, company and verifier branches remain unverified. |
| scoutUnenrichedEnrichmentAgent.run | scout_unenriched SU and agent_log I available | no scout_unenriched, log I | Stub promotion failure then unresolved retry, two retry_unenriched audits. No scheduler enabled. |
| installResearchMission / installResearchOnlyGrant | scout_research_missions SI plus lock column, quarantine S | neither | Restricted mission I, preview and lock denial in scoutResearchCandidateAccountingPostgres. Owner fixture separately covers research candidates, ticket parking, spend and receipts. Restricted cycle and candidate completion blocked. |
| resolveMaxOperationalScope / evaluateDecision / receipt | users, clients, session, prospects, companies, ao_prospect_activity and max_open_expectations reads available | core reads, no Max expectations | Real login cookies, selected tenant 10, admin evaluation, manager replay, anonymous denial, tenant 11 selector refusal, stale manager demotion denial. Expectation seeded as owner. Existing scoped resolution suite exercises state updates separately. |
| PostgresDecisionStore / attention sync | max_operational_decisions, max_operational_action_intents, max_ao_follow_up_tasks and max_attention_items SIU | none | Decision and intent conflict writes, scoped receipt read, one AO task and one attention row. No independent audit table is inferred. Class A follow-up only. Approval-required and prohibited cases tested in maxDecisionExecution. Mid-write retry blocked as above. |

The two historical blockers remain. The June 22 Closer status choice requires the operator. The June 23 LinkedIn slot test lacks an authoritative pending_comments predecessor. Synthetic prerequisite tables do not establish historical replay. No historical migration was edited.

## Reproduction

Disposable PostgreSQL 18.7 with local binaries on PATH and their library directory on LD_LIBRARY_PATH. Use Bash in each checkout with installed dependencies. Runs overlap and should not be totaled.

```bash
# All three trees, 198 passed, 8 failed, 1 cancelled on each
node --test --test-concurrency=4 test/{maxOperationalAuthorization,maxExpectationVerificationPostgres,scoutBoundedResearchAuthorityPostgres,paigeModelSelection,atlasArtifactStorePostgres,crmEmailProvenance,signalHistoricalStats,governedOutboundContextInvariant,commandDeckOperatorBrief,placesCostAttribution,tieredEnrichment,clientContextSeed,aoCommunicationIdentity}.test.js packages/acquisition-mission/tests/spec071ExecuteOutbound.test.js
# All three trees, 106/106 on each
node --test --test-concurrency=4 test/{maxDecisionExecution,maxStateDecision,maxUnderstandingDecisionBoundary,maxDecisionReceiptTruth,sessionLifecycle}.test.js
# Candidate 145/145. On 005V omit the final release-only alerts file, 142/142
node --test --test-concurrency=4 test/runtime*Recovery005*.test.js test/preparedRuntimeSchema005d.test.js test/livingWorkspace{PresentationBrowser,AuthenticatedGatewayPg18,ProtectedGatewayPg18,IssuerPg18Compatibility}.test.js test/{hunterSpendPostgres005m,prospeoRuntimeGrant005o,runtimePlacesTerminalGrant005v,maxOperationalAuthorization}.test.js packages/max/operator/tests/operationalAlerts.test.js
# Release 20/20
node --test --test-concurrency=4 test/databaseRuntimePostgres.test.js packages/max/operator/tests/operationalAlerts.test.js
# Candidate 29/29 including two incomplete-operation characterizations
node --test --test-concurrency=4 test/databaseRuntimePostgres.test.js
# Candidate 49/49 before adding the restricted Scout denial case
node --test --test-concurrency=4 test/{maxSignalIngestionPostgres005m,scoutCandidateTicketsPostgres,scoutCandidateEnrichmentHandoffPostgres,scoutResearchCandidateAccountingPostgres,scoutUnenrichedEnrichmentAgent,scoutResearchContinuityPostgres,maxP005PackageEDriverPostgres,maxP005PackageFGovernancePostgres}.test.js
# Candidate 7/7 including restricted Scout denial
node --test --test-concurrency=4 test/scoutResearchCandidateAccountingPostgres.test.js
```

The failure lists match after timing removal. Seven SPEC-071 outbound cases fail along with clientContextSeed. AO mailbox setup cancels one case. No new failure in the matched runs. Prior SPEC-118, 46 AMO, five Scout, mission, Signal and psql ENOENT reports remain separately unclosed. No exhaustive platform rerun or hosted CI claim. The browser suite exercised the existing Command Deck at desktop and tablet sizes. All 20 recovery files ran with no skips. The first discardable run exposed Setter reaching the default pool on prepared reads. Restricting shared prerequisites to the actual shared pool fixed it and the full set passed.

No production actions were performed. Production role transition, private infrastructure, key custody, recovery demonstration, authorized migration and release, final retention policy and independent P0 clearance remain outstanding.

## Reconciliation of all 79 shared paths

Intersection of changes from 8b9527c1 to each parent. Manual indicates a conflict resolution. Automatic indicates a clean three-way merge. Each line identifies the release guard or delegated owner retained alongside 005V.

| Path | Merge | Treatment |
|---|---|---|
| `analyticsAgent.js` | Manual | Retain `if (require('./utils/runtimeSchema').managedSchema()) return;` and 005V prepared checks. |
| `calBatchAgent.js` | Manual | Retain `if (require('./utils/runtimeSchema').managedSchema()) return;` and 005V prepared checks. |
| `dbClient.js` | Automatic | Retain `if (require('./utils/runtimeSchema').managedSchema()) return Promise.resolve();` and 005V prepared checks. |
| `leadgen.js` | Manual | Keep prepared index check and delegate queue creation and controlled deduplication to scoutQueueSchema. |
| `maxAgent.js` | Manual | Retain `if (require('./utils/runtimeSchema').managedSchema()) return;` and 005V prepared checks. |
| `middleware/auth.js` | Manual | Keep runtime email backfill and use owner client for role constraint changes. |
| `packages/capabilities/contentGeneration/SocialContentStore.js` | Manual | Retain `if (require('../../../utils/runtimeSchema').managedSchema()) return normalizeLegacyPublications(db);` and 005V prepared checks. |
| `packages/capabilities/discovery/PostgresDiscoveryProfileStore.js` | Automatic | Retain `if (require('../../../utils/runtimeSchema').managedSchema()) return;` and 005V prepared checks. |
| `packages/capabilities/paigeOrganicSocial/store.js` | Manual | Retain `if (require('../../../utils/runtimeSchema').managedSchema()) return;` and 005V prepared checks. |
| `packages/capabilities/playbook/PostgresClientPlaybookStore.js` | Automatic | Retain `if (require('../../../utils/runtimeSchema').managedSchema()) return;` and 005V prepared checks. |
| `packages/max/scoutAcquisition/AcquisitionState.js` | Automatic | Retain `if (require('../../../utils/runtimeSchema').managedSchema()) return;` and 005V prepared checks. |
| `packages/mission-engine/PostgresMissionStore.js` | Manual | Retain `if (require('../../utils/runtimeSchema').managedSchema()) return;` and 005V prepared checks. |
| `packages/penny-paid-acquisition/accountResolution.js` | Automatic | Retain `if (require('../../utils/runtimeSchema').managedSchema()) return;` and 005V prepared checks. |
| `packages/scout/memory/MemoryStore.js` | Automatic | Retain `if (require('../../../utils/runtimeSchema').managedSchema()) return;` and 005V prepared checks. |
| `packages/signal-v1/storage/ensureSignalSchema.js` | Automatic | Preserve shared pool guard and six owner migrations. |
| `paigeAgent.js` | Manual | Retain `if (require('./utils/runtimeSchema').managedSchema()) return;` and 005V prepared checks. |
| `routes/api.js` | Manual | Keep managed guard on three helpers, prepare using supplied owner client and retain invalidation hooks. |
| `routes/client.js` | Automatic | Retain `if (require('../utils/runtimeSchema').managedSchema()) return;` and 005V prepared checks. |
| `routes/cron.js` | Manual | Check monitor_state in prepared mode. Skip DDL for verified pool. |
| `routes/setter.js` | Manual | Delegate to utils/setterSchema.js and pass through the transaction client and owner options. |
| `scoutExpansion.js` | Manual | Retain `if (require('./utils/runtimeSchema').managedSchema()) return;` and 005V prepared checks. |
| `server.js` | Manual | Keep checked pool assertion and agentActionsSchema. Add prepared catalog check and challenge invalidation on logout. |
| `services/acquisitionKnowledgePersistence.js` | Manual | Preserve runtime knowledge backfill and owner transaction. |
| `services/acquisitionMissionOutboundPersistence.js` | Manual | Retain `if (require('../utils/runtimeSchema').managedSchema()) return;` and 005V prepared checks. |
| `services/acquisitionMissionPersistence.js` | Manual | Retain `if (require('../utils/runtimeSchema').managedSchema()) return;` and 005V prepared checks. |
| `services/acquisitionProspectOperationalization.js` | Manual | Retain `if (require('../utils/runtimeSchema').managedSchema()) return;` and 005V prepared checks. |
| `services/aicPersistence.js` | Manual | Retain `if (require('../utils/runtimeSchema').managedSchema()) return;` and 005V prepared checks. |
| `services/commandDeckPriority.js` | Manual | Retain `if (require('../utils/runtimeSchema').managedSchema()) return;` and 005V prepared checks. |
| `services/emmettOutboundPersistence.js` | Manual | Retain `if (require('../utils/runtimeSchema').managedSchema()) return;` and 005V prepared checks. |
| `services/emmettTenantMailboxCapacity.js` | Automatic | Retain `if (require('../utils/runtimeSchema').managedSchema()) return;` and 005V prepared checks. |
| `services/operatorScorecardPersistence.js` | Manual | Retain `if (require('../utils/runtimeSchema').managedSchema()) return;` and 005V prepared checks. |
| `services/preparedCadenceAnnotationPersistence.js` | Manual | Retain `if (require('../utils/runtimeSchema').managedSchema()) return;` and 005V prepared checks. |
| `services/registration.js` | Manual | Keep user reconciliation for both restricted and prepared reads. |
| `services/tenantMailbox.js` | Manual | Retain `if (require('../utils/runtimeSchema').managedSchema()) return;` and 005V prepared checks. |
| `services/tenantOutreachScheduler.js` | Automatic | Retain `if (require('../utils/runtimeSchema').managedSchema()) return;` and 005V prepared checks. |
| `services/tenantWorkspace.js` | Manual | Retain `if (require('../utils/runtimeSchema').managedSchema()) return;` and 005V prepared checks. |
| `services/websiteOpportunityPersistence.js` | Manual | Retain `if (require('../utils/runtimeSchema').managedSchema()) return;` and 005V prepared checks. |
| `setterHandoffAgent.js` | Manual | Retain `if (require('./utils/runtimeSchema').managedSchema()) return;` and 005V prepared checks. |
| `utils/acquisitionTargetsSchema.js` | Manual | Retain `if (require('./runtimeSchema').managedSchema()) return;` and 005V prepared checks. |
| `utils/agentLessons.js` | Manual | Retain `if (require('./runtimeSchema').managedSchema()) return Promise.resolve();` and 005V prepared checks. |
| `utils/agentObservability.js` | Manual | Keep operational alert dispatcher and add schema checks on injected client. |
| `utils/anchorPortalSchema.js` | Manual | Keep managed upgrade verification and owner migration checks. |
| `utils/aoCommunicationIdentitySchema.js` | Manual | Retain `if (require('./runtimeSchema').managedSchema()) return;` and 005V prepared checks. |
| `utils/aoCrmSchema.js` | Manual | Retain `if (require('./runtimeSchema').managedSchema()) return;` and 005V prepared checks. |
| `utils/aoDispositionSchema.js` | Manual | Retain `if (require('./runtimeSchema').managedSchema()) return;` and 005V prepared checks. |
| `utils/aoFieldSchema.js` | Manual | Keep managed session normalization plus transactional roster and field migrations. |
| `utils/aoProspectRoutingSchema.js` | Manual | Retain `if (require('./runtimeSchema').managedSchema()) return;` and 005V prepared checks. |
| `utils/aoRosterSchema.js` | Manual | Retain `if (require('./runtimeSchema').managedSchema()) return;` and 005V prepared checks. |
| `utils/apiSpendControl.js` | Manual | Keep release ledger assertion and owner preparation independent of cache. |
| `utils/businessNameShort.js` | Manual | Retain `if (require('./runtimeSchema').managedSchema()) return Promise.resolve();` and 005V prepared checks. |
| `utils/callDispositions.js` | Manual | Retain `if (require('./runtimeSchema').managedSchema()) return { phase3d: await isPhase3dSetterSchemaPresent(db) };` and 005V prepared checks. |
| `utils/canonicalVerticals.js` | Manual | Retain `if (require('./runtimeSchema').managedSchema()) return;` and 005V prepared checks. |
| `utils/clientContext.js` | Manual | Keep shared-pool tenant backfills and activity function. Owner sequence restart stays transactional. |
| `utils/closerSchema.js` | Manual | Retain `if (require('./runtimeSchema').managedSchema()) return;` and 005V prepared checks. |
| `utils/cogSchema.js` | Manual | Retain `if (require('./runtimeSchema').managedSchema()) return;` and 005V prepared checks. |
| `utils/emailEventIdentitySchema.js` | Manual | Retain `if (require('./runtimeSchema').managedSchema()) return;` and 005V prepared checks. |
| `utils/emailVerificationSchema.js` | Manual | Retain `if (require('./runtimeSchema').managedSchema()) return;` and 005V prepared checks. |
| `utils/emmettAutosend.js` | Automatic | Retain `if (require('./runtimeSchema').managedSchema()) return;` and 005V prepared checks. |
| `utils/healthSchema.js` | Manual | Retain `if (require('./runtimeSchema').managedSchema()) return;` and 005V prepared checks. |
| `utils/icpScoring.js` | Manual | Retain `if (require('./runtimeSchema').managedSchema()) return;` and 005V prepared checks. |
| `utils/lifecycleSchema.js` | Manual | Retain `if (require('./runtimeSchema').managedSchema()) return;` and 005V prepared checks. |
| `utils/linkedinScoutSchema.js` | Manual | Retain `if (require('./runtimeSchema').managedSchema()) return;` and 005V prepared checks. |
| `utils/maxAttentionSchema.js` | Manual | Retain `if (require('./runtimeSchema').managedSchema()) return;` and 005V prepared checks. |
| `utils/maxDecisionExecutionSchema.js` | Manual | Retain `if (require('./runtimeSchema').managedSchema()) return;` and 005V prepared checks. |
| `utils/maxStateIngestionSchema.js` | Manual | Retain `if (require('./runtimeSchema').managedSchema()) return;` and 005V prepared checks. |
| `utils/miraSchema.js` | Manual | Keep runtime anchor backfill and owner DDL on injected client. |
| `utils/missionBoundCrmSchema.js` | Manual | Retain `if (require('./runtimeSchema').managedSchema()) return Promise.resolve();` and 005V prepared checks. |
| `utils/openSignalGate.js` | Manual | Retain `if (require('./runtimeSchema').managedSchema()) return;` and 005V prepared checks. |
| `utils/placesCostAttribution.js` | Manual | Retain `if (require('./runtimeSchema').managedSchema()) return;` and 005V prepared checks. |
| `utils/prospeoBreaker.js` | Manual | Retain `if (require('./runtimeSchema').managedSchema()) return;` and 005V prepared checks. |
| `utils/publishPipeline.js` | Automatic | Retain `if (require('./runtimeSchema').managedSchema()) return Promise.resolve();` and 005V prepared checks. |
| `utils/scoutLock.js` | Manual | Retain `if (require('./runtimeSchema').managedSchema()) return;` and 005V prepared checks. |
| `utils/scoutPersonalizationEvidence.js` | Manual | Retain `if (require('./runtimeSchema').managedSchema()) return;` and 005V prepared checks. |
| `utils/scoutSkipLog.js` | Manual | Retain `if (require('./runtimeSchema').managedSchema()) return;` and 005V prepared checks. |
| `utils/scoutUnenrichedSchema.js` | Manual | Retain `if (require('./runtimeSchema').managedSchema()) return;` and 005V prepared checks. |
| `utils/setterVisibility.js` | Manual | Retain `if (require('./runtimeSchema').managedSchema()) return;` and 005V prepared checks. |
| `utils/studioSubstralScoutSchema.js` | Manual | Retain `if (require('./runtimeSchema').managedSchema()) return;` and 005V prepared checks. |
| `utils/tieredEnrichmentSchema.js` | Manual | Retain `if (require('./runtimeSchema').managedSchema()) return Promise.resolve();` and 005V prepared checks. |
| `veraAgent.js` | Manual | Retain `if (require('./utils/runtimeSchema').managedSchema()) return;` and 005V prepared checks. |

## Owner recovery by original phase

Direct overlap uses the recorded entry file. Helpers may affect other phases too, so the full set ran. Each PASS is bounded by the corresponding 005U fixture.

| Phase | Entry | Direct overlap | Recovery test | Result |
|---|---|---|---|---|
| `users` | `middleware/auth.js` / `ensureUsersTable` | Yes | `runtimeUsersRecovery005u.test.js` | PASS |
| `client_architecture` | `utils/clientContext.js` / `ensureClientArchitecture` | Yes | `runtimeClientArchitectureRecovery005u.test.js` | PASS |
| `closer` | `utils/closerSchema.js` / `ensureCloserSchema` | Yes | `runtimeCloserRecovery005u.test.js` | PASS |
| `lifecycle` | `utils/lifecycleSchema.js` / `ensureLifecycleSchema` | Yes | `runtimeLifecyclePlacesOpenRecovery005t.test.js` | PASS |
| `places_attribution` | `utils/placesCostAttribution.js` / `ensurePlacesAttributionSchema` | Yes | `runtimeLifecyclePlacesOpenRecovery005t.test.js` | PASS |
| `signal_v1` | `packages/signal-v1/index.js` / `ensureSignalSchema` | Indirect or unchanged | `runtimeSignalMaxCommunicationRecovery005u.test.js` | PASS |
| `mira` | `utils/miraSchema.js` / `ensureMiraSchema` | Yes | `runtimeMiraTieredRecovery005t.test.js` | PASS |
| `emmett_autosend` | `utils/emmettAutosend.js` / `ensureEmmettAutosendSchema` | Yes | `runtimeRemainingStoreRecovery005s.test.js` | PASS |
| `ao_field` | `utils/aoFieldSchema.js` / `ensureAoFieldSchema` | Yes | `runtimeAoFieldRecovery005u.test.js` | PASS |
| `ao_prospect_routing` | `utils/aoProspectRoutingSchema.js` / `ensureAoProspectRoutingSchema` | Yes | `runtimeAoRoutingCrmRecovery005u.test.js` | PASS |
| `ao_crm` | `utils/aoCrmSchema.js` / `ensureAoCrmSchema` | Yes | `runtimeAoRoutingCrmRecovery005u.test.js` | PASS |
| `tenant_mailbox` | `services/tenantMailbox.js` / `ensureTenantMailboxSchema` | Yes | `runtimeOwnerRecovery005q.test.js` | PASS |
| `ao_communication_identity` | `utils/aoCommunicationIdentitySchema.js` / `ensureAoCommunicationIdentitySchema` | Yes | `runtimeSignalMaxCommunicationRecovery005u.test.js` | PASS |
| `anchor_portal` | `utils/anchorPortalSchema.js` / `ensureAnchorPortalSchema` | Yes | `runtimeAnchorPortalRecovery005u.test.js` | PASS |
| `tenant_workspace` | `services/tenantWorkspace.js` / `ensureTenantWorkspaceSchema` | Yes | `runtimeTenantRegistrationRecovery005q.test.js` | PASS |
| `registration` | `services/registration.js` / `ensureRegistrationSchema` | Yes | `runtimeTenantRegistrationRecovery005q.test.js` | PASS |
| `setter_visibility` | `utils/setterVisibility.js` / `ensureSetterVisibilitySchema` | Yes | `runtimeCachedOwnerRecovery005r.test.js` | PASS |
| `setter` | `routes/setter.js` / `prepareRuntimeSchema` | Yes | `runtimeSetterApiRecovery005u.test.js` | PASS |
| `tiered_enrichment` | `utils/tieredEnrichmentSchema.js` / `ensureTieredEnrichmentSchema` | Yes | `runtimeMiraTieredRecovery005t.test.js` | PASS |
| `api_routes` | `routes/api.js` / `prepareRuntimeSchema` | Yes | `runtimeSetterApiRecovery005u.test.js` | PASS |
| `api_usage` | `utils/apiSpendControl.js` / `ensureApiUsageSchema` | Yes | `runtimeApiUsageRecovery005s.test.js` | PASS |
| `mission_engine` | `packages/mission-engine/PostgresMissionStore.js` / `ensureMissionSchema` | Yes | `runtimeMissionOwnerRecovery005s.test.js` | PASS |
| `acquisition_mission` | `services/acquisitionMissionPersistence.js` / `ensureAcquisitionMissionSchema` | Yes | `runtimeMissionOwnerRecovery005s.test.js` | PASS |
| `acquisition_knowledge` | `services/acquisitionKnowledgePersistence.js` / `ensureAcquisitionKnowledgeSchema` | Yes | `runtimeMissionOwnerRecovery005s.test.js` | PASS |
| `acquisition_execution_audit` | `services/acquisitionMissionPersistence.js` / `ensureExecutionAuditSchema` | Yes | `runtimeMissionOwnerRecovery005s.test.js` | PASS |
| `acquisition_outbound_persistence` | `services/acquisitionMissionOutboundPersistence.js` / `ensureOutboundExecutionSchema` | Yes | `runtimeMissionOwnerRecovery005s.test.js` | PASS |
| `max_state_ingestion` | `utils/maxStateIngestionSchema.js` / `ensureMaxStateIngestionSchema` | Yes | `runtimeSignalMaxCommunicationRecovery005u.test.js` | PASS |
| `max_decision_execution` | `utils/maxDecisionExecutionSchema.js` / `ensureMaxDecisionExecutionSchema` | Yes | `runtimeSignalMaxCommunicationRecovery005u.test.js` | PASS |
| `max_attention` | `utils/maxAttentionSchema.js` / `ensureMaxAttentionSchema` | Yes | `runtimeSignalMaxCommunicationRecovery005u.test.js` | PASS |
| `acquisition_prospect_operationalization` | `services/acquisitionProspectOperationalization.js` / `ensureOperationalizationSchema` | Yes | `runtimeMissionOwnerRecovery005s.test.js` | PASS |
| `health` | `utils/healthSchema.js` / `ensureHealthSchema` | Yes | `runtimeOwnerRecovery005p.test.js` | PASS |
| `linkedin_scout` | `utils/linkedinScoutSchema.js` / `ensureLinkedInScoutSchema` | Yes | `runtimeOwnerRecovery005q.test.js` | PASS |
| `agent_lessons` | `utils/agentLessons.js` / `ensureAgentLessonsSchema` | Yes | `runtimeCachedOwnerComplexRecovery005r.test.js` | PASS |
| `operator_scorecards` | `services/operatorScorecardPersistence.js` / `ensureOperatorScorecardSchema` | Yes | `runtimeOwnerRecovery005p.test.js` | PASS |
| `emmett_outbound` | `services/emmettOutboundPersistence.js` / `ensureEmmettOutboundSchema` | Yes | `runtimeOwnerRecovery005p.test.js` | PASS |
| `command_deck_priority` | `services/commandDeckPriority.js` / `ensureTable` | Yes | `runtimeCachedOwnerRecovery005r.test.js` | PASS |
| `mission_bound_crm` | `utils/missionBoundCrmSchema.js` / `ensureMissionBoundCrmSchema` | Yes | `runtimeCachedOwnerRecovery005r.test.js` | PASS |
| `open_signal` | `utils/openSignalGate.js` / `ensureOpenSignalSchema` | Yes | `runtimeLifecyclePlacesOpenRecovery005t.test.js` | PASS |
| `scout_memory` | `packages/scout/memory/MemoryStore.js` / `createPostgresIntelligenceStore` | Yes | `runtimeRemainingStoreRecovery005s.test.js` | PASS |
| `aic` | `services/aicPersistence.js` / `ensureAicPersistenceSchema` | Yes | `runtimeOwnerRecovery005o.test.js` | PASS |
| `cog` | `utils/cogSchema.js` / `ensureCogSchema` | Yes | `runtimeOwnerRecovery005o.test.js` | PASS |
| `prepared_cadence` | `services/preparedCadenceAnnotationPersistence.js` / `ensurePreparedCadenceAnnotationSchema` | Yes | `runtimeOwnerRecovery005o.test.js` | PASS |
| `scout_skip_log` | `utils/scoutSkipLog.js` / `ensureScoutSkipLogTable` | Yes | `runtimeOwnerRecovery005o.test.js` | PASS |
| `agent_observability` | `utils/agentObservability.js` / `ensureAgentObservabilitySchema` | Yes | `runtimeOwnerRecovery005q.test.js` | PASS |
| `scout_personalization` | `utils/scoutPersonalizationEvidence.js` / `ensureScoutPersonalizationSchema` | Yes | `runtimeRemainingOwnerPreparation005n.test.js` | PASS |
| `prospeo_usage` | `utils/prospeoBreaker.js` / `ensureUsageTable` | Yes | `runtimeOwnerRecovery005o.test.js` | PASS |
| `email_event_identity` | `utils/emailEventIdentitySchema.js` / `ensureSenderIdentityEventSchema` | Yes | `runtimeCachedOwnerRecovery005r.test.js` | PASS |
| `client_playbooks` | `packages/capabilities/playbook/PostgresClientPlaybookStore.js` / `ensureClientPlaybookSchema` | Yes | `runtimeRemainingOwnerPreparation005n.test.js` | PASS |
| `discovery_profiles` | `packages/capabilities/discovery/PostgresDiscoveryProfileStore.js` / `ensureDiscoveryProfileSchema` | Yes | `runtimeOwnerRecovery005o.test.js` | PASS |
| `social_content` | `packages/capabilities/contentGeneration/SocialContentStore.js` / `ensureSocialContentArtifactsTable` | Yes | `runtimeOwnerRecovery005p.test.js` | PASS |
| `organic_social` | `packages/capabilities/paigeOrganicSocial/store.js` / `ensureOrganicSocialSchema` | Yes | `runtimeOwnerRecovery005q.test.js` | PASS |
| `acquisition_intelligence` | `packages/max/scoutAcquisition/AcquisitionState.js` / `createPostgresAcquisitionState` | Yes | `runtimeRemainingStoreRecovery005s.test.js` | PASS |
| `penny_ad_accounts` | `packages/penny-paid-acquisition/accountResolution.js` / `ensureAdAccountsSchema` | Yes | `runtimeOwnerRecovery005o.test.js` | PASS |
| `website_opportunities` | `services/websiteOpportunityPersistence.js` / `ensureWebsiteOpportunitySchema` | Yes | `runtimeOwnerRecovery005o.test.js` | PASS |
| `studio_substral` | `utils/studioSubstralScoutSchema.js` / `ensureStudioSubstralScoutSchema` | Yes | `runtimeStudioRecovery005r.test.js` | PASS |
| `tenant_mailbox_capacity` | `services/emmettTenantMailboxCapacity.js` / `ensureCapacitySchema` | Yes | `runtimeCachedOwnerComplexRecovery005r.test.js` | PASS |
| `tenant_outreach_scheduler` | `services/tenantOutreachScheduler.js` / `ensureSchedulerSchema` | Yes | `runtimeOwnerRecovery005q.test.js` | PASS |

## Inventory against fe621bb9

```text
M	analyticsAgent.js
M	calBatchAgent.js
M	dbClient.js
M	leadgen.js
M	maxAgent.js
M	middleware/auth.js
A	migrations/2026-12-14-living-workspace-governed-drafts.rollback.sql
A	migrations/2026-12-14-living-workspace-governed-drafts.sql
A	migrations/2026-12-15-living-workspace-gateway-authority.rollback.sql
A	migrations/2026-12-15-living-workspace-gateway-authority.sql
A	migrations/2026-12-16-living-workspace-gateway-session-snapshot.rollback.sql
A	migrations/2026-12-16-living-workspace-gateway-session-snapshot.sql
A	migrations/2026-12-17-living-workspace-review-challenges.rollback.sql
A	migrations/2026-12-17-living-workspace-review-challenges.sql
M	packages/capabilities/contentGeneration/SocialContentStore.js
M	packages/capabilities/discovery/PostgresDiscoveryProfileStore.js
M	packages/capabilities/paigeOrganicSocial/store.js
M	packages/capabilities/playbook/PostgresClientPlaybookStore.js
A	packages/living-workspace/GovernedDraftAuthenticatedGatewayIntegration.md
A	packages/living-workspace/GovernedDraftContract.js
A	packages/living-workspace/GovernedDraftContract.md
A	packages/living-workspace/GovernedDraftDatabaseAuthorizationBlocker004P.md
A	packages/living-workspace/GovernedDraftDurableChallengeLifecycle.md
A	packages/living-workspace/GovernedDraftGatewayInfrastructure004x.md
A	packages/living-workspace/GovernedDraftIssuerEvidenceContract.js
A	packages/living-workspace/GovernedDraftIssuerIsolationVerification.md
A	packages/living-workspace/GovernedDraftIssuerOwnershipDecision.md
A	packages/living-workspace/GovernedDraftPersistenceDesign.md
A	packages/living-workspace/GovernedDraftPg18Verification.md
A	packages/living-workspace/GovernedDraftProductionShapedRehearsal004y.md
A	packages/living-workspace/GovernedDraftRenderPrivateTransport004w.md
A	packages/living-workspace/GovernedDraftRenderWorkloadReadiness004v.md
A	packages/living-workspace/GovernedDraftRetentionErasureContract.js
A	packages/living-workspace/GovernedDraftRetentionErasureContract.md
A	packages/living-workspace/GovernedDraftRetentionErasureDesign.md
A	packages/living-workspace/GovernedDraftRuntimeAuthorityDecision.md
A	packages/living-workspace/GovernedDraftServiceAcceptance.md
A	packages/living-workspace/GovernedDraftSessionCredentialIsolation.md
A	packages/living-workspace/GovernedDraftTrustedAuthorizationBoundary.md
A	packages/living-workspace/GovernedDraftVerificationHostingDecision004Q.md
A	packages/living-workspace/LivingWorkspaceReleaseReconciliation004z.md
A	packages/living-workspace/RuntimeAuthorityClosure005n.md
A	packages/living-workspace/RuntimeAuthorityClosure005o.md
A	packages/living-workspace/RuntimeAuthorityClosure005p.md
A	packages/living-workspace/RuntimeAuthorityClosure005q.md
A	packages/living-workspace/RuntimeAuthorityClosure005r.md
A	packages/living-workspace/RuntimeAuthorityClosure005s.md
A	packages/living-workspace/RuntimeAuthorityClosure005t.md
A	packages/living-workspace/RuntimeAuthorityClosure005u.md
A	packages/living-workspace/RuntimeAuthorityClosure005v.md
A	packages/living-workspace/RuntimeGrantRecovery005j.md
A	packages/living-workspace/RuntimeMigrationAcceptance005i.md
A	packages/living-workspace/RuntimePrivilegeRecovery005h.md
A	packages/living-workspace/RuntimePrivilegeTransition005d.md
A	packages/living-workspace/RuntimePrivilegeTransition005e.md
A	packages/living-workspace/RuntimePrivilegeTransition005f.md
A	packages/living-workspace/RuntimePrivilegeTransition005g.md
A	packages/living-workspace/RuntimeReceiptRecovery005k.md
A	packages/living-workspace/RuntimeRecoveryGrant005l.md
A	packages/living-workspace/RuntimeRemainingAcceptance005m.md
M	packages/max/scoutAcquisition/AcquisitionState.js
A	packages/max/workspace/LivingWorkspaceNavigation.js
A	packages/max/workspace/LivingWorkspaceSelectionContext.js
M	packages/mission-engine/PostgresMissionStore.js
M	packages/penny-paid-acquisition/accountResolution.js
M	packages/scout/memory/MemoryStore.js
M	packages/signal-v1/storage/ensureSignalSchema.js
M	paigeAgent.js
M	public/command-deck.html
M	public/command-deck/command-deck.js
A	public/command-deck/deck-response-guard.js
M	public/command-deck/living-command.css
M	public/command-deck/spatial-deck.js
M	routes/api.js
M	routes/client.js
M	routes/commandDeck.js
M	routes/cron.js
M	routes/identityTenantSelection.js
A	routes/livingWorkspaceGatewayIsolated.js
M	routes/pilotOnboarding.js
M	routes/setter.js
M	routes/tenantWorkspace.js
M	routes/users.js
M	scoutExpansion.js
A	scripts/lib/ownerMigrationSql005u.js
A	scripts/lib/runtimePreparationReceipts005k.js
A	scripts/prepareRuntimeSchema005d.js
M	server.js
M	services/acquisitionKnowledgePersistence.js
M	services/acquisitionMission.js
M	services/acquisitionMissionOutboundPersistence.js
M	services/acquisitionMissionPersistence.js
M	services/acquisitionProspectOperationalization.js
M	services/aicPersistence.js
M	services/commandDeckPriority.js
M	services/emmettOutboundPersistence.js
M	services/emmettTenantMailboxCapacity.js
A	services/livingWorkspaceAuthenticatedGateway.js
A	services/livingWorkspaceChallengeLifecycle.js
A	services/livingWorkspaceDurableReviewChallengeStore.js
A	services/livingWorkspaceExpressSessionAuthority.js
A	services/livingWorkspaceGatewayClient.js
A	services/livingWorkspaceGovernedDraftIssuer.js
A	services/livingWorkspaceGovernedDraftService.js
A	services/livingWorkspaceHumanReviewChallenge.js
A	services/livingWorkspaceProjection.js
M	services/operatorObjectives.js
M	services/operatorScorecardPersistence.js
M	services/preparedCadenceAnnotationPersistence.js
M	services/prospectWorkspace.js
M	services/registration.js
M	services/tenantMailbox.js
M	services/tenantOutreachScheduler.js
M	services/tenantWorkspace.js
M	services/websiteOpportunityPersistence.js
M	setterHandoffAgent.js
A	standalone/living-workspace-authorization-gateway/README.md
A	standalone/living-workspace-authorization-gateway/callerAuthority.js
A	standalone/living-workspace-authorization-gateway/gateway.js
A	standalone/living-workspace-authorization-gateway/run.js
A	standalone/living-workspace-authorization-gateway/server.js
M	test/databaseRuntimePostgres.test.js
M	test/disposablePostgresHarness.test.js
A	test/fixtures/runtimePrivileges005g.sql
M	test/helpers/disposablePostgres.js
A	test/helpers/livingWorkspaceRehearsalAppChild.js
A	test/helpers/livingWorkspaceRehearsalGatewayBootstrap.js
A	test/helpers/livingWorkspaceRehearsalGatewayChild.js
A	test/helpers/livingWorkspaceRehearsalIssuerChild.js
A	test/helpers/runtimeAuthority005w.js
A	test/historicalMigrationReplay005i.test.js
A	test/hunterSpendPostgres005m.test.js
A	test/livingWorkspaceAuthenticatedGatewayPg18.test.js
A	test/livingWorkspaceGatewayServer.test.js
A	test/livingWorkspaceGovernedDraftContract.test.js
A	test/livingWorkspaceGovernedDraftExistingSchema.test.js
A	test/livingWorkspaceGovernedDraftIssuer.test.js
A	test/livingWorkspaceGovernedDraftPg18Privileges.test.js
A	test/livingWorkspaceGovernedDraftPostgres.test.js
A	test/livingWorkspaceIssuerEvidenceContract.test.js
A	test/livingWorkspaceIssuerPg18Compatibility.test.js
A	test/livingWorkspaceMaxNavigation.test.js
A	test/livingWorkspacePresentationBrowser.test.js
A	test/livingWorkspaceProductionShapedPg18.test.js
A	test/livingWorkspaceProjection.test.js
A	test/livingWorkspaceProtectedGatewayFeasibilityPg18.test.js
A	test/livingWorkspaceProtectedGatewayPg18.test.js
A	test/livingWorkspaceReleaseStartup004z.test.js
A	test/livingWorkspaceRenderReadiness004v.test.js
A	test/livingWorkspaceRenderTransport004w.test.js
A	test/livingWorkspaceRetentionErasureContract.test.js
A	test/livingWorkspaceTrustedAuthorityBoundary.test.js
M	test/maxSignalIngestion.test.js
A	test/maxSignalIngestionPostgres005m.test.js
A	test/preparedRuntimeSchema005d.test.js
A	test/prospeoRuntimeGrant005o.test.js
A	test/runtimeAnchorPortalRecovery005u.test.js
A	test/runtimeAoFieldRecovery005u.test.js
A	test/runtimeAoRoutingCrmRecovery005u.test.js
A	test/runtimeApiUsageRecovery005s.test.js
A	test/runtimeCachedOwnerComplexRecovery005r.test.js
A	test/runtimeCachedOwnerRecovery005r.test.js
A	test/runtimeClientArchitectureRecovery005u.test.js
A	test/runtimeCloserRecovery005u.test.js
A	test/runtimeLifecyclePlacesOpenRecovery005t.test.js
A	test/runtimeMaxCalQueuePreparation005g.test.js
A	test/runtimeMaxDecisionGrant005u.test.js
A	test/runtimeMiraTieredRecovery005t.test.js
A	test/runtimeMissionOwnerRecovery005s.test.js
A	test/runtimeOwnerRecovery005o.test.js
A	test/runtimeOwnerRecovery005p.test.js
A	test/runtimeOwnerRecovery005q.test.js
A	test/runtimePlacesTerminalGrant005v.test.js
A	test/runtimeRemainingOwnerPreparation005n.test.js
A	test/runtimeRemainingStoreRecovery005s.test.js
A	test/runtimeSetterApiRecovery005u.test.js
A	test/runtimeSignalMaxCommunicationRecovery005u.test.js
A	test/runtimeStudioRecovery005r.test.js
A	test/runtimeTenantRegistrationRecovery005q.test.js
A	test/runtimeUsersRecovery005u.test.js
M	test/scoutResearchCandidateAccountingPostgres.test.js
M	test/sessionLifecycle.test.js
M	utils/acquisitionTargetsSchema.js
M	utils/agentLessons.js
M	utils/agentObservability.js
M	utils/anchorPortalSchema.js
M	utils/aoCommunicationIdentitySchema.js
M	utils/aoCrmSchema.js
M	utils/aoDispositionSchema.js
M	utils/aoFieldSchema.js
M	utils/aoProspectRoutingSchema.js
M	utils/aoRosterSchema.js
M	utils/apiSpendControl.js
M	utils/businessNameShort.js
M	utils/callDispositions.js
M	utils/canonicalVerticals.js
M	utils/clientContext.js
M	utils/closerSchema.js
M	utils/cogSchema.js
M	utils/emailEventIdentitySchema.js
M	utils/emailVerificationSchema.js
M	utils/emmettAutosend.js
M	utils/healthSchema.js
M	utils/icpScoring.js
M	utils/lifecycleSchema.js
M	utils/linkedinScoutSchema.js
M	utils/maxAttentionSchema.js
M	utils/maxDecisionExecutionSchema.js
M	utils/maxSignalIngestion.js
M	utils/maxStateIngestionSchema.js
M	utils/miraSchema.js
M	utils/missionBoundCrmSchema.js
M	utils/openSignalGate.js
M	utils/placesCostAttribution.js
A	utils/preparedRuntimeSchema.js
M	utils/prospeoBreaker.js
M	utils/publishPipeline.js
M	utils/scoutLock.js
M	utils/scoutPersonalizationEvidence.js
M	utils/scoutSkipLog.js
M	utils/scoutUnenrichedSchema.js
M	utils/sessionLifecycle.js
M	utils/setterSchema.js
M	utils/setterVisibility.js
M	utils/studioSubstralScoutSchema.js
M	utils/tieredEnrichmentSchema.js
M	veraAgent.js
A	packages/living-workspace/RuntimeAuthorityClosure005w.md
```
