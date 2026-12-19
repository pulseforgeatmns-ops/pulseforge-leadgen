# 006Q frozen Max evidence review

This directory is external tooling. The observer, adapter, ledger, SQL,
barriers and original trace checker run from the pinned N and P checkouts.

## Procedure

Use a non-root Linux user, full Git objects, offline npm cache, Node 22,
PostgreSQL 18.7 binaries, Python 3.11, Bash and a loopback-only sandbox.
Use no credentials, .env or inherited database settings. Keep paths simple
without whitespace. Preserve the lab and the temporary directory named on
the first line of trials.log. Do not commit raw logs.

From Q in Bash

    Q=$PWD/scripts/qualification006q
    lab=$(mktemp -d)
    git worktree add --detach "$lab/N" d6099b0d6103ed92f232dc97f3770c7918b97ec1
    git worktree add --detach "$lab/P" a6015b7bd7ee5ea1021d5a0e185ced867e356025
    git worktree add --detach "$lab/pre" 1496cff2d12357a29124b260787f65f71b4a9041
    cd "$lab"
    for d in pre N P; do
      (cd "$d" && npm ci --offline --ignore-scripts --no-audit --no-fund)
    done
    status=0
    bash "$Q/run.sh" capture >identity 2>&1 || status=$?
    echo "$status" >capture.exit
    cat evidence/*.exit
    bash "$Q/run.sh" review evidence >fresh.jsonl
    wc -l fresh.jsonl

Capture invokes P focused and trials once and refuses an existing evidence
directory. Keep its nonzero exit visible. Review does not run trials again.
It checks saved SHA-256 values and test outcomes and runs the synthetic
negative controls and trace parser under optimized Python. A successful
review requires 20 validated entries. Never replace a failed capture with
the review status.

For an original 006P pair log with its referenced files and recorded exit

    python3 -BO "$Q/validator.py" "$original_log" "$original_exit" >archived.jsonl

The exact Node 22 TAP dialect, fixture identities, generated stack frames
and audit ordering are intentional. Other formats need independent review.
The SQL event has a session label but no key. Only a single outstanding
claim on that session in that scenario supplies its digest. The return
must close that claim before another call can start. The first scenario
also fixes the two per-session recipient positions and the five-session
barriers. Promise.all input order maps the ten results. No matching uses
wall-clock proximity. Physical PostgreSQL PID attribution and transport
delivery are outside the captured evidence.

## Frozen revisions and results

- R9 2740b1aec00b7711606569304e54d5501c2c8a97 tree cd8947cf0da1119abf423ff1048561ab94c946e0
- N d6099b0d6103ed92f232dc97f3770c7918b97ec1 tree f13aa56c70794c56a0daf6723989789b991561b6
- O d1a7b85bff35e17acc8e1c27b91d6e82454b8b66 tree 07549e89f17a7ec5a8adcf5a1f629d903f989b30
- P a6015b7bd7ee5ea1021d5a0e185ced867e356025 tree 25db9c8a70c07b8fbfdefc71a6916455231303c4

P is three commits after O. O adds eleven tooling files to N. R9 is an
ancestor. P changes five paths. The deterministic test-only commit ran
against the original ledger and failed six subtests plus their parent.
The P fault-injection suite passed 9/9 and focused passed 67/67. Controlled
SQL injection is separate from every real collision below.

The original 006P log and all twenty archived TAP files were available.
The original shell record and the fresh paired command both reported 1.
O/T means original observer exit and original trace exit. Q classifications
are clean, counter (sole red diagnostic at errors.length) and misclassified
(N's confirmed wrong response). B is the distinct-key control count,
excluded from same-key totals.

### Fresh

| Trial | N O/T | N result | P O/T | P result | P same-key | B per build |
|---|---|---|---|---|---|---|
| 1 | 0/0 | clean | 0/0 | clean | 0 | 1 |
| 2 | 0/0 | clean | 0/0 | clean | 0 | 1 |
| 3 | 0/0 | clean | 0/0 | clean | 0 | 1 |
| 4 | 1/1 | misclassified | 0/0 | clean | 0 | 1 |
| 5 | 0/0 | clean | 0/0 | clean | 0 | 1 |
| 6 | 0/0 | clean | 1/0 | counter | 1 | 1 |
| 7 | 0/0 | clean | 0/0 | clean | 0 | 1 |
| 8 | 0/0 | clean | 0/0 | clean | 0 | 1 |
| 9 | 0/0 | clean | 1/0 | counter | 2 | 1 |
| 10 | 1/1 | misclassified | 0/0 | clean | 0 | 1 |

Redacted event numbers show claim entry, exception and decision.

| Build | Trial | Caller | Key digest | Entry → SQL → return | Winner | Code |
|---|---|---|---|---|---|---|
| N | 1 | B | 5953d339e1339a89 | 63 → 70 → 71 | A (different key) | outreach_intent_already_dispatched |
| P | 1 | B | 5953d339e1339a89 | 63 → 70 → 71 | A (different key) | outreach_intent_already_dispatched |
| N | 2 | B | 5953d339e1339a89 | 63 → 70 → 71 | A (different key) | outreach_intent_already_dispatched |
| P | 2 | B | 5953d339e1339a89 | 63 → 70 → 71 | A (different key) | outreach_intent_already_dispatched |
| N | 3 | B | 5953d339e1339a89 | 63 → 70 → 71 | A (different key) | outreach_intent_already_dispatched |
| P | 3 | B | 5953d339e1339a89 | 63 → 70 → 71 | A (different key) | outreach_intent_already_dispatched |
| N | 4 | 1 | 3576fba5575cf171 | 12 → 16 → 17 | 2 | outreach_intent_already_dispatched |
| N | 4 | B | 5953d339e1339a89 | 64 → 71 → 72 | A (different key) | outreach_intent_already_dispatched |
| P | 4 | B | 5953d339e1339a89 | 63 → 70 → 71 | A (different key) | outreach_intent_already_dispatched |
| N | 5 | B | 5953d339e1339a89 | 63 → 70 → 71 | A (different key) | outreach_intent_already_dispatched |
| P | 5 | B | 5953d339e1339a89 | 63 → 70 → 71 | A (different key) | outreach_intent_already_dispatched |
| N | 6 | B | 5953d339e1339a89 | 63 → 70 → 71 | A (different key) | outreach_intent_already_dispatched |
| P | 6 | 1 | cd9291b3e997c295 | 37 → 41 → 47 | 3 | external_action_in_progress |
| P | 6 | B | 5953d339e1339a89 | 64 → 71 → 72 | A (different key) | outreach_intent_already_dispatched |
| N | 7 | B | 5953d339e1339a89 | 63 → 70 → 71 | A (different key) | outreach_intent_already_dispatched |
| P | 7 | B | 5953d339e1339a89 | 63 → 70 → 71 | A (different key) | outreach_intent_already_dispatched |
| N | 8 | B | 5953d339e1339a89 | 63 → 70 → 71 | A (different key) | outreach_intent_already_dispatched |
| P | 8 | B | 5953d339e1339a89 | 63 → 70 → 71 | A (different key) | outreach_intent_already_dispatched |
| N | 9 | B | 5953d339e1339a89 | 63 → 70 → 71 | A (different key) | outreach_intent_already_dispatched |
| P | 9 | 2 | 3576fba5575cf171 | 11 → 16 → 28 | 0 | external_action_in_progress |
| P | 9 | 3 | cd9291b3e997c295 | 38 → 42 → 46 | 1 | external_action_in_progress |
| P | 9 | B | 5953d339e1339a89 | 65 → 72 → 73 | A (different key) | outreach_intent_already_dispatched |
| N | 10 | 3 | 3576fba5575cf171 | 13 → 16 → 17 | 1 | outreach_intent_already_dispatched |
| N | 10 | B | 5953d339e1339a89 | 64 → 71 → 72 | A (different key) | outreach_intent_already_dispatched |
| P | 10 | B | 5953d339e1339a89 | 63 → 70 → 71 | A (different key) | outreach_intent_already_dispatched |

### Archived

| Trial | N O/T | N result | P O/T | P result | P same-key | B per build |
|---|---|---|---|---|---|---|
| 1 | 0/0 | clean | 1/0 | counter | 1 | 1 |
| 2 | 0/0 | clean | 1/0 | counter | 4 | 1 |
| 3 | 1/1 | misclassified | 0/0 | clean | 0 | 1 |
| 4 | 0/0 | clean | 0/0 | clean | 0 | 1 |
| 5 | 0/0 | clean | 1/0 | counter | 1 | 1 |
| 6 | 0/0 | clean | 0/0 | clean | 0 | 1 |
| 7 | 0/0 | clean | 0/0 | clean | 0 | 1 |
| 8 | 1/1 | misclassified | 0/0 | clean | 0 | 1 |
| 9 | 0/0 | clean | 0/0 | clean | 0 | 1 |
| 10 | 1/1 | misclassified | 1/0 | counter | 1 | 1 |

Redacted event numbers show claim entry, exception and decision.

| Build | Trial | Caller | Key digest | Entry → SQL → return | Winner | Code |
|---|---|---|---|---|---|---|
| N | 1 | B | 5953d339e1339a89 | 63 → 70 → 71 | A (different key) | outreach_intent_already_dispatched |
| P | 1 | 3 | 3576fba5575cf171 | 11 → 16 → 17 | 1 | external_action_in_progress |
| P | 1 | B | 5953d339e1339a89 | 64 → 71 → 72 | A (different key) | outreach_intent_already_dispatched |
| N | 2 | B | 5953d339e1339a89 | 63 → 70 → 71 | A (different key) | outreach_intent_already_dispatched |
| P | 2 | 4 | 3576fba5575cf171 | 15 → 16 → 18 | 2 | external_action_in_progress |
| P | 2 | 3 | 3576fba5575cf171 | 14 → 17 → 27 | 2 | external_action_in_progress |
| P | 2 | 1 | 3576fba5575cf171 | 12 → 20 → 23 | 2 | external_action_in_progress |
| P | 2 | 0 | 3576fba5575cf171 | 13 → 21 → 25 | 2 | external_action_in_progress |
| P | 2 | B | 5953d339e1339a89 | 67 → 74 → 75 | A (different key) | outreach_intent_already_dispatched |
| N | 3 | 3 | 3576fba5575cf171 | 13 → 16 → 17 | 0 | outreach_intent_already_dispatched |
| N | 3 | B | 5953d339e1339a89 | 64 → 71 → 72 | A (different key) | outreach_intent_already_dispatched |
| P | 3 | B | 5953d339e1339a89 | 63 → 70 → 71 | A (different key) | outreach_intent_already_dispatched |
| N | 4 | B | 5953d339e1339a89 | 63 → 70 → 71 | A (different key) | outreach_intent_already_dispatched |
| P | 4 | B | 5953d339e1339a89 | 63 → 70 → 71 | A (different key) | outreach_intent_already_dispatched |
| N | 5 | B | 5953d339e1339a89 | 63 → 70 → 71 | A (different key) | outreach_intent_already_dispatched |
| P | 5 | 3 | 3576fba5575cf171 | 11 → 24 → 28 | 1 | external_action_in_progress |
| P | 5 | B | 5953d339e1339a89 | 64 → 71 → 72 | A (different key) | outreach_intent_already_dispatched |
| N | 6 | B | 5953d339e1339a89 | 63 → 70 → 71 | A (different key) | outreach_intent_already_dispatched |
| P | 6 | B | 5953d339e1339a89 | 63 → 70 → 71 | A (different key) | outreach_intent_already_dispatched |
| N | 7 | B | 5953d339e1339a89 | 63 → 70 → 71 | A (different key) | outreach_intent_already_dispatched |
| P | 7 | B | 5953d339e1339a89 | 63 → 70 → 71 | A (different key) | outreach_intent_already_dispatched |
| N | 8 | 4 | 3576fba5575cf171 | 14 → 16 → 17 | 2 | outreach_intent_already_dispatched |
| N | 8 | B | 5953d339e1339a89 | 64 → 71 → 72 | A (different key) | outreach_intent_already_dispatched |
| P | 8 | B | 5953d339e1339a89 | 63 → 70 → 71 | A (different key) | outreach_intent_already_dispatched |
| N | 9 | B | 5953d339e1339a89 | 63 → 70 → 71 | A (different key) | outreach_intent_already_dispatched |
| P | 9 | B | 5953d339e1339a89 | 63 → 70 → 71 | A (different key) | outreach_intent_already_dispatched |
| N | 10 | 0 | 3576fba5575cf171 | 13 → 16 → 17 | 2 | outreach_intent_already_dispatched |
| N | 10 | B | 5953d339e1339a89 | 64 → 71 → 72 | A (different key) | outreach_intent_already_dispatched |
| P | 10 | 0 | 3576fba5575cf171 | 14 → 16 → 21 | 4 | external_action_in_progress |
| P | 10 | B | 5953d339e1339a89 | 64 → 71 → 72 | A (different key) | outreach_intent_already_dispatched |

All B controls used the same named 23505 subject conflict. Each was
refused as already dispatched. A had key digest 0b7a3658aa4a126c.
The changed-fingerprint audit, prior-record refusal, revised-key lookup,
unknown-outcome refusal and exact replay were checked in every log.
Both P samples passed the independent decision and safety requirements.
The observer failures remain failures. These fixed samples do not estimate
production incidence or prove all schedules. Retain the P0 freeze,
historical replay and restore blocks. No production authorization.

## Complete R9 to P inventory

Generated with git diff --no-renames --name-status using the exact hashes
above. 306 paths, 183 added and 123 modified. Q is excluded.

~~~text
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
A	packages/living-workspace/RuntimeAuthorityClosure005w.md
A	packages/living-workspace/RuntimeAuthorityClosure005x.md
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
A	packages/max/decisionExecution/store/completeness.js
M	packages/max/decisionExecution/store/postgresStore.js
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
M	routes/maxDecisionExecution.js
M	routes/pilotOnboarding.js
M	routes/setter.js
M	routes/tenantWorkspace.js
M	routes/users.js
M	scoutExpansion.js
M	scripts/database/runtime-operations.cjs
A	scripts/lib/ownerMigrationSql005u.js
A	scripts/lib/runtimePreparationReceipts005k.js
A	scripts/prepareRuntimeSchema005d.js
M	scripts/promoteUnenriched.js
A	scripts/qualification006f/README.md
A	scripts/qualification006f/run.sh
A	scripts/qualification006g/README.md
A	scripts/qualification006g/continuity.cjs
A	scripts/qualification006g/run.sh
A	scripts/qualification006i/README.md
A	scripts/qualification006i/run.sh
A	scripts/qualification006j/README.md
A	scripts/qualification006j/run.sh
A	scripts/qualification006k/README.md
A	scripts/qualification006k/run.sh
A	scripts/qualification006l/README.md
A	scripts/qualification006l/run.sh
A	scripts/qualification006m/README.md
A	scripts/qualification006m/run.sh
A	scripts/qualification006n/README.md
A	scripts/qualification006n/run.sh
A	scripts/qualification006o/README.md
A	scripts/qualification006o/adapt.py
A	scripts/qualification006o/check.py
A	scripts/qualification006o/coverage.py
A	scripts/qualification006o/faults.cjs
A	scripts/qualification006o/lifecycle.cjs
A	scripts/qualification006o/max.cjs
A	scripts/qualification006o/observe.sh
A	scripts/qualification006o/policy.py
A	scripts/qualification006o/reap.py
A	scripts/qualification006o/run.sh
A	scripts/qualification006p/README.md
A	scripts/qualification006p/run.sh
A	scripts/qualification006p/trace.py
M	scripts/reconcileEmmettBrevo.cjs
M	scripts/scoutQueueSuccessor.cjs
M	server.js
M	services/acquisitionKnowledgePersistence.js
M	services/acquisitionMission.js
M	services/acquisitionMissionOutboundPersistence.js
M	services/acquisitionMissionPersistence.js
M	services/acquisitionProspectOperationalization.js
M	services/aicPersistence.js
M	services/commandDeckPriority.js
M	services/emailVerificationRefresh.js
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
M	services/maxDecisionExecutionService.js
M	services/maxReliability/externalActionLedger.js
M	services/operatorObjectives.js
M	services/operatorScorecardPersistence.js
M	services/preparedCadenceAnnotationPersistence.js
M	services/prospectWorkspace.js
M	services/registration.js
M	services/scoutQueueRecovery.js
M	services/scoutResearchOnlyGrant.js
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
M	test/anchorDailyOutboundPromotionSchemaPostgres.test.js
M	test/clientsStartupHardening.test.js
M	test/databaseRuntimePostgres.test.js
M	test/disposablePostgresHarness.test.js
A	test/fixtures/runtimePrivileges005g.sql
A	test/helpers/admission006j.cjs
A	test/helpers/brevo006k.cjs
A	test/helpers/delivery006n.cjs
M	test/helpers/disposablePostgres.js
A	test/helpers/exact006j.cjs
A	test/helpers/livingWorkspaceRehearsalAppChild.js
A	test/helpers/livingWorkspaceRehearsalGatewayBootstrap.js
A	test/helpers/livingWorkspaceRehearsalGatewayChild.js
A	test/helpers/livingWorkspaceRehearsalIssuerChild.js
A	test/helpers/manager006m.cjs
A	test/helpers/promotionPool005x.js
A	test/helpers/runtimeAuthority005w.js
M	test/helpers/scoutResearchOnlyFixture.js
A	test/helpers/zoneJourney.cjs
A	test/historicalMigrationReplay005i.test.js
A	test/hunterSearch005x.test.js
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
A	test/maxClaimCollision006pPostgres.test.js
M	test/maxDecisionReceiptTruth.test.js
M	test/maxOperationalAuthorization.test.js
M	test/maxSignalIngestion.test.js
A	test/maxSignalIngestionPostgres005m.test.js
M	test/outboundInventory.test.js
A	test/preparedRuntimeSchema005d.test.js
A	test/prospeoRuntimeGrant005o.test.js
A	test/qualification006gPostgres.test.js
A	test/qualification006h.md
A	test/qualification006iPostgres.test.js
A	test/qualification006jPostgres.test.js
A	test/qualification006kContracts.test.js
A	test/qualification006kPostgres.test.js
A	test/qualification006kRacePostgres.test.js
A	test/qualification006lRecipient.test.js
A	test/qualification006lRecovery.test.js
A	test/qualification006lTimestamp.test.js
A	test/qualification006mSuccession.test.js
A	test/qualification006nPromotion.test.js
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
M	test/scoutFacilityBuyerContactResolution.test.js
M	test/scoutPromotionEvidence.test.js
M	test/scoutReplenishmentReliabilityQueuePostgres.test.js
M	test/scoutReplenishmentReliabilitySuccessorPostgres.test.js
A	test/scoutRestricted005x.test.js
M	test/sessionLifecycle.test.js
M	test/signalDashboardBrowser.test.js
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
M	utils/brevoEvents.js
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
M	utils/scoutUnenrichedQueueHygiene.js
M	utils/scoutUnenrichedSchema.js
M	utils/sessionLifecycle.js
M	utils/setterSchema.js
M	utils/setterVisibility.js
M	utils/studioSubstralScoutSchema.js
M	utils/tieredEnrichmentSchema.js
M	veraAgent.js
~~~
