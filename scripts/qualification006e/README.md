# 006E isolated cutover

Use a fresh full checkout of this qualification branch with the R, F, X, C0 and C1 objects in run.sh available locally. Use a non-root Linux user with Bash 4+, Git 2.31+, Node 22, OpenSSL and the PostgreSQL 18.7 server and client binaries (including pg_config, initdb, psql and pg_ctl) first on PATH. Install the lockfile once with `npm ci --ignore-scripts`. Allow several GiB of temporary space, loopback and local child processes. Use a clean environment with no database settings, no application credentials and no external test egress. Run from the repository root.

```bash
bash scripts/qualification006e/run.sh
```

This command runs two complete rounds. Each uses four new detached checkouts via local Git object alternates. C denotes C1. The driver verifies parent order, deltas, tree IDs and clean status before execution and checks all target trees afterwards. The harness and shared dependencies stay in the parent directory. No shared PostgreSQL listener is needed. Each scenario uses the repository disposable harness with a fresh local cluster, synthetic data and test-only credentials. The launcher rejects database arguments and inherited database target settings, clears the test environment and preloads a Node socket guard. Use an isolated host as well. The socket guard cannot sandbox arbitrary binaries.

## Reading the result

The pinned release runtime fixture is loaded in memory through its login/restart checks. The helper source slices intentionally depend on these exact Git objects. The new probes run in that fixture's lifetime. No existing test suite is edited. The complete unmodified suites must also be run separately.

* A keeps the original two placeholder holds and requires 42703 with exact rollback.
* B and B199 use full decisions with no missions. They isolate 42P01 at owner delegation and at gateway installation respectively. Only B199 omits the failing mission delegation in its synthetic setup.
* missing tests the CRM provenance blocker and discards the acknowledgement of a successful lock commit. A different connection checks binding before F restarts.
* C and fault each start from SPEC-118, a synthetic quarantine fixture based on the proposal and canonical CRM evidence. They use actual restricted runtime startup. R alone may start before installation. Only F, X and C1 may start after installation and after protected migrations. A null reason in the JSON means the health check passed. All other outcomes require both the policy reason and process refusal.
* An aborted installation must restore the starting snapshot. The fault fixture tests invalid bindings in isolation before final installation, then interrupts 201 with 55P03 and compares the rolled-back state with 200 before retry. The ordinary fixture removes the C1 role binding for one startup after review.
* The disposable administrator applies 196 and performs the repository role setup and transfer. The migration owner applies 199, 200 and 201. During installation immutable fingerprints cover all pre-existing table rows. ACL changes are limited to the owner and gateway delegation. Login and session changes are checked separately. The 004S ceremony reuses its isolated application, test signing and TLS helpers on this same cluster, through the first review and replay checks. The audit query requires exact joins. All four populated down scripts must refuse. F then C1 must recover the same session and protected history.
* caller runs the X restricted Scout test against F, C1 and X. hunter runs the disposable 005M wrapper against all four targets, including its six gated cases. These tests use their own disposable clusters.

Expect a final matching-rounds PASS. Any failed assertion, cancellation, skip, tree drift or difference in the redacted outcome records stops qualification. Raw temporary logs are discarded. Treat uncertain database state as a stop. This is a synthetic compatibility test, never a production rollback procedure.

## Separate local policy comparison

Use detached clean R and C1 checkouts, the same Node and PostgreSQL toolchain, the workflow Chrome setup (including CHROMIUM_PATH), and the same lockfile install. Run each include row of .github/workflows/full-regression.yml separately with its job and row environment, including the Native Anchor approval tablet step before anchor-outbound. Run amo-ratchet with its own environment and no database URL. Preserve the reviewed baseline. Report the raw AMO results independently. For the preparation check on C1 run `NODE_ENV=test node --test --test-reporter=tap --test-concurrency=1 test/runtime*005*.test.js`. Match the phase list in packages/living-workspace/RuntimeAuthorityClosure005w.md under Owner recovery by original phase. Neither a passing cutover nor a ratchet pass grants release authority.

## Preparation coverage

The 57 phases below are a coverage map, not 57 additional test executions. All 21 mapped files are identical on X and C1 and are selected by the 70-test glob above.

| File under test/ | Preparation phases |
|---|---|
| `runtimeUsersRecovery005u.test.js` | `users` |
| `runtimeClientArchitectureRecovery005u.test.js` | `client_architecture` |
| `runtimeCloserRecovery005u.test.js` | `closer` |
| `runtimeLifecyclePlacesOpenRecovery005t.test.js` | `lifecycle`, `places_attribution`, `open_signal` |
| `runtimeSignalMaxCommunicationRecovery005u.test.js` | `signal_v1`, `ao_communication_identity`, `max_state_ingestion`, `max_decision_execution`, `max_attention` |
| `runtimeMiraTieredRecovery005t.test.js` | `mira`, `tiered_enrichment` |
| `runtimeRemainingStoreRecovery005s.test.js` | `emmett_autosend`, `scout_memory`, `acquisition_intelligence` |
| `runtimeAoFieldRecovery005u.test.js` | `ao_field` |
| `runtimeAoRoutingCrmRecovery005u.test.js` | `ao_prospect_routing`, `ao_crm` |
| `runtimeOwnerRecovery005q.test.js` | `tenant_mailbox`, `linkedin_scout`, `agent_observability`, `organic_social`, `tenant_outreach_scheduler` |
| `runtimeAnchorPortalRecovery005u.test.js` | `anchor_portal` |
| `runtimeTenantRegistrationRecovery005q.test.js` | `tenant_workspace`, `registration` |
| `runtimeCachedOwnerRecovery005r.test.js` | `setter_visibility`, `command_deck_priority`, `mission_bound_crm`, `email_event_identity` |
| `runtimeSetterApiRecovery005u.test.js` | `setter`, `api_routes` |
| `runtimeApiUsageRecovery005s.test.js` | `api_usage` |
| `runtimeMissionOwnerRecovery005s.test.js` | `mission_engine`, `acquisition_mission`, `acquisition_knowledge`, `acquisition_execution_audit`, `acquisition_outbound_persistence`, `acquisition_prospect_operationalization` |
| `runtimeOwnerRecovery005p.test.js` | `health`, `operator_scorecards`, `emmett_outbound`, `social_content` |
| `runtimeCachedOwnerComplexRecovery005r.test.js` | `agent_lessons`, `tenant_mailbox_capacity` |
| `runtimeOwnerRecovery005o.test.js` | `aic`, `cog`, `prepared_cadence`, `scout_skip_log`, `prospeo_usage`, `discovery_profiles`, `penny_ad_accounts`, `website_opportunities` |
| `runtimeRemainingOwnerPreparation005n.test.js` | `scout_personalization`, `client_playbooks` |
| `runtimeStudioRecovery005r.test.js` | `studio_substral` |

## Supplementary comparisons

Use NODE_ENV=test with the same local toolchain, synthetic-only test environment, browser location and no database credentials. Run the following commands on detached clean checkouts. The file lists use Bash brace expansion. Do not add counts across commands that overlap.

```bash
# R and C1
npm run test:scout-owner-evidence
# Raw AMO diagnostic. Continue through the expected individual nonzero exits.
for file in packages/acquisition-mission/tests/*.test.js test/acquisitionMission.test.js; do
  NODE_OPTIONS='--require ./test/helpers/denyWebsiteEvidenceNetwork.cjs' node --test --test-reporter=tap "$file" || echo "Failed file $file"
done
# R, F, X and C1
node --test --test-reporter=tap --test-concurrency=1 test/{scoutPromotionEvidence,scoutReplenishmentReliabilityPostgres,scoutUnenrichedEnrichmentAgent,scoutFacilityBuyerEvidenceCompletion,anchorGovernedQualificationContinuity,anchorTriggerEventPlacesAttributionPostgres,hunterSpendControl,commandDeckOperatorBrief,livingCommandDeck,databaseRuntimePostgres}.test.js
node --test --test-reporter=tap --test-concurrency=1 test/{scoutDurableCleanInventory,scoutReplenishmentReliability,scoutUnenrichedQueueHygiene,scoutQueueAccountingPostgres,scoutFacilityBuyerContactResolution,promoteUnenrichedMissionGeography,scoutRecoveryDiscovery}.test.js
# X and C1 only
node --test --test-reporter=tap --test-concurrency=1 test/{hunterSearch005x,hunterSpendPostgres005m,scoutRestricted005x,prospeoRuntimeGrant005o,maxOperationalAuthorization,maxDecisionReceiptTruth,preparedRuntimeSchema005d,livingWorkspacePresentationBrowser,livingWorkspaceProjection,livingWorkspaceMaxNavigation,livingWorkspaceAuthenticatedGatewayPg18,livingWorkspaceProtectedGatewayPg18,livingWorkspaceProductionShapedPg18,livingWorkspaceGovernedDraftContract,livingWorkspaceGovernedDraftPostgres}.test.js
node --test --test-reporter=tap --test-concurrency=1 test/{livingWorkspaceGovernedDraftPg18Privileges,livingWorkspaceIssuerPg18Compatibility,scoutPromotionCohort,scoutPromotionRetention}.test.js
```

For standalone policy runs use exactly the jobs and environment in each target workflow. Keep the Scout owner and raw AMO diagnostics separate from the CI verdict. The six Hunter tests gated out of the common command run inside the disposable Hunter wrapper in run.sh. For F the original common fixture must still flag the missing decision_hash column.
