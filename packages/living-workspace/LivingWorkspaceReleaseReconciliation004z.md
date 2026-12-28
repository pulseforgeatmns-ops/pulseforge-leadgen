# 004Z release-head reconciliation

## Revisions and scope

- Authoritative release at the initial merge: `39b810330b0d9c9fd754ca250c55acba8d51191f`.
- Authoritative release then advanced to `af705e424195a82daacc9eb14ce769b590da4f31`. Candidate merge `9b23035964e0d5abb9e9b5653a8e894e436b60ad` incorporated it. The intervening change only increases the Signal opportunity browser test and Chromium launch timeouts; it does not change application behavior.
- Authoritative release advanced again to `8b9527c1dfaaa8923fc995b45647c0127ee2214d`. Candidate merge `156ec54dae472742b9475d99803318701604f3ad` incorporated dormant Atlas Stage B. Its five changed files are an offline Atlas acceptance document, three Atlas service files, and a PostgreSQL test. There is no new live route or server mount.
- Integrated 004Y source `feat/living-workspace-production-shaped-rehearsal-004y`: `bca3aa3b07305f4ce80b3638a46fda7ff73ec270`.
- Isolated branch: `feat/living-workspace-release-reconciliation-004z`.
- Merge commit: `a0407bb4d7b213350bc1af2598d4decbc0eaba0d`, with the two revisions above as parents. The final evidence commit adds this report and `test/livingWorkspaceReleaseStartup004z.test.js`.

All merges applied without textual conflicts. The release changes since the older 004Y base affect Max research objective status, ownership, binding, contract, reader, tests, and documentation. Those seven release files were retained byte for byte. The later Signal browser timeout and dormant Atlas changes were also retained byte for byte. Living Workspace's Max navigation files and projection are additive and do not replace those owners. The merged candidate passed the current Max P0-006 test on PostgreSQL 18.7.

## Actual application startup

`test/livingWorkspaceReleaseStartup004z.test.js` launches the real `server.js` with a whitelist of synthetic environment variables and a disposable PostgreSQL 18.7 instance. It starts from the production-shape revenue base fixture, applies the existing AMO schema contract, and adds bounded synthetic tenant, CRM, and objective records. It does not load a local `.env`. It verifies:

- `/healthz` returns 200; an anonymous Command Deck request redirects to login.
- A synthetic admin login issues a stored session. Authenticated Command Deck HTML and `/api/v1/command-deck` return 200.
- The canonical `livingWorkspace` model reads one stored prospect, strategic objective, and executable mission for tenant `1`, with their source identities intact. Existing `/api/prospects` and `/api/v1/amo/missions` reads return the same tenant's records.
- Switching the authenticated tenant through `/api/clients/active` changes the Command Deck projection and both existing read routes to tenant `10`; none returns tenant `1` records. An unauthenticated Max `/open` request is rejected with 401.
- A draft POST is 404. No `living_workspace_%` tables are created on normal startup. No issuer signing or gateway credential is supplied.
- Server shutdown leaves no application PostgreSQL connections.

The same populated startup probe against the release HEAD returned the same health, login, session, Command Deck, CRM, and AMO read responses. The release model has no Living Workspace field, as expected. Both revisions log errors from unrelated schema prerequisites absent in the bounded fixture, including `cie_interview_sessions` and older startup schema creation races. This verifies the named read routes and authority boundaries; it is not a complete historical production restore. Separate projection tests verify unavailable source semantics without substituting fixture objects.

The gateway route module is present only as an isolated, unmounted module. There is no `server.js` mount, automatic AMO handoff, retention scheduler, or draft outbound path. Existing Max and AMO execution owners remain unchanged.

## PostgreSQL and regression evidence

All PostgreSQL results below used synthetic data and disposable PostgreSQL 18.7. Commands ran on the merge candidate unless noted. `PATH` included the PostgreSQL 18 binaries, `LD_LIBRARY_PATH` their local libraries, and `MAX_P005_EXPECT_PG_MAJOR=18`.

| Verification | Candidate | Exact release baseline | Interpretation |
|---|---:|---:|---|
| 004Z real Express startup test | 1/1 | Matching manual probe | Real app and disabled authority verified within fixture limits |
| Living Workspace 004A–004Y, PG, gateway, issuer, presentation, retention, plus Max P0-006 | 139/139 | Not present | Integration candidate contracts pass; not production validation |
| Common session, tenant, deck, outbound, startup, Max P0-006 files | 186/186 | 186/186 | No new failures on identical command |
| Additional Living Workspace/platform browser lane | 185/185 | Not present | Presentation, tenant isolation, navigation pass |
| AMO full lane (`node --test ...packages/acquisition-mission/tests/*.test.js test/acquisitionMission.test.js`) | 498/544, 46 fail | 498/544, 46 fail | Exact inherited failures |
| Targeted AMO, outbound, Scout lane | 32/39, 7 fail | 32/39, 7 fail | Exact inherited SPEC-071 failures |
| Scout owner evidence lane | 201/206, 5 fail | 201/206, 5 fail | Identical baseline failures |
| CI plan contract lane | 67/67 | 67/67 | CI selection contracts unchanged |
| Max P0-006 and Scout diagnostic with PG18 binaries | 22/22 | 22/22 | Release P0 behavior retained |
| Signal opportunity Chromium browser after release-head advance | 1/1 | 1/1 | Newer release test timeout retained |
| Dormant Atlas Stage B PostgreSQL integration after second advance | 12/12 | 12/12 | Newer release authority boundary retained |

An initial Max P0-006 run without the PostgreSQL binaries in `PATH` produced 22 infrastructure hook failures on each revision. Rerunning both with the required PG18 environment passed 22/22. This environmental setup error is excluded from regression counts.

The PostgreSQL suites exercise the four Living Workspace migrations in dependency order: governed drafts, gateway authority, session snapshot, durable challenges. They cover absence before application, one-time application, immutable history, roles and grants, atomic challenge/claim consumption, audit rollback, populated rollback refusal, and safe forward recovery. The repository has no complete production historical schema fixture or migration ledger replay, so full historical replay and backup/restore of a production-shaped populated database remain unverified.

## Runtime and CI boundary

The application test supplies synthetic Stripe initialization placeholders only. It supplies no live provider, gateway, issuer, outbound, or production database credential; background workers and research workers are disabled. No production service, database, Render configuration, workflow, or P0 gate changed. The `full-regression.yml` workflow has a manual dispatch and is otherwise triggered by pushes to `main` or the authoritative release branch, so pushing this isolated branch cannot trigger that release push path. Hosted CI status must be reported separately from local results.

## Remaining gates and verdict

Repository compatibility is supported by the focused checks above, with no newly introduced failure in the compared suites. A complete historical migration replay and the broader hosted full-platform matrix are separate evidence requirements.

Production activation is **NO-GO**. It still requires independent Render issuer identity, signing-key custody, mTLS certificates, dedicated database roles and verified API identity, authorized migration application and recording, backup/restore proof, final retention and lawful-erasure policy, resolution of AMO/SPEC-071 and Scout baseline failures, independent P0 clearance, and explicit release authorization.

## Complete release-relative file inventory

The inventory below represents `git diff --name-status 8b9527c1dfaaa8923fc995b45647c0127ee2214d HEAD`. It is a repository candidate inventory only; none of these files is merged into the release branch.

```text
A	migrations/2026-12-14-living-workspace-governed-drafts.rollback.sql
A	migrations/2026-12-14-living-workspace-governed-drafts.sql
A	migrations/2026-12-15-living-workspace-gateway-authority.rollback.sql
A	migrations/2026-12-15-living-workspace-gateway-authority.sql
A	migrations/2026-12-16-living-workspace-gateway-session-snapshot.rollback.sql
A	migrations/2026-12-16-living-workspace-gateway-session-snapshot.sql
A	migrations/2026-12-17-living-workspace-review-challenges.rollback.sql
A	migrations/2026-12-17-living-workspace-review-challenges.sql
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
A	packages/max/workspace/LivingWorkspaceNavigation.js
A	packages/max/workspace/LivingWorkspaceSelectionContext.js
M	public/command-deck.html
M	public/command-deck/command-deck.js
A	public/command-deck/deck-response-guard.js
M	public/command-deck/living-command.css
M	public/command-deck/spatial-deck.js
M	routes/api.js
M	routes/commandDeck.js
M	routes/identityTenantSelection.js
A	routes/livingWorkspaceGatewayIsolated.js
M	routes/pilotOnboarding.js
M	routes/tenantWorkspace.js
M	routes/users.js
M	server.js
M	services/acquisitionMission.js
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
M	services/prospectWorkspace.js
A	standalone/living-workspace-authorization-gateway/README.md
A	standalone/living-workspace-authorization-gateway/callerAuthority.js
A	standalone/living-workspace-authorization-gateway/gateway.js
A	standalone/living-workspace-authorization-gateway/run.js
A	standalone/living-workspace-authorization-gateway/server.js
M	test/disposablePostgresHarness.test.js
M	test/helpers/disposablePostgres.js
A	test/helpers/livingWorkspaceRehearsalAppChild.js
A	test/helpers/livingWorkspaceRehearsalGatewayBootstrap.js
A	test/helpers/livingWorkspaceRehearsalGatewayChild.js
A	test/helpers/livingWorkspaceRehearsalIssuerChild.js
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
A	test/livingWorkspaceRenderReadiness004v.test.js
A	test/livingWorkspaceRenderTransport004w.test.js
A	test/livingWorkspaceRetentionErasureContract.test.js
A	test/livingWorkspaceTrustedAuthorityBoundary.test.js
M	test/sessionLifecycle.test.js
M	utils/sessionLifecycle.js
A	packages/living-workspace/LivingWorkspaceReleaseReconciliation004z.md
A	test/livingWorkspaceReleaseStartup004z.test.js
```
