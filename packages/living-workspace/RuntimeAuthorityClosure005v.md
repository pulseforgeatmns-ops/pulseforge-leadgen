# 005V provider and Max runtime authority acceptance

## Revisions and scope

Remote `feat/living-workspace-recovery-authority-005u` remained at `e75d6084d401e92aa9b468abae435742bfc93277`. The authoritative `migration/render-current-main` advanced from the supplied `ca70c222a4f057a92ed7b7c6f75a0b7e2850547c` to `fe621bb9fe235c9cfbeb25bf25089acfd9a0e9e0` through `ad3fa195`, `04a0b07a`, `facd761e`, `9899e503`, PR #1331 merge `3f5398e9`, `86dfc24e` and PR #1333 merge `fe621bb9`. This branch starts at the exact 005U revision and does not merge release. No production, provider, migration, release, outbound, or P0 state was changed.

The intervening release work separates Max P0 runtime and schema ownership and changes the login initializer and several runtime modules. It overlaps 005U's `middleware/auth.js`, `routes/api.js`, `routes/setter.js`, AO schema helpers, Signal schema, and related runtime ownership. In particular release moves Setter schema ownership to `utils/setterSchema.js` while 005U prepares `routes/setter.js`. PR #1333 additionally changes Max research objective alert routing and `utils/agentObservability.js`; its files were not changed by the 005V diff and its new tests were not run on this isolated branch. The release runtime grant policy is a separate, newer contract. This 005V branch's disposable manifest is not a replacement for it; integration requires a semantic reconciliation and the release's own P0 acceptance.

## Provider terminal SQL matrix

| Path and entry | Gates, provider and terminal SQL | Evidence on this branch | Remaining limit |
|---|---|---|---|
| Hunter, `enrichProspects.js` via `utils/hunterSpend.js` | Tenant/pilot and spend checks precede Hunter transport. Reservation/settlement use `api_spend_policies` and `api_usage_events`; CRM and `agent_log` record outcomes. | Prior `hunterSpendPostgres005m.test.js` bounded six-case PG stub, rerun green. | Other Hunter entry branches and real provider reliability not established. |
| Prospeo enrichment, existing quota helper and callers | Quota `api_usage(api,day,count)` precedes provider; downstream prospect and agent audit writes depend on response. | `prospeoRuntimeGrant005o.test.js` proves exact quota ledger grants and 42501 denial, rerun green. | Response-to-CRM/audit terminal SQL, failure settlement, retry and exact restricted grants remain unverified. |
| Places legacy text search, `utils/placesApi.js:legacyTextSearch` | Research pause and spend policy precede transport. `reserveApiCall` INSERTs `api_usage_events`; `settleApiCall` UPDATEs status; `recordPlacesRequest` INSERTs `places_api_requests` with its BIGSERIAL sequence. | New `runtimePlacesTerminalGrant005v.test.js` uses a synthetic fetch, no-CREATE PG18.7 role, bounded limits and strict attribution. It proves pre-transport 42501, success, 503 failure bookkeeping, and terminal attribution denial after revoking INSERT. | No durable request-level idempotency was proven. Strict attribution fails closed **after** transport and settlement, so a missing terminal grant cannot prevent a provider call. The test does not establish all Places endpoints, tiered CRM/manual queue, or real-provider behavior. |
| Tiered Places and other Places endpoints, `utils/tieredEnrichment*` and `utils/placesApi.js` | Research/spend gates, tier-specific provider request, prospect/manual queue and audit persistence. | Existing module tests rerun green. | Branch-specific SQL, failure/retry, and exact restricted role not established. |
| Scout/research and scheduled provider workers | Existing pause, research budget and P0 controls; provider-dependent mission, candidate and audit effects. | Existing authority tests only. | Active branch inventory and response-to-terminal restricted SQL remain unverified. Disabled/unreachable routes have not been promoted to active acceptance. |

The new grant is confined to the disposable manifest `test/fixtures/runtimePrivileges005g.sql`: `INSERT` on the 32 named `places_api_requests` columns used by `recordPlacesRequest`, and `USAGE` on `places_api_requests_id_seq`. `runtimePlacesTerminalGrant005v.test.js` first denies at `api_usage_events` reservation with no INSERT and zero stub calls; then grants the existing reservation/settlement columns and the named attribution columns/sequence, verifies rows, revokes attribution INSERT, and observes `places_attribution_unconfirmed` with no extra attribution row. It asserts public-schema CREATE is denied. Existing ledger grants remain unchanged. The sequence grant is required by BIGSERIAL; it is not a table or schema ownership grant. This proves one bounded Places path, not all provider terminal grants.

## Max decision and audit matrix

| Boundary | Evidence | Status |
|---|---|---|
| Authenticated caller, tenant and role | `routes/maxDecisionExecution.js` retains auth, admin/manager and operational-scope checks. `maxOperationalAuthorization.test.js` reran role/tenant/stale identity denials. | Route contract PASS; restricted transaction unverified. |
| Subject and operational identity | Owner-role `maxExpectationVerificationPostgres.test.js` reran scoped expectation, prospect and AO checks. | Objective/mission and missing-record restricted-role action path unverified. |
| Decision evaluation | `runtimeMaxDecisionGrant005u.test.js` reran no-action INSERT denial, retry and no-CREATE PG role. | Bounded no-action PASS. |
| Action intent and audit/attention | Owner-role expectation test reran persistence, readback, replay, failure and attention. `PostgresDecisionStore.persistActionIntent` writes 12 named columns of `max_operational_action_intents`; the pipeline may also write expectations, AO tasks and attention. | No authenticated restricted-role transaction, precise grant-removal test, rollback or full audit proof. No Max decision/action grant was added to the disposable manifest. |
| Specialist execution | No Max command, route or executor changed. | No new authority. |

The newer release Max P0 runtime grant design and the 005U prepared-schema design must be reconciled before a Max grant addition is justified. An owner-role action test or a route mock is insufficient to authorize the ordinary runtime role.

## Protected boundary and historical replay

The disposable `livingWorkspaceGovernedDraftPg18Privileges.test.js` and `livingWorkspaceProtectedGatewayPg18.test.js` pass their role-separation, immutable-history and atomic gateway checks. The authenticated gateway suite passes session, tenant, signer, CSRF, replay and cross-instance denial. No ordinary API grant to protected draft, claim, key or migration-owner objects was added. These tests establish isolated PG behavior, not production credential custody.

The release commits did not modify `migrations/2026-06-22-closer-status-fix.sql` or `migrations/2026-06-23-linkedin-slot-test.sql`, and no authoritative `pending_comments` predecessor was found in the release tree. The Closer migration still requires the operator's decision; the LinkedIn migration still requires its authoritative schema predecessor. Complete historical replay remains **blocked**. The 57/57 bounded 005U owner-preparation result remains present in ancestry; a representative 005U owner suite reran green. The 57 phases were not all rerun on this branch.

## Verification

All PG runs used local disposable PostgreSQL **18.7**, synthetic identities and provider stubs, with `PATH=/workspace/work/pg18/usr/lib/postgresql/18/bin:$PATH` and `LD_LIBRARY_PATH=/workspace/work/pg18/usr/lib/x86_64-linux-gnu`. No live provider was called.

| Test command (`node --test` plus paths) | Result | Comparison |
|---|---|---|
| `test/runtimePlacesTerminalGrant005v.test.js` | 1/1 pass | New bounded evidence. |
| `test/runtimePlacesTerminalGrant005v.test.js test/runtimeMaxDecisionGrant005u.test.js test/maxOperationalAuthorization.test.js test/placesCostAttribution.test.js test/tieredEnrichment.test.js test/prospeoRuntimeGrant005o.test.js test/hunterSpendPostgres005m.test.js test/livingWorkspaceGovernedDraftPg18Privileges.test.js test/livingWorkspaceProtectedGatewayPg18.test.js test/runtimeUsersRecovery005u.test.js` | 74/74 pass | No regression in this focused 005U foundation/provider/authority set. |
| `test/maxExpectationVerificationPostgres.test.js test/livingWorkspaceAuthenticatedGatewayPg18.test.js test/livingWorkspaceIssuerPg18Compatibility.test.js test/runtimeSignalMaxCommunicationRecovery005u.test.js test/anchorPortalSecurity.test.js test/aoProspectRoutingApi.test.js` | 47/47 pass | No regression in this focused Max, gateway, tenant, AO and owner recovery set. |
| `test/preparedRuntimeSchema005d.test.js` | 1/1 pass | Disposable grant manifest still supports prepared Express, cron and denial checks. |

No browser, full-platform CI, all-provider matrix, or exact current-release test comparison was run. Historical inherited SPEC-071 (seven), AMO (46), Scout (five), SPEC-118, mission, Signal, `psql ENOENT` and AO setup failures are not classified as fixed or new here. The advanced release head has an independent privilege architecture, so the absence of new failures in this branch's focused tests does not establish release compatibility.

## Verdict

**005V repository acceptance: NO-GO.** The bounded Places path and prior Hunter/Prospeo quota evidence pass, but active provider branches and authenticated restricted-role Max action/attention/audit remain unverified. Historical replay is blocked. **Production: NO-GO.** Release reconciliation, dedicated runtime identities, infrastructure, authorized migration, full CI and P0 clearance remain separate gates. No default-off Living Workspace authority, AMO approval, outbound or retention behavior changed.
