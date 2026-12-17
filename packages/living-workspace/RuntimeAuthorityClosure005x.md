# 005X operational atomicity and restricted runtime authority

## Candidate and scope

Repository `pulseforgeatmns-ops/pulseforge-leadgen`. Branch `feat/living-workspace-operational-closure-005x` starts directly at remote `feat/living-workspace-runtime-authority-005w` (`94e44bb6f3b927123c89fb93c7a156dac4473d3f`). Remote `migration/render-current-main` was `fe621bb9fe235c9cfbeb25bf25089acfd9a0e9e0`, the first parent of 005W. Both matched the supplied references before implementation. No intervening release commits, merges or branch reconciliation. Use `git log -1 --format='%H %P' -- packages/living-workspace/RuntimeAuthorityClosure005x.md` for this evidence commit and direct parent.

Only synthetic identities, isolated PostgreSQL 18.7 and local test transports were used. No changes to production, grants outside disposable tests, credentials, provider settings, workers, endpoints, P0 controls, retention or execution authority. No hosted workflow request. Node v24.22.3. Separate detached worktrees supplied the two comparison baselines.

## Operational decisions and evidence

### A. Queue and CRM

005W committed company/prospect writes before a DELETE denied with 42501. Both insert and existing-contact paths left the source eligible. The durable disposition already recognized by `utils/scoutEnrichmentEligibility.js` is a queue-terminal note. The selector evaluates this before retries, cooldown or geographic reconsideration.

* `scripts/promoteUnenriched.js` now obtains a nonblocking advisory session lock keyed by source and tenant, compares the actual queue identity and rejects completed, missing or mismatched rows. A busy contender does no provider work. The lock spans enrichment without an open transaction, so independent quota and method records survive a later rollback. A broken connection is discarded. The shared pool needs spare capacity for accounting. Exhausted capacity refuses promotion.
* The CRM transaction locks the exact source FOR UPDATE after evidence acquisition, checks identity and notes again, reruns the existing Tenant 10 ownership/suppression gate, and serializes canonical company and email matching. The existing company helper uses the same connection without nested transaction control. Case-insensitive ambiguity, cross-company or cross-tenant identity, review holds and DNC cannot produce a successful completion. The final tenant, company, prospect and email join must match before one guarded UPDATE records `canonical_promotion` and prospect ID. A failed check or SQL write rolls back local CRM work. No queue DELETE. The CLI also skips completed rows.
* Prior partial recovery requires the exact source reference in prospect notes plus tenant, company domain, canonical eligibility, verification time, method and observed provenance. It checks the locked identity again. An ambiguous marked prospect fails closed. No recovery by company name alone. A rollback with no trusted surviving contact may require a new metered lookup. This makes no exactly-once transport promise.
* The release-role test rejects wrong tenant and substituted company before transport and a source change during enrichment before persistence. Synthetic CHECK faults on prospects and terminal queue UPDATE each roll back the CRM insert with original queue notes intact. Prospeo quota moves from two to four across the two faults. Concurrent retry produces one promotion and one busy refusal. The worker's actual classifier returns `terminal_excluded`. Replay and DNC checks spend nothing. Reopening only the synthetic queue reproduces the old partial state and recovers the verified ID without transport. A second eligible source updates that same prospect. Both rows carry terminal notes and one prospect remains. Direct DELETE returns 42501.

### B. Scout

005W installed a mission and previewed a grant but FOR SHARE required an UPDATE privilege absent from the permanent quarantine relation. Grant installation failed with 42501. The new fixed operation returns a boolean and takes the original row lock. It cannot write or resolve quarantine.

| Caller | Existing dependency | Additional capability and ownership | Evidence and failure behavior |
|---|---|---|---|
| `liveBindings` in a locked grant transaction | Runtime SELECT on `anchor_email_quarantines`, existing mission, program, operator, maintenance and grant checks | Database owner installs `public.pf_runtime_lock_quarantine(text)` through the offline operation installer. Only `pulseforge_runtime` receives non-grantable EXECUTE. No PUBLIC access. | Missing operation 42883 leaves zero grants. Wrong or absent 64-hex hash returns false. Mismatched binding refuses installation. Other login and direct INSERT, UPDATE, DELETE receive 42501. |
| Promotion and recovery | SELECT, INSERT and UPDATE on companies and prospects, SELECT and UPDATE on scout_unenriched, existing advisory locks and eligibility reads | None. Existing owners and release grants retained. | Two interrupted writes, replay, wrong tenant and restricted successful recovery as above. |
| Max local decision | Existing session, user, tenant, account, activity and expectation reads, tenant-scoped decision, intent, expectation, AO task and attention writes and receipt reads | None. Existing stores, transaction helper and advisory lock only. | Authorized write and read, interrupted statements, rollback, 409 and retry below. |

The fixed SQL uses SELECT EXISTS over public.anchor_email_quarantines WHERE tenant_id='10', decision_hash equals the argument, id equals 'quarantine_' concatenated with the argument and the argument matches 64 lowercase hex digits, FOR SHARE. The existing inspector requires exact SQL, volatile SQL SECURITY DEFINER, owner identity, boolean result, fixed pg_catalog and pg_temp search path, controlled table ownership and ACL. It refuses altered definitions. A future owner must review the offline plan and install the operation before a restricted rollout. There is no runtime installer or direct mutation fallback.

`test/scoutRestricted005x.test.js` uses the release inventory over the minimal Scout fixture, omitting absent lifecycle INSERT columns and installing just this operation. The existing quarantine validator still runs. A separate connection's FOR UPDATE NOWAIT fails with 55P03 until COMMIT, then succeeds. Changed source, conflicting grant, revoked grant and expired window are refused. Installation and idempotent repeat succeed. The synthetic research cycle completes with candidate rows and positive receipt reservations while preparation is forbidden and the transport guard counts zero external attempts. The separate owner suite exercises expiry in flight, revocation, accounting and parked candidates. Full role preflight runs in the independent database runtime fixture, never inferred from this subset.

### C. Max

005W left a decision after failed intent INSERT. Duplicate detection prevented repair. The service initializes schema helpers before checkout and rebinds the existing stores inside `withAttentionTransaction`. A tenant advisory transaction lock serializes local evaluations. A final SQL probe prevents a caught failed statement from becoming a false success. No external call, dispatch or retry loop was added.

| Decision path | Boundary |
|---|---|
| Evaluate | Existing authorization resolves current actor and tenant before the service. Initial and final decision, applicable intent, verification, expectation, task and attention writes share one commit. Receipt is returned after commit. |
| Expectation scan | The existing scan uses state and decision stores without an attention adapter. All local scan writes use one transaction. No new notification behavior. |
| Ingestion follow-up | Local reevaluation, expectation resolution, supersession and attention sync share the transaction. The preceding ingestion remains a separate owner. |
| Approval required, prohibited, no action | Existing classifier and receipt policy remain authoritative. No bypass, new action or approval. Class C and D refusal are policy tests. The real route also returns NO_ACTION_RECORDED for an open window. |

Authenticated POST /api/v1/max/decisions/evaluate and GET /api/v1/max/decisions/:id/receipt use actual Express cookies. Admin evaluates, the Tenant 10 manager replays the same ID and both retrieve the executed receipt. Anonymous access, tenant 11 selectors, deactivation and demotion are denied. Synthetic decision, intent, task and attention constraints force HTTP 500. No corresponding partial decision survives. Concurrent retries after downstream faults return one new and one duplicate result with exactly one intent, AO task and attention record. Removing an intent in the disposable copy yields 409 decision_incomplete on evaluation and receipt with no extra task. Pending authorized/executing rows and executed records without matching verified intent or required task fail closed. No speculative replay or history repair. The legacy scan does not require an attention row, so absence of that row alone is not evidence of historical corruption. There is no separate mandatory decision audit INSERT to fault. Gateway audit rollback is covered independently.

## Provider terminal acceptance

Network-denied fixture in `test/helpers/runtimeAuthority005w.js` uses the checked application pool, synthetic Axios responses, website pages, robots response and deterministic verifier. All entries below passed for their stated boundaries. S, I and U denote SELECT, INSERT and UPDATE. No change to provider limits, reservation logic or table grants.

| Caller | SQL and observations |
|---|---|
| reserveApiCall and settleApiCall | Policy S, advisory lock, totals, ledger api_usage_events SIU. Refusal stops transport. Conditional settlement retains attribution and HTTP outcome. |
| legacyTextSearch | Three mission-bound places_api_requests inserts, 200/503/200. Ledger ok/uncertain/ok. |
| legacyPlaceDetails | Same sequence. Thrown 503 remains uncertain. |
| v1SearchText | 200/503/200, ok/error/ok. |
| v1PlaceDetails | 200/503/200, ok/error/ok. |
| geocodeAddress | 200/503/200, ok/error/ok. Paused and exhausted limits block before transport. Separate 005V attribution fault coverage retained. |
| enrichProspects.run | Hunter metering, company and prospect reads, phone update, prospect-scoped agent_log failed then success. |
| sameCompanyContactRecovery.resolveAlternateContacts | Real metered Hunter caller with other sources empty. Ledger agent same_company_recovery, 429/error then 200/ok. Paused and exhausted calls add neither transport nor ledger events. No alternate contact admitted by this test. |
| leadgen.enrichWithHunter | Synthetic failure returns null, retry resolves. Prospeo-open fallback records email_enrichment_method hunter. This direct helper has no Hunter reservation SQL. No inferred spend enforcement beyond existing callers. |
| server.js search helper | Isolated actual helper, missing key, thrown error and successful retry. Search-only output has no terminal SQL. No SSE listener or live search. |
| enrichWithProspeo and runEnrichmentChain | api_usage SIU on day and API, method audit I. Error then success consume two quota entries. A separate 429 logs skipped, retries successfully, increments quota once for the logical call and leaves breaker open. Next call does no HTTP. No per-attempt dollar settlement is implied. |
| promoteRecord | Terminal queue UPDATE plus company and prospect SIU under release policy, including existing canonical recovery, concurrent retry and failure paths in A. |
| scoutUnenrichedEnrichmentAgent.run | Scheduled-path function invoked manually. Injected failure then unresolved retry, queue bookkeeping and two retry_unenriched audits. |
| tieredEnrichmentAgent.run | Scoped website crawl. Invalid verifier leaves one open manual row, valid Bouncer-shaped retry writes prospect verification and company practice area. Manual row resolves. Duplicate run attempts zero prospects. Three tiered_enrichment_run audits. |
| tieredEnrichmentAgent.processProspect | Two incomplete bucket-A passes upsert one open manual row by tenant and prospect. |

Synthetic results prove only the exercised local SQL and transport decisions. Live yield, remote deduplication, actual spend and provider availability remain unverified. Legacy direct Hunter lookups must not be described as covered by meteredHunterDomainSearch.

## Isolation and preparation

The disposable runtime fixture contains the four protected migrations in persistence, gateway authority, session snapshot and durable challenge order. The actual release policy preflight succeeds after installation. Catalog checks find zero accessible protected columns and no membership in gateway, challenge, key-admin or migration-owner roles. Direct draft read, revision UPDATE, review INSERT, claim read, key DELETE, trigger alteration and ownership change all fail with 42501. Tests separately cover signed evidence, mTLS, exact review, claim replay, transactional audit failure, session invalidation, cross-instance challenges and outages. Review stays content_review_only with sendAuthority false. No application mount, signing-key administration, AMO authorization or outbound change.

All 57 owner preparation phases pass within the unchanged 005W recovery fixture boundaries. The full phase-to-file inventory is [the 005W owner recovery matrix](RuntimeAuthorityClosure005w.md#owner-recovery-by-original-phase). All 20 matching recovery files ran in C. No change to transactional preparation, receipts, controlled startup, policy tables, operational alerts, default-off behavior or rollback controls.

## Reproduction and comparison

Use Bash at repository root with PostgreSQL 18.7 binaries on PATH and the matching shared libraries. The harness creates disposable clusters. Counts overlap and must not be summed. Cells show passes/total unless otherwise specified. Missing suites are absent from that tree or candidate-only. Release lacks the combined C fixtures. A and B cover the common platform and Max authorization subsets.

| Run | Release | 005W | 005X |
|---|---|---|---|
| A platform, CRM, AMO, outbound, Command Deck | 198 pass, 8 fail, 1 cancelled | same | same |
| B Max and session | 106/106 | 106/106 | 106/106 |
| C recovery, prepared Express restart, browser, gateways, providers and alerts | unavailable | 145/145 | 145/145 |
| D runtime with alerts | 20/20 | 32/32 | 35/35 |
| E restricted runtime alone | 17/17 | 29/29 | 32/32 |
| F signal, Scout, queue and Max drivers | 48/48 | 50/50 | 49/49 |
| G Scout candidate accounting | 6/6 | 7/7 | 6/6 |
| H additional promotion, eligibility and provider fixtures | 195 pass, 1 fail, 6 skipped | same | same |
| I dedicated restricted Scout | — | — | 1/1 |
| J owner Scout research cases | — | — | 57/57 |
| K draft persistence, role isolation and 004Y rehearsal | — | — | 19/19 |
| L search-only Hunter | — | — | 1/1 |

005W D/E included passing characterizations of failed promotion and incomplete Max persistence. 005W F/G included the lock-denial characterization now replaced by I in a separate process so the shared pool binds to the restricted identity. J is independent of the 57 owner preparation phases.

A reproduces seven SPEC-071 failures (stage entry, routing, one-item replay, Paige integrity, provider success, provider failure and idempotency), clientContextSeed simulated boot and one AO mailbox cancellation during setup on all three trees. H independently reproduces serviceArea.test.js out-of-area refusal on all three trees. Its fixture forbids all writes while the existing geography gate persists a terminal reason before enrichment. The test remains unchanged. H skips six standalone database cases without API_USAGE_TEST_DATABASE_URL. C runs them through hunterSpendPostgres005m with its disposable URL and checks nine nested passes and zero skips.

The prepared Express case in C exceeded its internal 45-second timeout during overlapping heavy runs on 005W and 005X. Isolated reruns passed without timeout changes. No additional cancellations or skips in the reported passing suites. Development failures in the route dependency mocks, SQL mock expectations and website and terminal-note fixtures were corrected and rerun. No new failure in the final matched checks. Previously reported SPEC-118, 46 AMO, five Scout owner-evidence, mission, Signal and PostgreSQL client environment failures remain separately unclosed. These focused runs cannot establish full-platform or hosted CI clearance.

```bash
# A
node --test --test-concurrency=4 test/{maxOperationalAuthorization,maxExpectationVerificationPostgres,scoutBoundedResearchAuthorityPostgres,paigeModelSelection,atlasArtifactStorePostgres,crmEmailProvenance,signalHistoricalStats,governedOutboundContextInvariant,commandDeckOperatorBrief,placesCostAttribution,tieredEnrichment,clientContextSeed,aoCommunicationIdentity}.test.js packages/acquisition-mission/tests/spec071ExecuteOutbound.test.js
# B
node --test --test-concurrency=4 test/{maxDecisionExecution,maxStateDecision,maxUnderstandingDecisionBoundary,maxDecisionReceiptTruth,sessionLifecycle}.test.js
# C
node --test --test-concurrency=4 test/runtime*Recovery005*.test.js test/preparedRuntimeSchema005d.test.js test/livingWorkspace{PresentationBrowser,AuthenticatedGatewayPg18,ProtectedGatewayPg18,IssuerPg18Compatibility}.test.js test/{hunterSpendPostgres005m,prospeoRuntimeGrant005o,runtimePlacesTerminalGrant005v,maxOperationalAuthorization}.test.js packages/max/operator/tests/operationalAlerts.test.js
# D
node --test --test-concurrency=4 test/databaseRuntimePostgres.test.js packages/max/operator/tests/operationalAlerts.test.js
# E
node --test --test-concurrency=4 test/databaseRuntimePostgres.test.js
# F
node --test --test-concurrency=4 test/{maxSignalIngestionPostgres005m,scoutCandidateTicketsPostgres,scoutCandidateEnrichmentHandoffPostgres,scoutResearchCandidateAccountingPostgres,scoutUnenrichedEnrichmentAgent,scoutResearchContinuityPostgres,maxP005PackageEDriverPostgres,maxP005PackageFGovernancePostgres}.test.js
# G
node --test --test-concurrency=4 test/scoutResearchCandidateAccountingPostgres.test.js
# H
node --test --test-concurrency=4 test/{serviceArea,websiteOwnerEvidence,scoutPromotionEvidence,scoutRecoveryDiscovery,anchorResearchProviderPauseRoots,promoteUnenrichedMissionGeography,scoutDurableCleanInventory,scoutFacilityBuyerContactResolution,outboundInventory,scoutResearchOnlyGrant,hunterSpendControl}.test.js
# I
node --test --test-concurrency=4 test/scoutRestricted005x.test.js
# J
node --test --test-concurrency=4 test/scoutResearchOnlyGrantPostgres.test.js
# K
node --test --test-concurrency=1 test/livingWorkspace{GovernedDraftPg18Privileges,GovernedDraftPostgres,ProductionShapedPg18}.test.js
# L
node --test test/hunterSearch005x.test.js
```

## Historical replay and verdicts

History inspection of both source tips and SQL history found no canonical CREATE TABLE predecessor for pending_comments. The phaseA2Preview script and test tables are synthetic. The June 23 LinkedIn migration starts with ALTER TABLE. The June 22 Closer migration prompts for a commit decision. Both historical gates remain open. Neither migration was changed or replayed to infer approval.

| Gate | Verdict |
|---|---|
| Prospeo atomic correction | PASS for restricted new, existing and marked partial recovery |
| Scout grant correction | PASS for the constrained lock, research cycle and separate full role preflight |
| Max atomic correction | PASS for the tested local operation and refusal contracts |
| Remaining provider terminal SQL | PASS within the synthetic matrix above |
| Historical replay | BLOCKED by operator choice and authoritative predecessor |
| Repository | GO for isolated 005X operational corrections and review. Full release acceptance remains NO-GO. |
| Production role transition | NO-GO |
| Living Workspace activation | NO-GO |

Future production steps require separate approval and evidence for API identity, grant transition and owner installation, migration recording and isolated restore, private issuer and gateway identities, signing custody, mTLS, policy finalization, baseline failures and independent P0 clearance. Preserve the outbound hold and kill switch, Max and Scout gates, 004G, tenant and session controls and interim no-automatic-deletion policy.

## Changed files relative to 005W

```text
A	packages/living-workspace/RuntimeAuthorityClosure005x.md
A	packages/max/decisionExecution/store/completeness.js
M	packages/max/decisionExecution/store/postgresStore.js
M	routes/maxDecisionExecution.js
M	scripts/database/runtime-operations.cjs
M	scripts/promoteUnenriched.js
M	services/maxDecisionExecutionService.js
M	services/scoutResearchOnlyGrant.js
M	test/databaseRuntimePostgres.test.js
A	test/helpers/promotionPool005x.js
M	test/helpers/runtimeAuthority005w.js
M	test/helpers/scoutResearchOnlyFixture.js
A	test/hunterSearch005x.test.js
M	test/maxDecisionReceiptTruth.test.js
M	test/maxOperationalAuthorization.test.js
M	test/outboundInventory.test.js
M	test/scoutFacilityBuyerContactResolution.test.js
M	test/scoutPromotionEvidence.test.js
M	test/scoutResearchCandidateAccountingPostgres.test.js
A	test/scoutRestricted005x.test.js
M	utils/scoutUnenrichedQueueHygiene.js
```
