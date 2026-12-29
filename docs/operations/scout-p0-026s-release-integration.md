# SCOUT-P0-026S release integration

## Decision

**Protected release review — NO-GO for advancement.** The two requested integration defects are corrected in the isolated candidate. The selected PR regressions still demonstrate a conflict between protected release expectations and the early Scout exclusions. The branch is available for independent inspection. No protected merge was made.

**Production retest — NO-GO.** The unresolved release checks below preclude qualifying a production candidate. A later retest would also need a separately reviewed authority. This work conveys none.

| Input | Git revision |
|---|---|
| First parent, migration/render-current-main | `4bdcaec7e00d5864e08c032af939c8e4279a21c8` |
| Second parent, Scout 026R | `71964506ecb0ba4e799d5409dac30afcf12b89f5` |
| Integrated implementation | `3119ed396a9bcd2cf5a79bce2ff489113043e640` |

The protected tip matched the supplied revision. The isolated branch is `review/scout-p0-026s-4bdcaec7`. Publication adds only this assessment and its results. The evidence archive records the publication ID and the post-push reference check separately to avoid self-reference.

## Conflict and compatibility

The reviewer ZIP matched SHA-256 `ce37678e6250416515b99eda1da9a27540f0df51c93c5049fbf2c94c673e0b3a`. All 16 manifest entries, the offline audit, nested archives and 1,245 source blob IDs were checked. Before resolution, the three-way comparison identified one content conflict, in `services/scoutQueueRecovery.js`. The queue test and hygiene helper combined automatically.

The protected writer moved canonical persistence inside one transaction, constrained the database handle and separated raw queue identity from the qualification projection. The Scout side added operator review checks and governed decision readback. The resolution preserves the frozen query-only adapter, source row, separate qualification row, matching admission and claim, source lock, and final source verification. It checks autonomous reviews immediately before canonical persistence and orders final review confirmation after provisional outcome persistence for both drivers. The authority fence, decision identity, inventory reconciliation and transaction-matched handoff remain in place. A competing committed review blocks promotion. A racing writer is ordered by the database through commit or rollback. The writer, source and ordering checks include the six P ordering observations, changed evidence, terminal write failure and an explicit assertion that no provisional CRM or handoff record survived rollback. Incurred usage stays recorded.

026R reconstructed only the legacy single-attempt preimage. The release writer terminates canonical promotion at three attempts with a richer evidence payload. The new reader accepts exactly the two writer shapes. It reconstructs the admission preimage in memory and verifies the exact terminal serialization. Canonical validation uses the same payload builder as the writer, the persisted candidate fields, the handoff prospect and a strictly round-tripping ISO timestamp. The writer clock is independent of the database transaction clock. No independent signed timestamp exists for comparison. The admission digest and stored sources are rechecked, together with tenant, mission, program, authority, decision, company, prospect, review, suppression and exhaustion controls. No extra attempt counts, mixed formats, fallback decisions, receipt updates or backfills are authorized. No product changes were made to purchasing, discovery eligibility, thresholds, budgets or targeting during integration.

| Queue state | Frozen 026R | Integrated A and B |
|---|---|---|
| Original row | Original decision, legacy | Original decision, canonical |
| Legacy promoted, 1 attempt | Original decision | Original decision |
| Release canonical_promotion, 3 attempts | Identity mismatch | Original decision |
| Canonical note, 1 attempt | Identity mismatch | Identity mismatch |
| Legacy note, 3 attempts | Identity mismatch | Identity mismatch |
| After rollback | Original decision | Original decision |

Every cell was observed on two prospects with both original queue and governed inventory identifiers. The supplied reviewer accepted the baseline and both integrated runs. Both actual integrated originals were canonical and the two committed decisions were recovered without additional qualification writes.

## Acceptance and reconciliation

PostgreSQL 18.7 served the disposable fixtures. Restricted business operations used `pulseforge_runtime` and production uniqueness constraints. Owner connections prepared synthetic state, performed corruption probes or checked rollback. No real providers or production credentials were used.

| Coverage | Historical fixtures A | Integrated fixtures B |
|---|---:|---:|
| Prior distinct results by published counting method | 2,513 | 2,513 |
| Corresponding Node executions including repeated trials | 3,521 | 3,522 |
| Selection 00 | 76 | 77 |
| Prior focused qualification checks | 71 | 71 |
| Original acceptance | 40/40 × 4 | 40/40 × 4 |
| Qualification readback | 28/28 × 4 | 28/28 × 4 |
| Independent receipt controls | 7/7 × 2 | 7/7 × 2 |
| Additional receipt controls | 8/8 | 8/8 |
| Compatibility reviewer | Pass | Pass |

The 2,513 comprise 2,321 earlier distinct results, 112 supplemental results and 80 Node nodes in one original 40-scenario trial. The execution count includes four such trials. B adds one release rollback test. Each readback trial recovered all 16 clean winners through both identifiers, returned the original decisions with zero added decisions, and withheld all 12 other cases. Each pair of trials also passed four positive mission-inventory controls. Two concurrent readers in separate processes observed the same decisions. Two successive qualifying cycles in one database advanced distinct businesses, prospects and transaction-matched commits from one to two. The tests join handoff, verified prospect, company, decision and outcome on PostgreSQL xmin. Historical protections, replay, restart, successor, suppression and concurrency assertions all passed. No unsupported promotions, unauthorized claims, duplicate operations, extra qualification decisions, external transports or outbound items were observed in that acceptance coverage.

The receipt mutation matrix ran 38 subcases per driver, covering missing or malformed JSON, repeated keys, duplicate or mixed markers, wrong attempt counts and prospects, changed source prefixes, omitted or altered payload fields, unrelated prospect isolation and restoration. The complete fixed and autonomous runs passed 43 and 40 Node checks respectively. The separate fixed HTTP run passed 31, including the conditional 006J operator admission.

A retains queue blob `5c151eb513504f077186102a35442812dea20573` and original assertion sources. The raw historical sealed-window setup lacks the predecessor delivery now enforced by release. An unmodified Q pilot stopped at `scout_queue_canary`. For A selection 00 and focused Q only, the runner checks the original blob and a separately pinned temporary copy containing the exact additional release predecessor setup. Removing the insertion must reproduce the original bytes. No original assertion was removed or edited. B uses the combined queue blob `1818ab953032461a7b64737a9ac2810276b4166b` and release cleanup. The derived runner verifies the post-patch blob for each same zero-fuzz patch, preserves patch digests and compares each selection's full passing-name multiset. The supplied loopback patch applies only to the disposable helper in the reviewer exports. Separate native Unix socket and cleanup checks passed. No timeout increased.

## Release schema and checks

The native full-schema rehearsal passed 35 checks, including the owner runtime-role plan and restricted verification after the four protected Living Workspace migrations. With `PF_PREPARED_RUNTIME_SCHEMA=1`, runtime planning reported no missing objects, blockers, changes or missing operations. The one-program partial unique index accepted a revoked history and rejected a second non-revoked program with SQLSTATE 23505. Both queue indexes and all three short-name columns were present. A real quarantine row lock blocked NOWAIT with 55P03. Direct marker access failed with 42501 and the fixed Boolean function succeeded. Schema creation, direct quarantine mutation and event rewriting were denied. No protected migration, rollback, role policy, dependency manifest or lockfile was changed.

Release checks passed for 005X (1), 005D (1), 006N (7), promotion evidence (20), and Emmett marker (1). The optional local release-target list passed 49. These overlap other counts. The published correction retains the existing release schema and runtime restrictions.

The Node 22.24.0 planner selected ten suites. Global, Signal V1, Paige social, Anchor outbound, decision shadow, revenue PostgreSQL, walkthrough, SPEC-245 evidence, Anchor canonical outbound and Studio Substral ran in isolation. Planner contracts passed 101/101. Of 47 local regression commands, 44 passed. Latest whole-command TAP totals were 4,861 passes, 11 failures, four skips and zero cancellations across 4,876 executions. Overlapping suites are counted by execution here. The separate network-disabled caller image import also passed.

| Red command | Latest whole run | Remaining observation |
|---|---:|---|
| 16, Anchor outbound | 1,324/1,325 | One supervised worker reported `worker_outcome_uncertain` at its fixed deadline. The unchanged worker file passed 9/9 twice alone. The whole command remains red. |
| 29, durable Scout candidate pipeline | 218/227 | Six failed leaf checks and three enclosing failures in backlog, research grant and accounting. |
| 30, evidence cursor | 68/69 | A previously blocked, attempted identity is correctly excluded by Scout but expected due by this release test. |

The complete expanded queue file ran in command 16. All its assertions, including rollback, passed on the final whole run. The four skipped maturity/routing checks depend on private retained-cohort files or a separate import database configuration absent from this isolated environment. The remaining portable controls ran. No substitute cohort was invented. No external traffic was allowed. The tablet harness explicitly intercepted existing login font requests before transport. Its final run reported 64 aborted requests. The local denial preloader recorded zero nonlocal operations. No operational outbound items were created.

## Demonstrated release blockers

The four affected protected files passed 76/76 on the unintegrated protected SHA in a separate export. The integrated comparison preserved their assertions. It shows why a successful receipt readback does not by itself qualify a release.

1. `scoutBacklogRecoveryPostgres.test.js` expects a 20-candidate recovery with 19 admissions and an ownership deferral. Eligibility excludes the owned identity before claim. The legacy recovery stops at `backlog_recovery_claim_unconfirmed`.
2. `scoutResearchCandidateAccountingPostgres.test.js` expects four evaluations for four memberships. The owned member is excluded and three are evaluated. The test also expects a dependency change to make previously attempted tickets due and a deferred ticket to be claimed and parked again. These expectations conflict with durable attempt protection. The downstream awaiting-evidence total is two against an expected one in the same scenario sequence.
3. `scoutResearchOnlyGrantPostgres.test.js` verifies the owned record was never retained. Its later rejection-counter assertion fails because the exclusion happens before admission accounting.
4. `scoutCandidateEvidenceLifecycleDispatchPostgres.test.js` expects at least one due claim following cursor advance for an already attempted, blocked identity. The guarded projection reports zero. The diagnostic copies demonstrate the missing schema, then the complete-premises case and its actual ticket state.

These are seven failed leaf checks and three enclosing failures across PR commands 29 and 30. No retry was enabled to satisfy an older contract. Resolve the handling and reporting of pre-claim exclusions under an explicit release decision before rerunning the protected review. Preserve the distinction between earlier exclusion and new qualification work. A change of dependency or authority alone cannot grant a retry.

## Fixture changes and intermediate runs

All original reviewer sources and patch bytes remain intact. Release-only fixtures supply missing decision and trigger migrations for 005X, complete named premises and source captures for 006N, full synthetic addresses and missing history tables for discovery, backlog, cursor and trigger tests, and an additional sourced warehouse statement for the positive Emmett fixture. Assertions, production migrations, limits and deadlines are unchanged.

The initial combined release run recorded 21 passes, eight failures and one cancellation. It exposed missing decision history, incomplete 006N source captures and the 005D time limit. The first schema run exceeded 120 seconds. Historical group 21 exceeded 90 seconds under load and passed alone. The first new fixed matrix expected a generic mismatch for a changed prefix. Fixed intake correctly rejects earlier with `scout_queue_admission`, so the new assertion checks that exact code, no decision and unchanged state. The first standalone autonomous matrix passed. All repeated matrices passed.

All commands, exact per-attempt counts, and intermediate TAP failures, including cancellations, are retained in the evidence ZIP. The first native harness attempt used the reviewer's loopback-only patch and shared port-lock directory. That failed socket ownership and lock cleanup assertions. The unpatched native helper passed 22/22 with its own temporary directory. The planner's initial 100-pass, one-skip run was repeated with the complete matching PostgreSQL client tools. Both full-tool runs passed 101/101. The first dependency build stopped inside npm. Repeating with a lockfile-populated offline cache and networking disabled passed the image import.

The first trigger-event and mission-memory commands failed on incomplete fixtures and under load. The diagnostic copies separately exposed missing schema, city-only premises and duplicate event-table setup. Commands 10 and 12 finished at 189/189 and 95/95. Command 29 initially reported 184 passes, 42 failures and one cancellation. An intermediate run recorded 201 passes, 25 failures and one cancellation. Command 30 initially lacked a research table. Both were rerun with complete fixture prerequisites and without changing their assertions.

Command 16 initially had 1,259 passes, 55 failures and three cancellations, including parent timeouts. Its final run reached all 1,325 nodes. The browser journey exceeded its 240-second deadline in the original, reduced-load and isolated Chromium attempts, in single-process mode and on the first pinned Chrome run. Repeating with the same Chrome for Testing 147.0.7727.57 shell yielded 62/62. Node reported about 243 seconds for the whole invocation including shutdown. Its timing margin is small. No timeout or assertion was edited. The prepared Express check passed in 40.55 seconds on loopback. Further native runs under load and alone on the host exceeded 45 seconds. It passed in 43.91 seconds in a network-disabled container with native PostgreSQL sockets and a temporary in-memory database directory. Thirteen historical patch context whitespace findings are preserved exactly.

## Remaining gates and containment

Independent review should first resolve the failed local contracts and repeat the affected commands with the unchanged protection tests. Then recompute the PR plan on the proposed SHA, run the hosted PR CI gate, verify the actual protected-branch requirements and review approvals, and require the authorized release process to validate the exact protected tip and its full platform regression. Hosted checks and branch-rule satisfaction remain unverified. No pass was inherited, no PR or merge was initiated, and no production workflow was dispatched.

All evidence is synthetic or source-level. No production access, change to revocation, holds, suppression, historical receipts or the reported $0.2405 reservations occurred. No activation, targeting expansion, budget change, operational outbound action or live provider call took place. Scout #1072 remains open. This is the stopping point for isolated review.
