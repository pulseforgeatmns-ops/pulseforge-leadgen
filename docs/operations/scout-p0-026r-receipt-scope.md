# SCOUT-P0-026R candidate-attempt receipts

**The two independent discrepancies are corrected. Release qualification remains blocked.** The receipt reader now requires both payload IDs to agree exactly with the committed handoff. The protected release branch also changed the promotion transaction and terminal receipt format. See the release assessment below for the conflict, the compatibility experiment and the proposed integration checks.

| Reference | Revision |
| --- | --- |
| Isolated branch | `review/scout-p0-026r-d7b8f0a7` |
| Q publication | `d7b8f0a75a4f5bb9506f53e2f3de7ad881daf88f` |
| R implementation | [0968c7a26805f8377a91e28e8e704b29fc953363](https://github.com/pulseforgeatmns-ops/pulseforge-leadgen/commit/0968c7a26805f8377a91e28e8e704b29fc953363) |
| Independent ZIP SHA-256 | `836a473b3fa4bc153835665e1eab8141570d57461bff2214531eaad8fed2e4ae` |

## Cause and change

The autonomous writer records the mission and program with the candidate. The reader already matched the tenant, program column, candidate event ID, authority, fence and admitted identity. Its lookup key uses the authority, day and place digest. A conflicting mission or program **inside the payload** could therefore survive an otherwise valid lookup. The attempt is outside the set of receipt types checked together in `readChain`. The admission already rejected the same inconsistencies.

[The only service change](../../services/scoutCommittedQualification.js#L119-L138) adds two strict comparisons in `autonomousGrant`. The handoff IDs are required and verified by the existing chain check. Absent, null, empty and different values all return `qualification_identity_mismatch` through the existing hold path, without returning a decision. It checks only the attempt selected for this handoff. No search by similar business, additional decision, provider operation or database write is introduced. The tenant, gate, authority, evidence, admission, decision, suppression, ownership and review checks remain in place.

## Receipt trials

Before any service edit the independent Q review ZIP, all 39 entries in its manifest, all 76 embedded P checksums and 1,241 pinned Git blobs were verified. The supplied baseline wrapper accepted both **5/7** runs. Each failed only `attempt-mission` and `attempt-program`. TAP also reports the two failed enclosing tests. The unchanged corrected wrapper accepted **7/7** twice. Each cell below applies to both the queue key and the governed inventory key in both runs.

| Synthetic case | Q | R |
| --- | --- | --- |
| Intact | Original decision | Original decision |
| Admission mission differs | Identity mismatch | Identity mismatch |
| Admission program differs | Identity mismatch | Identity mismatch |
| Attempt mission differs | Original decision in error | Identity mismatch |
| Attempt program differs | Original decision in error | Identity mismatch |
| Unrelated attempt differs | Original decision | Original decision |
| Rollback restored | Original decision | Original decision |

Before and after each read pair there were four decisions, 23 events, seven synthetic usage entries and no outbound items. The reviewer changed one field at a time as the disposable fixture owner and checked readback as `pulseforge_runtime` on PostgreSQL 18.7. These are synthetic fault injections. They do not establish that the normal writer issued inconsistent receipts or that any live receipt is defective.

[Additional coverage](../../test/helpers/scoutAttemptScope.cjs) exercised missing, null, empty and conflicting values for each ID. All eight controls failed on Q, with two enclosing failures. All eight passed on R, with two enclosing passes. Each corrected case checks the other prospect in the same transaction, both keys, rejection without a decision, unchanged counts and restoration after rollback. A final read-only transaction verifies the original decisions.

## Environment and repeatability

Linux x86-64, Node 24.22.3, Git 2.56.1, Python 3.12.14 and disposable PostgreSQL 18.7 were used. The repository fixture creates a restricted login with no superuser, database-creation or role-creation privileges and applies repository grants to present tables. The queue fixture retains the partial unique index `acquisition_outbound_one_program`. The supplied loopback patch changes the disposable server transport only. The before and after exports match 2,412 and 2,414 tracked code, configuration, test and dependency blobs respectively apart from that documented test helper. Additional R tests run via temporary copies. All previously published inputs and assertions are unchanged.

For a quick rerun in the prepared implementation export use `bash test/helpers/runScout026R.sh` and `bash test/helpers/runScout026Q.sh`. For the complete reproduction use `bash reproduce.sh /path/to/local/clone` from the verified evidence archive. The README describes the environment, exact commands and independent offline verification. [Machine-readable results](scout-p0-026r-results.json) include both reviewer ledgers and the compatibility matrix. The archive carries both Git revisions, patch trees, raw logs, source hashes and release comparisons.

## Regression accounting

| Check | Corrected result |
| --- | --- |
| Supplied Q receipt reviewer | 7/7 twice |
| Missing and conflicting receipt controls | 8/8, ten passing TAP nodes including parents |
| Q focused qualification tests | 71/71, in groups of 64 and 7 |
| Published selection | 2,513 retained results across 3,521 executions |
| Original acceptance, included in the published count | 40/40 in each of four trials |
| Fresh qualification readback | 28/28 in each of four trials |
| Queue ID and inventory ID per trial | 16/16 each, all returning the original decision |
| Withheld per trial | 12/12 |
| Additional mission-inventory checks | Four positives and one withheld case per confirmation run, twice |
| Additional decisions, unauthorized claims, duplicate work, external transports and outbound items observed in their controls | Zero |

The original selection counts 2,321 inherited results across 3,089 executions, 112 supplemental results and 80 parent and child TAP results for the 40-case suite repeated four times. This yields 2,513 by the published counting method and 3,521 executions. These counts overlap other controls and should not be added to them. The 40 cases cover 28 intake scenarios and 12 writer scenarios. Each trial produced 16 intake handoffs and four writer handoffs. Readback uses only the 16 intake winners. The reference audit also verified 27 reference observations and six ordering observations.

The same disposable database produced Cedar Works and Ash Works on consecutive cycles. Each verified prospect, company, qualification decision, handoff and successful outcome shared the same PostgreSQL transaction identity within its cycle. The two commits were distinct. Two concurrent fresh processes after each commit found the original decisions through both keys, with two decisions after cycle one and four after cycle two, unchanged by reading. Competing workers returned one replenishment and one already-claimed result per cycle. Restart and successor replay left work, reservations and outputs unchanged. After a new fingerprint only the distinct unit could claim a ticket. Changing dependencies released none. Synthetic search, Hunter and Bouncer totals stayed at one, two and two respectively.

### Intermediate outcomes and boundaries

The two expected independent baseline failures per trial and eight additional red cases are recorded above. There were no unexpected R test failures, timeout retries, skipped, cancelled or pending results in the verified selection. All 51 groups and the separately invoked original acceptance wrapper completed on their first execution. The 76-result queue group ran alone in 107.35 seconds under the original 120-second parent limit. Earlier contention failures inside the supplied historical evidence predate this run. They are preserved separately. The release comparison intentionally reports a Git conflict and the compatibility probe demonstrates rejection of the release terminal form.

No production data or provider was queried. No branch other than the isolated review branch is a publication target. No merge, deployment, activation, outbound execution, expanded targeting, changed purchasing logic, threshold, research budget or spending increase is included. The revoked program `outbound_0b8d80ce7487fc0e2a1bdbbf`, historical receipts, suppression, holds and reported $0.2405 in reservations were left untouched. That balance was not independently queried. Scout #1072 stays open.

## Release qualification

**NO-GO for release qualification or a production retest on this revision.** The isolated receipt change can proceed to independent review. Two integration defects are demonstrated, and the pinned regression harness needs a separate integration setup.

### What was compared

The remote release branch `migration/render-current-main` pointed to [4bdcaec7](https://github.com/pulseforgeatmns-ops/pulseforge-leadgen/commit/4bdcaec7e00d5864e08c032af939c8e4279a21c8). The common ancestor with [the R implementation](https://github.com/pulseforgeatmns-ops/pulseforge-leadgen/commit/0968c7a26805f8377a91e28e8e704b29fc953363) was `f9e7f60e49af84bdca15f56e2f9cd450ebe9da48`. The comparison spans 183 release-only and 58 Scout-only commits, with 569 and 133 changed paths respectively. The publication adds only this report and the result JSON. The evidence contains separate comparisons for both tips. The inspection used Git's three-way tree calculation in a disposable object store. No combined branch, merge commit or deployment was created.

### Blockers

1. **Promotion transaction conflict.** Three paths overlap. Git reports one content conflict in `services/scoutQueueRecovery.js` in `promote`, just before canonical persistence. [Release](https://github.com/pulseforgeatmns-ops/pulseforge-leadgen/blob/4bdcaec7e00d5864e08c032af939c8e4279a21c8/services/scoutQueueRecovery.js#L263-L272) freezes a query-only transaction and binds the original row, qualification projection, claim and admission to the promotion scope. [Scout](https://github.com/pulseforgeatmns-ops/pulseforge-leadgen/blob/0968c7a26805f8377a91e28e8e704b29fc953363/services/scoutQueueRecovery.js#L246-L301) checks for a new operator review immediately before promotion and again under the ordering lock at final confirmation. Taking either side wholesale risks dropping required behavior. Preserve the scoped transaction, raw-row lock, separate evidence projection, final source recheck, both review checks and the atomic decision and handoff. Exercise fixed and autonomous drivers, stale evidence, a racing review and rollback on terminal update failure.

2. **Promotion format incompatibility.** Git can combine `utils/scoutUnenrichedQueueHygiene.js` textually. The release [writer](https://github.com/pulseforgeatmns-ops/pulseforge-leadgen/blob/4bdcaec7e00d5864e08c032af939c8e4279a21c8/scripts/promoteUnenriched.js#L505-L519) calls [terminalizeEnrichmentQueueRow](https://github.com/pulseforgeatmns-ops/pulseforge-leadgen/blob/4bdcaec7e00d5864e08c032af939c8e4279a21c8/utils/scoutUnenrichedQueueHygiene.js#L242-L282) with `canonical_promotion`, a richer terminal receipt and an attempt floor of three. The [committed reader](https://github.com/pulseforgeatmns-ops/pulseforge-leadgen/blob/0968c7a26805f8377a91e28e8e704b29fc953363/services/scoutCommittedQualification.js#L72-L85) requires one attempt and an exact minimal `promoted` receipt before reconstructing the admission digest.

The compatibility probe used the unchanged release terminal helper with a synthetic pre-promotion queue row in a rollback-only transaction. The committed decision, admission, handoff, CRM and attempt receipts stayed fixed. This isolates the writer/reader boundary. It does not certify an integrated application.

| Queue representation | Attempts | Queue ID | Inventory ID |
| --- | ---: | --- | --- |
| Original Scout | 1 | Original decision | Original decision |
| Release helper output | 3 | Identity mismatch | Identity mismatch |
| Release note only | 1 | Identity mismatch | Identity mismatch |
| Release count only | 3 | Identity mismatch | Identity mismatch |
| After rollback | 1 | Original decision | Original decision |

A future integration must define and validate both terminal forms explicitly, prove the exact source and prospect, and preserve the admission digest, exhausted-work checks, authority and all later vetoes. Test missing, altered, repeated and mismatched markers, including cross-prospect substitution. Avoid mass rewrites, inferred evidence or a blanket relaxation of the attempt check.

3. **Test setup.** The third shared file, `test/scoutReplenishmentReliabilityQueuePostgres.test.js`, combines without a textual conflict. Its calculated blob is `1818ab953032461a7b64737a9ac2810276b4166b`. Release uses `22960d873a9047956cec64b5e9856da5edd74110`. The independent reviewer and J through R runners pin Scout blob `5c151eb513504f077186102a35442812dea20573`. Release also changed the disposable PostgreSQL process cleanup helper. Retain the immutable fixture lane and add a separate integration lane with reviewed copies of the derived instrumentation on the newer harness. Reconcile every original assertion and count. Include the additional release tests. Do not bypass hash checks or raise timeouts.

### Schema and runtime permissions

The accumulated Scout diff contains no migration, database provisioning change, package change or new table grant. R only compares two JSON fields already written to the attempt. No schema change, grant, data backfill or receipt rewrite is required for R. Missing fields fail closed. The common, release and Scout versions of `scripts/database/runtime-grants.json` are identical at blob `cce073a4bbcdbaa3353340d1f7da823272982adc`. Decisions and event tables remain SELECT/INSERT. The queue, candidate work, agent actions, programs, CRM and usage tables already carry SELECT/INSERT/UPDATE. The synthetic fault injector stages only its own local test mutations as the fixture owner. Runtime does not gain event UPDATE.

Release separately adds four Living Workspace migration pairs, dated December 14–17, covering governed drafts, gateway authority, session snapshots and review challenges. Preserve release migration order and rollback files. Release also changes runtime operations, policy and role provisioning. Keep the narrow quarantine lock `pf_runtime_lock_quarantine(text)` and the prepared-schema Emmett marker check `pf_runtime_emmett_autosend_marker_present()`. Preserve denial of direct marker-table access. A disposable full-schema rehearsal must verify these operations, the existing one-program uniqueness rule, prepared queue indexes and company short-name columns under `PF_PREPARED_RUNTIME_SCHEMA=1`. Use the release's offline `scripts/database/runtime-role.cjs --plan` on that disposable database and verify runtime policy under the restricted account. No release-only migration or live permission state was inspected on a running service. No new Scout permission need was demonstrated.

### Qualification plan for a separately authorized integration

1. Freeze the latest release tip and reproduce the conflict inventory. Resolve the transaction boundary and versioned terminal contract on a separate integration candidate. Keep the branch here unchanged. Run the isolation and rollback controls against both terminal forms, both identifier types and both driver paths.
2. Establish a disposable release-schema database with repository grants and prepared-schema assertions. Run the release promotion, restricted-role, prepared schema and queue reliability checks. Include `test/scoutRestricted005x.test.js`, `test/preparedRuntimeSchema005d.test.js`, `test/qualification006nPromotion.test.js`, `test/scoutPromotionEvidence.test.js` and the expanded queue suite. Run the retained Scout suite and independent reviewers on the integration candidate using the two fixture lanes. Require equal decisions, two distinct transaction-matched handoffs, no new unauthorized work and zero external traffic.
3. Recompute the release PR plan on the actual candidate. The release planner selected ten suites for this accumulated diff with fail-closed fallback off. They are `anchor-canonical-outbound`, `anchor-outbound`, `decision-shadow`, `global`, `paige-social`, `revenue-postgres`, `signal-v1`, `spec245-evidence`, `studio-substral` and `walkthrough`. Require the Node 22 planner contract tests, every selected suite and **PR CI gate**. Explicitly include Max readback even though `max` was absent from this selection. Check branch protection at review time. The workflow specifies the gate. Administrative settings were not queried.
4. A future authorized release would need **Full platform regression** including the `test:amo` ratchet on the exact protected tip. GitHub returned [a successful push run](https://github.com/pulseforgeatmns-ops/pulseforge-leadgen/actions/runs/52372691247) for the inspected release revision alone. That result cannot clear an integrated candidate. The manual Render production gate is a deployment action and remains outside this review. No workflow was dispatched here.

The accumulated whitespace check also flags thirteen context lines in preserved historical patch fixtures. R's own diff is clean. The evidence retains these diagnostics without editing the prior reviewer inputs. The readiness verdict rests on the promotion conflict and reproduced qualification loss.
