# SCOUT-P0-026Q · Qualification after Scout handoff

**Production-retest verdict** — The demonstrated qualification-readback blockers are resolved in restricted PostgreSQL fixtures. The change is ready for independent review ahead of a separately authorized, contained production retest. This review grants no execution authority. Scout #1072 stays open.

The test starts from `39066255332c714ce9bf9f0a1db989051c1ec5d4`. The test-only revision is `303005046eb4f94b6a572a9421a16b00d448165a`. The tested implementation is `bb495d67a77ffdd02a2e919f2427e2b6add94c7a`. Only this report and the [machine-readable results](scout-p0-026q-results.json) follow it on `review/scout-p0-026q-39066255`. The evidence ZIP records the publication SHA in `commits.json` and provides a bundle based on the original commit.

## Independent result

The original 28 intake observations were identical throughout. Each invocation of the unchanged reviewer ran two full trials and a five-case mission diagnostic. We executed two invocations per revision. The figures below are per full trial, except for the mission row which is per invocation.

| Measurement | Base | Implementation |
| --- | ---: | ---: |
| Original intake assertions preserved | 28/28 | 28/28 |
| Scenarios passing including post-commit reads | 12/28 | 28/28 |
| Verified handoffs, each matched to its creating transaction | 16 | 16 |
| Clean inventory prospects | 16 | 16 |
| Qualified by queue ID with original decision | 13/16 | 16/16 |
| Qualified by inventory ID with original decision | 0/16 | 16/16 |
| Provisional investigations rolled back | 16 | 0 |
| Withheld scenarios without a handoff or clean prospect | 12 | 12 |
| Positive mission-inventory controls exposing the same key | 4/4 | 4/4 |
| External transports and outbound items | 0 | 0 |

Each trial had 28 synthetic searches, 30 attempts, 46 site reads, 16 admissions, 16 Hunter operations and 16 Bouncer operations. Fourteen handoffs belonged to Maple Works and two to Cedar Works across independent databases. The withheld set was unchanged. A successful read required the original decision ID and zero decision delta. The fresh reader checked unchanged counts for usage, outbound events, decisions and items. The mission diagnostic exercised four winners and one withheld control in read-only transactions.

## What broke

1. Scout writes a qualification under the queue UUID. Both Max clean inventory and governed mission inventory expose the CRM prospect UUID as the candidate key. The previous exact-key lookup missed the promotion under that second ID. Its historical CRM fallback attempted to write an investigation with empty evidence. Each probe rolled back that write. No historical investigation was promoted by this change.
2. The original transaction supplied the admitted business when interpreting buyer evidence. A later process lacked that subject. The same immutable pursue record failed the unscoped check for `pay-contractor`, `hire-company` and `batch-pay`. Those three failures overlap with the 16 inventory failures.

## Resolution and limits

- [The canonical reader](../../services/acquisitionFacilityBuyerQualification.js) preserves Max's prospect-key contract. The transaction checks its just-inserted decision directly before completing the handoff. Callers cannot inject a transaction-local admission subject. Unrelated CRM candidates retain the historical evaluator.
- [The committed reader](../../services/scoutCommittedQualification.js) follows a unique tenant-scoped handoff and validates claim, fence, promotion, destination, successful outcome, program, mission, queue, admission, decision and CRM identities. The autonomous path follows the admission event to its decision and validates the candidate attempt. The fixed path follows the admission decision to its operator approval. Scope validation uses the persisted issuance and revocation state without granting a fresh scheduling window. The reader never joins business identities by text similarity.
- It checks both decision hashes and derived IDs, rejects competing decisions, and verifies the exact promoted terminal marker. It reverses only the promotion's known notes and attempt changes in a private copy to verify the admitted queue digest. It never updates the queue. Records that cannot prove this state stay held.
- [Source validation](../../services/scoutQueueAdmission.js) checks the admitted evidence digest, row identities, verified source metadata, statement and capture hashes, v14 business binding and the decision's full normalized evidence. Autonomous admission can retain page order while promotion reads by source ID. We compare the complete rows by ID, retaining the required order for each digest. The same current-operation, purchaser, scoped authority and targeting checks still apply. There are no new purchasing phrases, network fetches, repairs or legacy-evidence upgrades.
- Current contact eligibility, ownership, suppression, operator reviews, exhausted research, conflicting decisions and revocation can veto the read. A partial Scout chain cannot justify a new qualification. The ordinary queue uses the existing writer's compatibility rule for installations predating the operator-action table. Autonomous review checks remain mandatory.

The tests establish readback from retained records with current policies. They do not measure live lead yield, recover missing historical snapshots, clear pending reviews or show whether any revoked production program can run. No production state was inspected. The reported $0.2405 reservation balance, receipts, suppression, holds and revocation were left untouched. No merge, deployment, targeting or budget change, outbound operation, live provider call or issue closure was performed.

## Retained tests and additional coverage

Both revisions retained 2,513 passing results by the published counting method. This includes the original 40-case acceptance. The breakdown is 2,321 inherited, 112 supplemental and 80 independent parent/child results. Including repeats gives 3,089 + 112 + 320 = 3,521 executions per revision. The two pairs of original 28-intake and 12-writer trials had no lost references, unauthorized promotions, missed handoffs, external calls or outbound items. The writer suite added four legitimate handoffs per trial. Those four are outside the independent 16-prospect denominator.

The [focused runner](../../test/helpers/runScout026Q.sh) passed 64 PostgreSQL results and seven existing historical-continuity results. The 71 are reported separately. The database results include parent tests, 55 fault and control scenarios covering 93 reads, and five fixed-queue decisions checked by both IDs. Identity mismatches, missing receipts, source changes, conflicting decisions, ownership, contact and operator holds, revocation and exhaustion were staged in isolated transactions. Restricted readers observed each condition. Rollback restored the original decision. An unrelated rejection had no effect.

Two competing schedulers produced Cedar Works and then Ash Works on consecutive days in one disposable database. Distinct prospect, company and handoff commit counts went from one to two. The test joined the handoff to the prospect, company, decision and outcome by transaction ID. After each commit two new Node processes with separate runtime connections read all prior winners through both IDs in read-only transactions. The decision total stayed at two per prospect, covering admission and promotion. Restart and successor replay preserved the original attempts and receipts. Synthetic calls remained at one search, two Hunter and two Bouncer operations across the two cycles and replay. No external transport or outbound item was observed.

## Reproduction

Use the extracted evidence, a local clone containing the base and an unprivileged Linux x86-64 account without application credentials. The tested versions were Node 24.22.3, npm 11.19.1, Python 3.12.14 and PostgreSQL 18.7 from `@embedded-postgres/linux-x64@18.7.0-beta.19`. Setup downloads dependencies. The runner creates disposable source exports and loopback clusters. The original queue blob is `5c151eb513504f077186102a35442812dea20573`. The independent ZIP SHA-256 is `7b768bcb958837892f101399b4554230935fc67aeca1dd33c10d472e51b8379b`. All 76 internal checksums and 70 source blobs verified.

```bash
sha256sum --quiet -c SHA256SUMS
python3 -B verify-results.py logs docs/operations/scout-p0-026q-results.json
bash verify-git.sh /absolute/path/to/clone
bash reproduce.sh /absolute/path/to/clone
```

The repository fixture creates `pulseforge_runtime` with NOSUPERUSER, NOCREATEDB and NOCREATEROLE, revokes public schema creation, grants schema and sequence access and applies the repository's table grants. A forbidden DDL probe must return 42501. Fixture setup and fault staging use the disposable cluster owner. The qualification readers use restricted grants. The production one-live-program index remains in place. The runner preloads the repository's external transport guard.

## Development record and fixture disclosures

All independent fixtures, original assertions, reviewer scripts and verifiers were unchanged. Both exports used the supplied loopback-only helper patch. The unchanged reviewer builds temporary derived files and checks the original queue blob, intake blob `42bd1af80cbb92f0a342beb3242316142498f398` and readback blob `534ed3aa6224fcfebd1281f30fee6e479ed74ec2`. The additional runner injects post-commit calls only into temporary copies of the pinned queue fixture and conversion helper. No PostgreSQL constraints or permissions were loosened.

- The red focused run at the test-only tree returned 8 passing and 44 failing Node results. An inventory miss attempted an INSERT under READ ONLY. The red command stopped before the separate historical file. The initial local probe before receipt of the required archive remains separate in the supplemental ZIP.
- Each baseline fresh-read trial returned 24 passing and 32 failing Node results, counting both parent and child. The mission diagnostic returned 2 passing and 8 failing results. The wrapper expects these failures. Both wrapper verifiers passed. The outer shell subsequently failed to print two log tails due to `tail -2` syntax. We reprinted the logs and independently ran the unchanged audit against both output directories.
- First development selection of five cases gave 6 passing and 4 failing Node results. The focused runner returned 47 passing and 5 failing results. Position-based evidence comparison held valid records when ID order differed. The older ordinary fixture lacks the operator-action table. We adopted the original fixed-queue writer's schema check and verified records by unique ID and full contents.
- The second five-case pilot returned 6 passing and 4 failing results. Its focused run returned 44 passing and 8 failing results. A second order-dependent comparison still used digest order for the normalized admission array. The separate historical file passed all seven checks. We separated the stored digest order from the original decision order.
- The third pilot returned 10/10 and its expanded focused run returned 70/70. We then reused governed contact eligibility and added the changed-verification test. The implementation runner passed 71/71. The fault matrix grew from 43 to 55 controls. No original assertion was removed.
- The initial parallel selection on the base exceeded two test timeouts. Group 00 recorded 69 passes, 6 failures after pool teardown and 1 cancellation under the 120-second parent. Group 21 recorded 126 passes and 1 cancellation under its 90-second limit. Both complete selections were repeated with fewer simultaneous processes. All 76 and 127 results passed, respectively, at the original limits. Both first TAP files remain under `logs/before/first-*.tap`. The corrected selection runs the fixed-queue group serially.
- Supplemental inspection used temporary copies to record synthetic receipt shapes. The first ordinary inspection hook was placed on an inactive path and yielded no snapshot. We moved the hook to the executed ordinary writer path and repeated the inspection. A local launcher quoting error occurred before starting the corrected reviewers. A separate interactive metrics check supplied a file path instead of TAP text. Both commands were corrected. Neither changed the supplied harness or contributed a result.

## Intake ledger

The read columns give queue / inventory outcomes. The final column counts provisional decisions before rollback. The same outcomes were required on every repetition.

| Case | Committed result | Base reads | Corrected reads | Additional decisions |
| --- | --- | --- | --- | ---: |
| scope-control | Withheld | No prospect | No prospect | 0 → 0 |
| site-control | Maple Works | Pass / Investigate | Pass / Pass | 1 → 0 |
| provided-client | Withheld | No prospect | No prospect | 0 → 0 |
| provided-remote | Withheld | No prospect | No prospect | 0 → 0 |
| provided-local | Maple Works | Pass / Investigate | Pass / Pass | 1 → 0 |
| pronoun-client | Withheld | No prospect | No prospect | 0 → 0 |
| pronoun-remote | Withheld | No prospect | No prospect | 0 → 0 |
| pronoun-local | Maple Works | Pass / Investigate | Pass / Pass | 1 → 0 |
| buy-client | Withheld | No prospect | No prospect | 0 → 0 |
| buy-remote | Withheld | No prospect | No prospect | 0 → 0 |
| buy-local | Maple Works | Pass / Investigate | Pass / Pass | 1 → 0 |
| exclude-local | Withheld | No prospect | No prospect | 0 → 0 |
| resale | Withheld | No prospect | No prospect | 0 → 0 |
| cadence-month | Maple Works | Pass / Investigate | Pass / Pass | 1 → 0 |
| cadence-monthly | Maple Works | Pass / Investigate | Pass / Pass | 1 → 0 |
| cadence-minimum | Maple Works | Pass / Investigate | Pass / Pass | 1 → 0 |
| cadence-day | Maple Works | Pass / Investigate | Pass / Pass | 1 → 0 |
| cadence-weekdays | Maple Works | Pass / Investigate | Pass / Pass | 1 → 0 |
| cadence-numeric | Maple Works | Pass / Investigate | Pass / Pass | 1 → 0 |
| pay-contractor | Maple Works | Insufficient / Investigate | Pass / Pass | 1 → 0 |
| hire-company | Maple Works | Insufficient / Investigate | Pass / Pass | 1 → 0 |
| cadence-product | Withheld | No prospect | No prospect | 0 → 0 |
| pay-client | Withheld | No prospect | No prospect | 0 → 0 |
| cadence-negated | Withheld | No prospect | No prospect | 0 → 0 |
| batch-monthly | Maple Works | Pass / Investigate | Pass / Pass | 1 → 0 |
| batch-pay | Maple Works | Insufficient / Investigate | Pass / Pass | 1 → 0 |
| pair-client | Cedar Works | Pass / Investigate | Pass / Pass | 1 → 0 |
| pair-remote | Cedar Works | Pass / Investigate | Pass / Pass | 1 → 0 |

## Retained standard-writer ledger

These original cases agreed before and after, including preserved references and concurrent review ordering.

| Case | Attempts | Admissions | Handoffs | Recorded outcome |
| --- | ---: | ---: | ---: | --- |
| direct-place | 1 | 1 | 0 | scout_queue_autonomous_discovery_identity |
| direct-ticket | 1 | 1 | 0 | scout_queue_autonomous_discovery_identity |
| other-place | 1 | 1 | 1 | verified_internal_handoff |
| digest-place | 1 | 1 | 0 | scout_queue_autonomous_discovery_identity |
| digest-other | 1 | 1 | 1 | verified_internal_handoff |
| nested-ticket | 1 | 1 | 0 | scout_queue_autonomous_discovery_identity |
| nested-other | 1 | 1 | 1 | verified_internal_handoff |
| combined-receipt | 1 | 1 | 0 | scout_queue_autonomous_discovery_identity |
| candidate-place | 1 | 1 | 0 | scout_queue_autonomous_discovery_identity |
| candidate-other | 1 | 1 | 1 | verified_internal_handoff |
| repeat-reference | 1 | 1 | 0 | scout_queue_autonomous_discovery_identity |
| repeat-direct | 1 | 1 | 0 | scout_queue_autonomous_discovery_identity |
