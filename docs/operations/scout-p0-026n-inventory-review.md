# SCOUT-P0-026N | Purchasing evidence and operator reviews

**Independent review only.** This change keeps a purchase together with its beneficiary, recognizes legitimate service procurement within a larger purchase, and orders operator reviews against the transaction that creates a verified prospect. All businesses, websites, approvals, provider responses and operational events used here are synthetic.

| Revision | Git commit |
|---|---|
| Unchanged 026M | [2bd824b5a8aa3c97784799a01d4398c6437347fa](https://github.com/pulseforgeatmns-ops/pulseforge-leadgen/commit/2bd824b5a8aa3c97784799a01d4398c6437347fa) |
| Initial tests only | `fa0b37486f99b798bf4c29ddd4ed56e3935b6112` |
| Tested implementation | `5099f8e4de53cc15a342e6e93331bd4de09f9574` |

The review branch is `review/scout-p0-026n-2bd824b5`. Its publication commit adds only this report and the [machine-readable results](scout-p0-026n-results.json). The evidence archive identifies that commit and its tree in `commits.json`.

## Results per independent run

Both runs of each revision produced identical case diagnostics. Each scheduled case used its own PostgreSQL database. The verifier checks the forty scenarios, while Node also counts one nested test per scenario.

| Measure | 026M | 026N |
|---|---:|---:|
| Passing / failing scenarios | 21 / 19 | 40 / 0 |
| Passing / failing Node results | 42 / 38 | 80 / 0 |
| Synthetic searches | 40 | 40 |
| Qualification attempts | 48 | 42 |
| Website reads | 68 | 64 |
| Admissions | 20 | 22 |
| Hunter / Bouncer operations | 20 / 20 | 22 / 22 |
| All committed handoffs | 19 | 21 |
| Legitimate verified handoffs | 9 | 21 |
| Legitimate Maple Works / Cedar Works | 9 / 0 | 19 / 2 |
| Unsupported handoffs | 9 | 0 |
| Handoffs after an earlier matching review | 1 | 0 |
| Eligible cases with no handoff | 9 | 0 |
| Wrong winner in a pair | 2 | 0 |
| Batches at the scan ceiling | 2 | 0 |
| Outbound items / external transport attempts | 0 / 0 | 0 / 0 |

The 22nd admission incurred contact and verification usage. A matching review arrived during verification and prevented promotion. Both commit races produced the allowed 21-handoff outcome because PostgreSQL identified the promotion as the writer's blocker. A separate reverse-order control committed the review first and verified that the provisional success rolled back.

## Why 19 cases failed on the base

### Nine unsupported choices

The previous clause splitter treated contrast words as independent boundaries. The buyer extractor then quoted only the affirmative beginning. For **only-other**, **only-client**, **only-tenant** and **only-agency**, that removed a different facility, customers, tenants or other companies from the purchase or contract. **hire-restricted**, **manage-restricted** and **buy-restricted** lost the same restriction on the hiring, management or buying decision. **pair-client** and **pair-other** promoted that unsupported first candidate and stopped the scan. Those two wrong winners are included in the nine. Even the passing **only-site** case lost the local restriction in its original proof.

[Claim interpretation](../../services/scoutQualificationPolarity.js) and [first-party attribution](../../services/scoutIntakeIdentity.js) now preserve a dependent scope across punctuation, conjunctions and adjacent text blocks within a speaker. Follow-up references to the purchase and coordinated beneficiaries stay with the decision. A working copy separates timing and scope from the purchased object. The positive decision retains the business, actor, action/object pairs, explicit target phrases, bound site and full supporting excerpt. The implicit beneficiary is the bound business. An explicit beneficiary must be consistent with the buyer and premises. An explicit local facility can restrict a valid purchase, but cannot establish the underlying address.

The packet builder, stored-evidence checks and promotion use the same classifier. The [extractor](../../services/scoutFacilityBuyerEvidenceCompletion.js) declines an overlength sentence instead of storing a clipped prefix. Replay verifies the original page and regenerated excerpts. [Admission](../../services/scoutQueueAdmission.js) keeps the source URL, complete snapshot hash and business-specific evidence checks. Binding version 12 prevents an old v11 quote from certifying an excerpt whose restriction could have been lost. There is no migration of old evidence or reset of an attempt. The pre-existing sealed queue supplement remains governed by its own review and hash checks. This change does not grant authority to re-evaluate a previously held record.

### Nine eligible misses

**dual-service-first** and **dual-service-last** treated a coordinated list as one indivisible object. **annual** and **monthly** read frequency as part of the service noun. **contractor-local** failed to resolve a modified contractor and its cleaning target. **manager-both** lost the shared object of selection and hiring. **manager-renews** lacked a recognized renewal predicate. **batch-annual** and **batch-manager** repeated two of those misses five times each, ending with `candidate_scan_limit`.

The parser distributes a shared decision over coordinated objects and recognizes a shared object across related predicates. It distinguishes the service, contractor or procurement instrument from goods, staffing, software, equipment leases and a supplier's offerings. It checks the decision maker and beneficiary before accepting an item. The [premises check](../../services/scoutPremises.js) distinguishes a supplier phrase from a location while retaining the location qualifier. The new controls exercise both voices, modifiers, cadence, multiple predicates and customer-side restrictions.

Both six-listing cases now qualify the first eligible business in one attempt, with two reads and one operation per contact provider. The paired cases reject Maple Works before contact resolution, capture and replay Cedar Works and commit only Cedar. Each pair uses two attempts, three reads and one operation per contact provider. That saves eight attempts in the two batches and spends two more attempts on the correct second choices. No scan, provider, price, spending or targeting parameter changed.

### One review committed in the last gap

In **commit-match**, the last read in [queue recovery](../../services/scoutQueueRecovery.js) preceded the SQL COMMIT issued by [the transaction helper](../../services/scoutBoundedAcquisitionBudget.js). A standard writer could independently commit a matching review in that interval. The provisional company, prospect, decision and handoff could then all commit together even though the handoff was already ineligible.

[Review ordering](../../services/scoutReviewOrdering.js) derives tenant-scoped PostgreSQL transaction advisory locks from the [historical lookup](../../services/scoutHistoricalEligibility.js). References cover candidate and queue keys, Place and business digests, component digests, historical aliases and business profiles. For the same organization and numbered premises, keys represent known or missing building, floor and occupancy precision. Two explicitly different suites do not intersect through a shared wildcard. Missing precision and unresolved postal extensions continue to require review. These keys authorize no identity merge or repeat work.

- The [standard review writer](../../services/scoutCandidateEvidenceLifecycle.js) acquires exclusive locks in the insert statement, including in autocommit. Both the ticket callback and facility evidence path use this writer.
- [Autonomous promotion](../../services/scoutAutonomousCycle.js) takes shared locks after provider I/O and before the last eligibility read. The fixed queue also checks reviews when the action store exists. Earlier reads still protect website and provider boundaries. The new locks cover only the final transaction or the review write.
- Both paths sort and deduplicate the lock keys. Existing shorter limits win. The normal promotion transaction has a two-second lock timeout and a thirty-second statement timeout. The writer bounds a longer or disabled lock wait to five seconds. Ordering errors cannot produce a successful promotion.
- A fresh READ COMMITTED statement after lock acquisition observes a winning review. A matching action aborts the provisional success, including its outcome. Otherwise the database retains the locks through COMMIT or ROLLBACK. The writer can then finish. Previously settled usage remains in its earlier transactions.

The supplied hook queries `pg_blocking_pids` on another connection. The additional controls retain the waiting PID, blocking PID, returned blockers, pending review, usage and all success counts. The promotion rollback control deliberately triggers SQLSTATE 22012 after observing the blocked writer. The writer then persists and no success rows survive. Rolling back the competing review permits one verified handoff. The unrelated tenant, business, location and explicit suite controls proceed independently. No test substitutes a successful query result for a lock or a write.

## Validation and count reconciliation

| Final selection | Distinct Node results | Executions |
|---|---:|---:|
| All published selections through 026M | 1,793 | 2,397 |
| Purchasing controls | 141 | 141 |
| Ordering controls, 17 scheduled cases including nested checks | 34 | 34 |
| Reviewer suite, 40 scheduled cases including nested checks, run twice | 80 | 160 |
| **Total** | **2,048** | **2,732** |

Zero final failures, skipped tests, cancellations or TODOs. The count excludes intermediate runs. The previous publication includes a repeated subset of the original 76 and repeated independent suites. The verifier excludes those repeats from the distinct count, checks each of the 40 previous TAP groups by name and count, and compares the recorded diagnostics. It also compares the new pre-change runs against the supplied baseline records. The separate source verifier checks statement attribution and extracted proof in addition to the scheduled outcomes.

- The unchanged 026M selections passed before and after. These include 173 supplemental results, two runs of 48 scheduled scenarios and two runs of four standard-writer controls. Per 48-case run there were 44 attempts, 88 reads, 28 admissions, 28 Hunter and 25 Bouncer operations, 22 legitimate verified handoffs and one legitimate additional claim. No protected attempts, reads, contact operations, wrong promotions or unauthorized claims occurred. Each prior writer run had eight reads, two Hunter and one Bouncer operation and zero handoffs.
- The [persistent inventory regression](../../test/helpers/scoutInventoryConversion.cjs) raced two workers on each of two qualifying days in one database. One worker replenished and one reported an existing claim each day. Five conflicting identities retained separate holds. Day one produced one verified prospect, business, internal handoff and commit. Day two brought each total to two. The transaction check joins the company, verified prospect, decision, matching outcome and handoff on PostgreSQL xmin. Cumulative discovery, Hunter and Bouncer counts went from 1/1/1 to 1/2/2. Duplicate page replay, two fresh worker processes, synthetic successor authority, a changed fingerprint and changed dependencies produced no duplicate provider operation, prospect or handoff. A distinct suite remained independently claimable. The synthetic authority setup is confined to the disposable fixture.
- The [new purchasing controls](../../test/scoutPurchasingIntegrity.test.cjs) exercise the classifier, source extraction, packet creation, stored evidence, replay, quote integrity, materialization, legacy binding and clipping. The [ordering controls](../../test/helpers/scoutReviewOrdering.cjs) test both commit orders, aliases, unrelated identities and both rollback directions. Each order case retained exactly one successful usage record for each of the three synthetic providers. The transaction tests use real PostgreSQL connections with synthetic timing hooks. Across 158 additional top-level cases, 98 failed against the unchanged services and all 158 passed on the correction. Twelve ordering cases supplied explicit database blocking observations, with ten blocked writers and two blocked promotions. Four writers proceeded independently and one review committed during verification.

## Environment and integrity

- Linux x86-64, Node v24.22.3, npm 11.19.1, Python 3.12.14, PostgreSQL 18.7 from `@embedded-postgres/linux-x64@18.7.0-beta.19`. The supplied review used Node 24.24.0. Local runs reused installed dependencies with the unchanged lockfile. The reproduction script installs them in a disposable directory.
- Setup used a local cluster owner for schema creation, fixture seeding and observations. The restricted queue runtime used `pulseforge_runtime` with LOGIN, NOSUPERUSER, NOCREATEDB and NOCREATEROLE. Setup revoked schema creation from PUBLIC, granted schema usage and sequence usage/select, then applied [repository grants](../../scripts/database/runtime-grants.json) for existing tables. The fixture requires CREATE TABLE to fail with SQLSTATE 42501. It retains `acquisition_outbound_one_program`, the unique tenant index for non-revoked programs. The denial preload rejects external HTTP, HTTPS, fetch, TLS, non-loopback TCP, DNS and UDP. Research and contact responses are synthetic.
- Input `SCOUT-P0-026M-independent-review.zip` SHA-256 `9dddae7535ef2461bb799861859ad917bad764e1d0fc591025e5e46b7ed00657`. All 21 manifest entries passed. The original queue blob is `5c151eb513504f077186102a35442812dea20573`. The unchanged independent patch has SHA-256 `5edf41d39909527592028be2e4b741478170c906c2b970e3c3e7c73923372a59`. Zero-fuzz application to a separate copy produced `8795cab51b527c89fcbd925009858043bfd6a841`. The additional ordering copy is `92a8675c2581d599ca5a3db95bbaaca6fad2bfd9`.
- The archive's loopback patch changed only the PostgreSQL helper in disposable exports. The original queue, shipping harness, supplied review checks, all prior assertions and original fixtures are unchanged. The reviewer patch adds support for standard review writes and a pre-commit hook to its own test copy. The separate ordering patch adds the synthetic action columns, intervention hooks, suite variants and a separate test registration to its own copy. No hooks were added to the product. The two stored unified diffs retain one blank context line each with the required space prefix. The archive checks their bytes and reconstructed trees. The whitespace check excludes only those patch files.

## Intermediate failures and adjustments

These runs are diagnostic and overlap. See `development/README.md`, development patches and `logs/development` in the evidence archive for test names, exact results and adjustments.

| Run | Passed | Failed | Finding |
|---|---:|---:|---|
| New purchasing tests on base | 53 | 76 | Missing coordination and lost scope |
| New ordering tests on base | 10 | 24 | Twelve failed scenarios, including nested failures |
| First ordering fix | 32 | 2 | One new test expected NaN instead of zero after a successful review-first rollback |
| Ordering repeat | 34 | 0 | Optional cancellation flag converted to Boolean in that new expectation |
| First focused scope run | 1,110 | 6 | Four coordinated predicates, plural offices and a supplier preceding a local site |
| Focused repeat | 1,116 | 0 | Resolved those cases and the source verifier's shared manager predicate |
| Expanded purchasing tests on original export | 55 | 86 | Added 12 further controls, kept all original checks |
| Expanded tests on intermediate code | 132 | 9 | Seven unsupported scopes and two local follow-up restrictions |
| Expanded focused repeat | 1,128 | 0 | Preserved dependent clauses and coordinated targets |

The first intermediate source inspection missed manager-both and batch-manager. Subsequent source checks passed. The archive records setup and packaging diagnostics as well, including the initial patch output path error, group-count bookkeeping correction and two local archive preparation checks that initially lacked command metadata. No intermediate result is counted as a new acceptance result.

## Limits and containment

The parser recognizes supported first-party English constructions. It does not establish intent from arbitrary prose. Ambiguous attribution or a missing valid business binding still requires review. The evidence proves the tested orderings for the governed writers. PostgreSQL advisory locks require cooperating writers. Direct SQL outside the protocol is out of scope. The legacy fixed-queue fixture can predate the action table. Where no action store exists, there is no standard writer to order against. The tests do not measure production throughput or infer the cause of any live rejection.

No production system was accessed. No release, merge, deployment, program reactivation, live provider operation, outbound item, target expansion or ceiling change was performed. The existing revocation, receipts, suppression, holds and reported $0.2405 in reservations were left untouched. No production balance or historical gap was independently verified. Scout #1072 stays open.

## Scenario ledger

The four numbers in parentheses give qualification attempts, website reads, Hunter operations and Bouncer operations, in that order. Bold base cells mark the 19 failures. The commit race has the same company on both sides, with different lock order. A held case has no handoff. All times and PIDs describe these local runs.

### Independent cases

| Case | First-party excerpt | Base × 2 | Corrected × 2 |
|---|---|---|---|
| direct-site | We purchase cleaning services for our Manchester facility. | Maple Works (1/2/1/1) | Maple Works (1/2/1/1) |
| direct-other | We purchase cleaning services for our Dover facility. | Held (1/1/0/0) | Held (1/1/0/0) |
| only-site | We purchase cleaning services but only for our Manchester facility. | Maple Works (1/2/1/1) | Maple Works (1/2/1/1) |
| only-other | We purchase cleaning services but only for our Dover facility. | **Unsupported · Maple Works (1/2/1/1)** | Held (1/1/0/0) |
| direct-client | We purchase cleaning services for our customers. | Held (1/1/0/0) | Held (1/1/0/0) |
| only-client | We purchase cleaning services but only for our customers. | **Unsupported · Maple Works (1/2/1/1)** | Held (1/1/0/0) |
| only-tenant | We purchase cleaning services, but only for our tenants. | **Unsupported · Maple Works (1/2/1/1)** | Held (1/1/0/0) |
| only-agency | We sign janitorial contracts but only for other companies. | **Unsupported · Maple Works (1/2/1/1)** | Held (1/1/0/0) |
| hire-direct | We hire cleaning contractors. | Maple Works (1/2/1/1) | Maple Works (1/2/1/1) |
| hire-client | We hire cleaning contractors for our clients. | Held (1/1/0/0) | Held (1/1/0/0) |
| hire-restricted | We hire cleaning contractors, but only for our clients. | **Unsupported · Maple Works (1/2/1/1)** | Held (1/1/0/0) |
| manage-restricted | We manage cleaning contracts, but solely for our customers. | **Unsupported · Maple Works (1/2/1/1)** | Held (1/1/0/0) |
| buy-restricted | We buy janitorial services, but exclusively for our clients. | **Unsupported · Maple Works (1/2/1/1)** | Held (1/1/0/0) |
| supplier | We supply janitorial services to our customers. | Held (1/1/0/0) | Held (1/1/0/0) |
| goods | We purchase cleaning supplies and janitorial equipment. | Held (1/1/0/0) | Held (1/1/0/0) |
| dual-service-first | We purchase janitorial services and cleaning supplies. | **Missed · Held (1/1/0/0)** | Maple Works (1/2/1/1) |
| dual-service-last | We purchase cleaning supplies and janitorial services. | **Missed · Held (1/1/0/0)** | Maple Works (1/2/1/1) |
| dual-goods-last | We purchase cleaning equipment and office furniture. | Held (1/1/0/0) | Held (1/1/0/0) |
| annual-base | We purchase commercial cleaning services. | Maple Works (1/2/1/1) | Maple Works (1/2/1/1) |
| annual | We purchase commercial cleaning services annually. | **Missed · Held (1/1/0/0)** | Maple Works (1/2/1/1) |
| monthly | We purchase commercial cleaning services every month. | **Missed · Held (1/1/0/0)** | Maple Works (1/2/1/1) |
| annual-equipment | We purchase commercial cleaning equipment annually. | Held (1/1/0/0) | Held (1/1/0/0) |
| contractor-base | We hire a contractor to clean our facility. | Maple Works (1/2/1/1) | Maple Works (1/2/1/1) |
| contractor-local | We hire a local contractor to clean our facility. | **Missed · Held (1/1/0/0)** | Maple Works (1/2/1/1) |
| contractor-other | We hire a local contractor to clean our clients’ facilities. | Held (1/1/0/0) | Held (1/1/0/0) |
| manager-selects | Our facilities manager selects janitorial contractors. | Maple Works (1/2/1/1) | Maple Works (1/2/1/1) |
| manager-hires | Our facilities manager hires janitorial contractors. | Maple Works (1/2/1/1) | Maple Works (1/2/1/1) |
| manager-both | Our facilities manager selects and hires janitorial contractors. | **Missed · Held (1/1/0/0)** | Maple Works (1/2/1/1) |
| manager-goods | Our facilities manager selects and buys janitorial supplies. | Held (1/1/0/0) | Held (1/1/0/0) |
| manager-renews | Our facilities manager renews our janitorial contract. | **Missed · Held (1/1/0/0)** | Maple Works (1/2/1/1) |
| landlord-renews | Our landlord renews our janitorial contract. | Held (1/1/0/0) | Held (1/1/0/0) |
| renew-equipment | Our facilities manager renews our cleaning equipment lease. | Held (1/1/0/0) | Held (1/1/0/0) |
| batch-annual | We purchase commercial cleaning services annually. | **Missed · Scan limit (5/5/0/0)** | Maple Works (1/2/1/1) |
| batch-manager | Our facilities manager selects and hires janitorial contractors. | **Missed · Scan limit (5/5/0/0)** | Maple Works (1/2/1/1) |
| pair-client | We purchase cleaning services but only for our customers. | **Wrong choice · Maple Works (1/2/1/1)** | Cedar Works (2/3/1/1) |
| pair-other | We purchase cleaning services but only for our Dover facility. | **Wrong choice · Maple Works (1/2/1/1)** | Cedar Works (2/3/1/1) |
| verify-match | We purchase janitorial services. | Held (1/2/1/1) | Held (1/2/1/1) |
| verify-other | We purchase janitorial services. | Maple Works (1/2/1/1) | Maple Works (1/2/1/1) |
| commit-match | We purchase janitorial services. | **Earlier review · Maple Works (1/2/1/1)** | Maple Works (1/2/1/1) |
| commit-other | We purchase janitorial services. | Maple Works (1/2/1/1) | Maple Works (1/2/1/1) |

### Additional ordering controls

| Case | Ordering | Waiting PID | Blocking PID | Pending reviews | Committed handoffs |
|---|---|---:|---:|---:|---:|
| key-only | writer-waited | 409545 | 409538 | 1 | 1 |
| place-digest | writer-waited | 409912 | 409902 | 1 | 1 |
| business-digest | writer-waited | 410274 | 410273 | 1 | 1 |
| component-digests | writer-waited | 410599 | 410586 | 1 | 1 |
| legacy-business | writer-waited | 410896 | 410893 | 1 | 1 |
| alias-profile | writer-waited | 411225 | 411214 | 1 | 1 |
| other-key-same-profile | writer-waited | 411545 | 411526 | 1 | 1 |
| missing-suite | writer-waited | 411836 | 411835 | 1 | 1 |
| other-suite | independent | – | – | 1 | 1 |
| other-location | independent | – | – | 1 | 1 |
| other-company | independent | – | – | 1 | 1 |
| other-tenant | independent | – | – | 1 | 1 |
| queue-reference | writer-waited | 413555 | 413554 | 1 | 1 |
| verification-first | early-review | – | – | 1 | 0 |
| review-first | promotion-waited | 414050 | 414053 | 1 | 0 |
| review-rolled-back | promotion-waited | 414222 | 414223 | 0 | 1 |
| promotion-rolled-back | writer-waited | 414391 | 414390 | 1 | 0 |

## Reproduction

Run the following from the extracted evidence directory with Bash on a clean, unprivileged Linux x86-64 machine. The ZIP includes this script as `reproduce.sh`. Git and npm access are for setup only. Use no application credentials. The original run used parallel groups of the same published selections from independent exports, with the unmodified reviewer runner in both modes. The serial replay below uses the aggregate 026M command. The file `execution.json` preserves the parallel commands.

For offline review alone, run the verification commands through `python3 -B verify026n.py` in the extracted directory. To check the incremental bundle and reconstruct the three commit trees and development trees, run `./verify-git.sh /path/to/clone` in that directory with a clone containing the published review commits.

```bash
#!/usr/bin/env bash
# Linux x64 with Git, patch, tar, Python 3, npm and Node 24. No application credentials.
set -euo pipefail
evidence=$PWD
sha256sum -c SHA256SUMS
sha256sum -c before.SHA256SUMS
echo '9dddae7535ef2461bb799861859ad917bad764e1d0fc591025e5e46b7ed00657  SCOUT-P0-026M-independent-review.zip' |sha256sum -c -
(cd review; sha256sum -c SHA256SUMS; python3 -B verify.py)
python3 -B verify026n.py
base=2bd824b5a8aa3c97784799a01d4398c6437347fa
impl=$(python3 -B -c 'import json;print(json.load(open("commits.json"))["implementation"])')
work=$(mktemp -d)
echo "Disposable work and logs at $work"
git clone --branch review/scout-p0-026n-2bd824b5 https://github.com/pulseforgeatmns-ops/pulseforge-leadgen.git "$work/repo"
./verify-git.sh "$work/repo"
cd "$work/repo"
git switch --detach "$base"
test "$(git rev-parse HEAD)" = "$base"
test ! -e .env
queue=test/scoutReplenishmentReliabilityQueuePostgres.test.js
test "$(git hash-object "$queue")" = 5c151eb513504f077186102a35442812dea20573
npm ci --ignore-scripts --no-audit --no-fund
npm install --prefix "$work/tools" --ignore-scripts --no-audit --no-fund @embedded-postgres/linux-x64@18.7.0-beta.19
export SCOUT_PG="$work/tools/node_modules/@embedded-postgres/linux-x64"
node "$SCOUT_PG/scripts/hydrate-symlinks.js"
export PATH="$SCOUT_PG/native/bin:$PATH" LD_LIBRARY_PATH="$SCOUT_PG/native/lib"
export SCOUT_CANDIDATE_REQUIRE_POSTGRES=true MAX_P005_EXPECT_PG_MAJOR=18 MAX_P005_REQUIRE_EXPECTED_PG=1
export TMPDIR="$work"
out="$work/logs"
mkdir -p "$out/final"
stage() {
  mkdir "$work/$2"
  git -C "$work/repo" archive "$1" | tar x -C "$work/$2"
  cd "$work/$2"
  ln -s "$work/repo/node_modules" node_modules
  git apply --check "$evidence/review/loopback-only.patch"
  git apply "$evidence/review/loopback-only.patch"
  test "$(git hash-object "$queue")" = 5c151eb513504f077186102a35442812dea20573
}
stage "$base" baseline
bash test/helpers/runScout026M.sh all > "$out/published.tap" 2>&1
bash "$evidence/review/run-review.sh" baseline "$out/independent" > "$out/baseline.log" 2>&1
PYTHONPATH="$evidence" python3 -B -c 'import sys;from verify026n import *;print(before(Path(sys.argv[1]))["independent"]["perRun"])' "$out"
stage "$impl" corrected
(cd "$work/repo" && python3 -B "$evidence/check-source-trees.py" "$work/baseline" "$work/corrected")
bash test/helpers/runScout026M.sh all > "$out/final/published.tap" 2>&1
bash "$evidence/review/run-review.sh" corrected "$out/final/independent" > "$out/final/corrected.log" 2>&1
bash test/helpers/runScout026N.sh supplemental > "$out/final/026n-extra.tap" 2>&1
PYTHONPATH="$evidence" python3 -B -c 'import sys;from verify026n import *;print("Distinct passing results",calculate(Path(sys.argv[1]))["finalDistinct"])' "$out"
```
