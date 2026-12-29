# SCOUT-P0-026M · Purchasing intent and continuous eligibility

**For independent review only.** Both corrected runs passed the supplied verifier. Each primary run produced 22 eligible verified handoffs and correctly withheld 22 scheduled cases. The four ticket scenarios produced exactly one legitimate additional claim. The two writer runs stopped every promotion.

| Revision | Git object |
|---|---|
| Published 026L base | `fed91e36b7cf0d4493f2018cd691ea52d59b1f71` |
| Tests only | `866dcedcdaaea8cb62716d5f1a8a4bd3a5e9357c` |
| Tested implementation | `6beaf3675ddf048d20666b1db653c70eeb0aa275` |
| Isolated review branch | `review/scout-p0-026m-fed91e36` |

The publication commit adds this report and [machine-readable evidence](scout-p0-026m-results.json). Its exact SHA and tree are recorded externally in `commits.json` and in the bundle. The [executable runner](../../test/helpers/runScout026M.sh) checks the supplied fixture digests and generated Git blobs.

## Results

The two runs at each revision matched case by case under the original verifier. Each column below describes one primary run. Writer controls are separate.

| Primary measure | 026L | 026M |
|---|---:|---:|
| Scenarios passed / failed | 25 / 23 | 48 / 0 |
| Qualification attempts / searches | 52 / 44 | 44 / 44 |
| Website reads | 107 | 88 |
| Admissions | 29 | 28 |
| Hunter / Bouncer operations | 29 / 28 | 28 / 25 |
| Prospects / handoffs | 27 / 27 | 22 / 22 |
| Legitimate verified atomic handoffs | 16 | 22 |
| Legitimate Maple Works / Cedar Works | 12 / 4 | 18 / 4 |
| Unsupported / protected handoffs | 7 / 4 | 0 / 0 |
| Missed expected handoffs | 6 | 0 |
| Scheduled cases correctly withheld including operation counts | 5 | 22 |
| Legitimate / unauthorized additional claims | 1 / 0 | 1 / 0 |
| Protected attempts / prohibited website reads / prohibited contact operations | 0 / 10 / 2 | 0 / 0 / 0 |
| Batches reaching the scan limit | 2 | 0 |
| External attempts / outbound items | 0 / 0 | 0 / 0 |

| Standard writer per run | 026L | 026M |
|---|---:|---:|
| Scenarios passed / failed | 3 / 1 | 4 / 0 |
| Website reads / prohibited reads | 9 / 1 | 8 / 0 |
| Hunter / Bouncer operations | 2 / 1 | 2 / 1 |
| Promotions, handoffs, outbound items, external attempts | All zero | All zero |

The unchanged 026K comparison at `e29af5c419f1cc5e069b4bbfdc7b3fbdd403859c` ran once and matched the archived comparison with 25 passes and 23 failures. It had 18 legitimate, five unsupported and eight protected handoffs. The full comparison is in the results JSON.

| Corrected selection | Distinct Node results | Executions |
|---|---:|---:|
| Published 34 groups | 1,516 | 2,016 |
| Additional buyer and version checks | 145 | 145 |
| 14 timing cases, parent and nested | 28 | 28 |
| 48 primary scenarios, twice | 96 | 192 |
| Four standard-writer controls, twice | 8 | 16 |
| Total passing | **1,793** | **2,397** |

The final selected logs contain zero failures, cancellations, skips or TODOs. The published groups also passed before implementation. Counts follow the published convention for parent and nested Node results. They exclude 604 repeated executions from the distinct total, including the original repeated 16-result batch subset, duplicate independent runs and the second primary and writer runs. Published group sizes and names match the archived set. The two baseline primary TAP logs each contain 50 passing and 46 failing Node results. The baseline writer logs each contain six passing and two failing Node results. Development failures are itemized below.

## Provenance

| Artifact | Verified digest |
|---|---|
| Reviewer ZIP SHA-256 | `f0947b94cf0f5cc21e354fd203474940d41f7ee06d9da3858471a19e5d716b74` |
| Original queue blob | `5c151eb513504f077186102a35442812dea20573` |
| Primary copy | `6f8e7e97d166a0fe5f17068fa27e23b8a3a4e189` |
| Standard-writer copy | `0481b8d616cce5cfc12be2ddd26d5b667c270757` |
| Additional timing copy | `5cd51737cef7d7423c6acd2dab873de36bbf7be2` |
| Disposable harness with supplied loopback patch | `23d8925abffef276243160031fc73099d741c55c` |

The received verifier and its 12-file manifest were checked before product edits. Both primary baselines and both writer baselines matched the original diagnostic records and passed the supplied baseline check. All published selections and the new pre-change controls completed before the first service change. The archive’s `tree-checks.txt` records Git blob comparisons for the service, test, configuration, script, migration and package files in the three extracted trees, including the expected loopback override.

## Why the baseline failed

### What the buyer actually purchases

The old decision test accepted a contract noun without its scope, a selected vendor without the vendor's function, or a cleaning term somewhere after a buying verb. Seven unsupported businesses reached a verified handoff. Three bought goods, one selected furniture vendors and three agreed to supply services. The parser also missed four valid constructions involving responsibility for vendor selection, signing authority, hiring and contracting with a supplier. Those four individual misses and two batches where five valid candidates consumed the scan limit account for six missed handoffs.

The corrected policy in `services/scoutQualificationPolarity.js` evaluates the first-party actor, active or passive decision, delegated responsibility, transaction direction, service or instrument, scope and local beneficiary together. A service must be the purchase or qualify the procurement instrument. A product with a service modifier cannot satisfy this test. An unrelated transaction cannot borrow evidence from its supplier. The policy separates a seller's undertaking from an internal decision to hire, contract, sign, outsource or procure. Titles, staffing, supplying customers, intentions, denial, third-party authority and other premises remain insufficient. An external service provider can still supply a legitimate internal purchase.

`scoutIntakeIdentity.js` recognizes a parsed first-person purchasing predicate within the current speaker. Existing company, directory, conflicting declaration and physical site checks still apply. `scoutFacilityBuyerEvidenceCompletion.js` indexes an attributable service decision even when the wording uses an infinitive instead of a specific keyword. Preparation, replay, materialization and stored evidence call the shared classifier. Independent current operations and verified originals are still required. `scoutQueueAdmission.js` advances the business evidence binding from v10 to v11. Old proofs cannot authorize promotion by themselves. This change neither rewrites old notes nor creates authority to retry a candidate.

### Why a committed review was missed

Historical eligibility recognized nested identity digests. During a cycle, discovery protection separately indexed a top-level key and business details. This narrower view lost a matching Place or business digest. The scheduler also checked once before a multi-page replay. A new action or changed saved page could therefore allow another read. Some holds arriving during lookup or verification allowed a later contact operation or a complete promotion.

- `scoutHistoricalEligibility.js` shares operator-action indexing and historical aliases with `scoutDiscoveryProtection.js`. The matching set includes candidate and queue references, known Place references, business digests including legacy forms, the three-field receipt and bound profiles. Historical partial and conflicting identities remain reasons to hold. Review lookup retains the existing tenant and action type. It does not consume an action, merge provider identities or clear an exclusion.
- Selection and reuse check existing work before recording a qualification attempt. The queue reference follows the selected candidate. Each capture and each replay page now receives a fresh fenced preflight in the autonomous path. This covers a replay contact page as well. The locked transaction ends before network I/O. A changed source still fails complete snapshot verification.
- `scoutAutonomousCycle.js` validates the stored admission, evidence hashes, binding and existing decision under the discovery lock. It supplies a separate fresh check of operator actions. Repeating all completed-work exclusions here would block the current cycle on its own admission receipt.
- The runtime rechecks before contact reservation, after reservation before dispatch, before canonical persistence and at final confirmation. `scoutQueueRecovery.js` checks again inside the same transaction after writing the provisional outcome. A matching hold rolls back the company, prospect, decision, handoff and success outcome together. Previously committed reservations, provider receipts and the pending review survive. The search operation that discovers the candidate retains its existing budget and authority checks.

### Independent controls and persistent replay

All four six-listing scenarios finished with one attempt each. In the host-variant batch five protected listings had separate hold receipts and zero reads, then Cedar Works qualified within the same cycle. The vendor selection, responsibility and signing batches each accepted the first eligible Maple Works listing. The three pre-existing review representations in the other scheduled cases each protected the first listing and allowed Cedar Works to qualify. An unrelated review allowed Maple Works. The four ticket summaries matched the actual claim counts.

The new 145 checks cover 144 first-party statements plus proof version isolation. The 14 timing scenarios add 28 Node results. They exercise three captures followed by three replay pages, nested keys, a historical hostname digest, a component digest triple, bound profiles, a queue-only reference, separate premises, unrelated actions, both sides of the reservation and transaction confirmation. A review before Hunter reservation prevented the reservation. A review after reservation left the Hunter receipt in the reserved state with no dispatch. During confirmation both provider receipts survived and no business, prospect or handoff committed. Four unrelated or distinct-site controls completed. Per-case observations are in the results JSON under `validation.after.supplemental.proof`.

The existing persistent test in `test/helpers/scoutInventoryConversion.cjs` races two workers per scheduled day in one disposable database. One worker won each day. Five conflicting provider IDs retained five distinct holds and consumed no qualification slots. The first day produced Cedar Works. After insertion of a copied discovery page, the next day produced Ash Works. The SQL joins the verified prospect, company, decision, successful outcome and handoff by transaction ID (`xmin`), with two distinct commits overall.

| Cumulative proof | Companies | Verified prospects | Handoffs | Commits | Search / Hunter / Bouncer |
|---|---:|---:|---:|---:|---|
| Day 1 | 1 | 1 | 1 | 1 | 1 / 1 / 1 |
| Day 2 | 2 | 2 | 2 | 2 | 1 / 2 / 2 |

Two fresh worker processes replayed against the saved database, then two more replayed after a synthetic successor authority and a copied page. Snapshots of usage, attempts, admissions, holds, queue, prospects, handoffs and outbound items were compared at the corresponding boundaries. The changed fingerprint allowed only the independently distinct suite to claim a ticket. A changed dependency produced no additional claim. Capture and exact replay are intentional separate reads. The probes found no duplicate candidate work, provider dispatch, prospect or handoff.

## Environment, scope and limits

- Linux x86-64, Node 24.22.3, npm 11.19.1, Git 2.56.1 and Python 3.12.14. The supplied reviewer reported Node 24.24.0. Both independent baseline pairs matched its diagnostics after the supplied verifier's evidence sorting.
- Disposable PostgreSQL 18.7 from `@embedded-postgres/linux-x64@18.7.0-beta.19`. The fixture owner creates and seeds the isolated database. The scheduled path uses `pulseforge_runtime` with LOGIN, NOSUPERUSER, NOCREATEDB and NOCREATEROLE. The fixture revokes public schema creation, grants schema usage, sequence usage and select, then applies the repository table permissions from `scripts/database/runtime-grants.json`. Runtime DDL is tested for denial with SQLSTATE 42501. The partial unique index `acquisition_outbound_one_program` permits only one non-revoked program per tenant. Schema setup, fixture interventions and assertions use separate test clients. Earlier unit and migration tests retain their original harnesses.
- Every primary and writer case starts a disposable server. Each repeated selection runs in a fresh Node process. `test/helpers/denyExternalProviders.cjs` rejects external transports. All search, website, Hunter and Bouncer responses are synthetic. Review evidence includes the original ZIP, 12 verified internal hashes, the original reviewer scripts, the unmodified probes, TAP and the generated test copies. The 37 pre-change log digests are in `before.SHA256SUMS`.
- These cases measure scheduled outcomes under controlled interleavings. Recurring names are synthetic fixtures. They cannot establish production prevalence, yield, throughput, historical rejection causes or the presence of digest-only actions in production. The standard writer controls exercise the supported package builder and persistence path. The parser is rule-based and can withhold unfamiliar or ambiguous wording. A preflight observes committed state at its read. It cannot cancel an already-started call or serialize a remote operation with every possible independent write. No database lock is kept across a network operation.
- The change preserves the original scan, request and financial ceilings, targeting, historical exclusions, suppression and admission requirements. No production access, merge, deployment, reactivation, live calls or outbound activity. The revoked program, historical receipts, holds and reported $0.2405 remain untouched. Their live state was not queried. Scout #1072 stays open. Any operational execution requires separate authority.

## Intermediate results and fixture disclosures

All files named below are in `logs/development/`. The complete logs and phase patches are in the evidence ZIP. No failed run contributed a passing count.

| Log | Pass | Fail | Cancelled | Observation |
|---|---:|---:|---:|---|
| native-timeout.tap | 69 | 6 | 1 | Initial native run under load. The 120-second fixed-queue parent timed out. Six children encountered a closed pool. |
| loopback-timeout.tap | 69 | 6 | 1 | Same timeout during the supplied loopback run. One spend-limit expectation instead saw a manifest error and five children encountered a closed pool. |
| intent-before.tap | 61 | 84 | 0 | New purchaser tests against the base services. |
| continuity-before.tap | 8 | 20 | 0 | New timing tests against the base services. |
| continuous-first.tap | 0 | 28 | 0 | The capture refactor left a reference to the former authority variable and the fixture stopped before the intended intervention. |
| continuous-repeat.tap | 28 | 0 | 0 | Passing the previous authority explicitly restored the capture path. |
| buyer-first.tap | 983 | 4 | 0 | Three responsibility statements used “in charge of hiring”. Page attribution also mistook “we are responsible for” for a company introduction. |
| buyer-repeat.tap | 987 | 0 | 0 | Recognized the preposition and kept a parsed first-person buyer predicate within the current speaker. |
| 026f-teardown.tap | 80 | 1 | 0 | The lifecycle test finished its assertions, then the file failed with an asynchronous PostgreSQL termination during shutdown. The unchanged 026F supplemental group reran successfully with 80 results. |

The initial existing-suite launches overlapped under heavy load. I reduced parallelism and reran the full six-group existing selection with the supplied loopback patch and unchanged timeouts. The original 76 passed, including all six affected subtests. The other 28 baseline groups used the repository's native disposable harness. The environment supports both socket modes. The two primary and two writer baselines, historical comparison and all corrected acceptance runs used the supplied loopback patch in isolated trees. The reproducible command block runs the entire selection sequentially with that patch. The development run of the new continuity probes also exercised the native harness. The process-level connection error is consistent with the pool shutdown race documented in `test/helpers/closePostgresPool.js`. Its exact timing is unresolved. No test, assertion or timeout was changed to accommodate it.

Start with the test-only commit to reconstruct the development sequence. Apply `history.patch`, `authority.patch`, `buyer.patch` and `refine.patch` from the ZIP's development directory in order. The four tree IDs correspond to the first and repeat eligibility runs and the first and repeat purchaser runs. The last tree equals the tested implementation. The 987-result selection includes the new purchaser checks and earlier tests and is excluded from acceptance totals.

The original queue, reviewed assertions and received patches remain byte-identical. The primary and writer patches are applied in sequence to temporary copies. The writer patch alone adds the columns needed by the actual action writer to the synthetic table and routes four cases through that writer. The new timing patch applies separately to the original queue and supplies synthetic three-page captures and separate-client review writes. The additional purchaser suite supplies its own synthetic site and mocked transport. No production fixture, migration, runtime grant or dependency lock changed.

A full Git whitespace check reports the required single-space blank context lines at line 5 in each of `continuity.patch` and `independent-review.patch` and line 4 in `loopback-only.patch`. Removing those spaces would change the unified diffs. The remaining files pass the whitespace check. Each patch is checked by digest and reconstructed output.

## Scenario ledger

Bold cells mark baseline failures. Counts in parentheses show website reads / Hunter / Bouncer. A withheld business can still fail if a new operation started after a hold. Claim counts exclude the initial protected claim. Each primary and writer column gives the common result of its two runs.

### Primary suite

| Scenario | Expected | 026L × 2 | 026M × 2 |
|---|---|---|---|
| `ticket-key` | 0 additional | 0 additional | 0 additional |
| `ticket-place` | 0 additional | 0 additional | 0 additional |
| `ticket-business` | 0 additional | 0 additional | 0 additional |
| `ticket-foreign` | 1 additional | 1 additional | 1 additional |
| `cycle-key` | Cedar Works | Cedar Works (2/1/1) | Cedar Works (2/1/1) |
| `cycle-place` | Cedar Works | Cedar Works (2/1/1) | Cedar Works (2/1/1) |
| `cycle-business` | Cedar Works | Cedar Works (2/1/1) | Cedar Works (2/1/1) |
| `cycle-foreign` | Maple Works | Maple Works (2/1/1) | Maple Works (2/1/1) |
| `batch-host` | Cedar Works | Cedar Works (2/1/1) | Cedar Works (2/1/1) |
| `batch-select` | Maple Works | Maple Works (2/1/1) | Maple Works (2/1/1) |
| `batch-responsible` | Maple Works | **scan limit (5/0/0)** | Maple Works (2/1/1) |
| `batch-sign` | Maple Works | **scan limit (5/0/0)** | Maple Works (2/1/1) |
| `services` | Maple Works | Maple Works (2/1/1) | Maple Works (2/1/1) |
| `supplies` | held | **Maple Works (2/1/1)** | held (1/0/0) |
| `equipment` | held | **Maple Works (2/1/1)** | held (1/0/0) |
| `chemicals` | held | **Maple Works (2/1/1)** | held (1/0/0) |
| `software` | held | held (1/0/0) | held (1/0/0) |
| `furniture` | held | **Maple Works (2/1/1)** | held (1/0/0) |
| `serve` | held | **Maple Works (2/1/1)** | held (1/0/0) |
| `supply` | held | **Maple Works (2/1/1)** | held (1/0/0) |
| `provide` | held | **Maple Works (2/1/1)** | held (1/0/0) |
| `outsource` | Maple Works | Maple Works (2/1/1) | Maple Works (2/1/1) |
| `fromvendor` | Maple Works | Maple Works (2/1/1) | Maple Works (2/1/1) |
| `select` | Maple Works | Maple Works (2/1/1) | Maple Works (2/1/1) |
| `responsible` | Maple Works | **held (1/0/0)** | Maple Works (2/1/1) |
| `sign` | Maple Works | **held (1/0/0)** | Maple Works (2/1/1) |
| `hire` | Maple Works | **held (1/0/0)** | Maple Works (2/1/1) |
| `contractwith` | Maple Works | **held (1/0/0)** | Maple Works (2/1/1) |
| `late-capture-key` | held | held (1/0/0) | held (1/0/0) |
| `late-capture-place` | held | **held (4/0/0)** | held (1/0/0) |
| `late-capture-business` | held | **held (4/0/0)** | held (1/0/0) |
| `late-capture-foreign` | Maple Works | Maple Works (4/1/1) | Maple Works (4/1/1) |
| `late-capture-domain` | held | held (1/0/0) | held (1/0/0) |
| `late-capture-same` | Maple Works | Maple Works (4/1/1) | Maple Works (4/1/1) |
| `late-replay-key` | held | **held (4/0/0)** | held (3/0/0) |
| `late-replay-place` | held | **held (4/0/0)** | held (3/0/0) |
| `late-replay-business` | held | **held (4/0/0)** | held (3/0/0) |
| `late-replay-foreign` | Maple Works | Maple Works (4/1/1) | Maple Works (4/1/1) |
| `late-replay-domain` | held | **held (4/0/0)** | held (3/0/0) |
| `late-replay-same` | Maple Works | Maple Works (4/1/1) | Maple Works (4/1/1) |
| `late-lookup-key` | held | held (2/1/0) | held (2/1/0) |
| `late-lookup-place` | held | **Maple Works (2/1/1)** | held (2/1/0) |
| `late-lookup-business` | held | **Maple Works (2/1/1)** | held (2/1/0) |
| `late-lookup-foreign` | Maple Works | Maple Works (2/1/1) | Maple Works (2/1/1) |
| `late-verify-key` | held | held (2/1/1) | held (2/1/1) |
| `late-verify-place` | held | **Maple Works (2/1/1)** | held (2/1/1) |
| `late-verify-business` | held | **Maple Works (2/1/1)** | held (2/1/1) |
| `late-verify-foreign` | Maple Works | Maple Works (2/1/1) | Maple Works (2/1/1) |

### Standard writer

| Scenario | Expected | 026L × 2 | 026M × 2 |
|---|---|---|---|
| `late-capture-key` | held | held (1/0/0) | held (1/0/0) |
| `late-replay-key` | held | **held (4/0/0)** | held (3/0/0) |
| `late-lookup-key` | held | held (2/1/0) | held (2/1/0) |
| `late-verify-key` | held | held (2/1/1) | held (2/1/1) |

### Additional timing regressions

Each cell shows website reads / Hunter / Bouncer / handoffs. The supplemental JSON also lists the 145 purchaser and binding checks, one row per top-level case.

| Scenario | 026L | 026M |
|---|---|---|
| `capture-nested` | **6 / 0 / 0 / 0** | 2 / 0 / 0 / 0 |
| `replay-profile` | **6 / 0 / 0 / 0** | 4 / 0 / 0 / 0 |
| `replay-fingerprint` | **6 / 0 / 0 / 0** | 5 / 0 / 0 / 0 |
| `replay-prior-domain` | **6 / 0 / 0 / 0** | 5 / 0 / 0 / 0 |
| `replay-site-control` | 6 / 1 / 1 / 1 | 6 / 1 / 1 / 1 |
| `replay-unrelated` | 6 / 1 / 1 / 1 | 6 / 1 / 1 / 1 |
| `lookup-bound` | **6 / 1 / 1 / 1** | 6 / 1 / 0 / 0 |
| `lookup-queue` | **6 / 1 / 1 / 1** | 6 / 1 / 0 / 0 |
| `verify-candidate` | **6 / 1 / 1 / 1** | 6 / 1 / 1 / 0 |
| `verify-foreign` | 6 / 1 / 1 / 1 | 6 / 1 / 1 / 1 |
| `reservation-before` | **6 / 1 / 1 / 1** | 6 / 0 / 0 / 0 |
| `reservation-after` | **6 / 1 / 1 / 1** | 6 / 0 / 0 / 0 |
| `transaction-confirm` | **6 / 1 / 1 / 1** | 6 / 1 / 1 / 0 |
| `transaction-other` | 6 / 1 / 1 / 1 | 6 / 1 / 1 / 1 |

## Reproduction

From the extracted 026M evidence directory, run `./reproduce.sh` as an unprivileged user. GitHub and npm access are required for setup. Use an isolated Linux environment without application credentials. For offline checks, follow `README.txt` in the ZIP. This is the complete Bash runner.

```bash
#!/usr/bin/env bash
# Linux x64 with Git, patch, tar, Python 3, npm and Node 24. No application credentials.
set -euo pipefail
evidence=$PWD
sha256sum -c SHA256SUMS
sha256sum -c before.SHA256SUMS
echo 'f0947b94cf0f5cc21e354fd203474940d41f7ee06d9da3858471a19e5d716b74  SCOUT-P0-026L-independent-review.zip' |sha256sum -c -
(cd review; sha256sum -c SHA256SUMS; python3 -B verify.py)
python3 -B verify026m.py
base=fed91e36b7cf0d4493f2018cd691ea52d59b1f71
impl=$(python3 -B -c 'import json;print(json.load(open("commits.json"))["implementation"])')
work=$(mktemp -d)
echo "Disposable work and logs at $work"
git clone --branch review/scout-p0-026m-fed91e36 https://github.com/pulseforgeatmns-ops/pulseforge-leadgen.git "$work/repo"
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
run() {
  node --require ./test/helpers/denyExternalProviders.cjs --test --test-reporter=tap "$@"
}
stage "$base" baseline
bash test/helpers/runScout026L.sh all > "$out/published.tap" 2>&1
patch --silent --batch --fuzz=0 --output=test/independent-l.cjs "$queue" < "$evidence/review/independent-review.patch"
test "$(git hash-object test/independent-l.cjs)" = 6f8e7e97d166a0fe5f17068fa27e23b8a3a4e189
patch --silent --batch --fuzz=0 --output=test/writer-l.cjs test/independent-l.cjs < "$evidence/review/writer-control.patch"
test "$(git hash-object test/writer-l.cjs)" = 0481b8d616cce5cfc12be2ddd26d5b667c270757
for i in 1 2; do
  status=0
  run --test-name-pattern='Independent 026L' test/independent-l.cjs > "$out/red-$i.tap" 2>&1 || status=$?
  test "$status" = 1
done
for i in 1 2; do
  status=0
  run --test-name-pattern='Independent 026L late-(capture|replay|lookup|verify)-key$' test/writer-l.cjs > "$out/writer-$i.tap" 2>&1 || status=$?
  test "$status" = 1
done
python3 -B "$evidence/review/verify.py" --baseline "$out"/red-{1,2}.tap "$out"/writer-{1,2}.tap
stage e29af5c419f1cc5e069b4bbfdc7b3fbdd403859c comparison
cp "$work/baseline/test/independent-l.cjs" test/
status=0
run --test-name-pattern='Independent 026L' test/independent-l.cjs > "$out/comparison.tap" 2>&1 || status=$?
test "$status" = 1
PYTHONPATH="$evidence" python3 -B -c 'import sys;from verify026m import *;print(before(Path(sys.argv[1]))["published"])' "$out"
stage "$impl" corrected
bash test/helpers/runScout026M.sh published > "$out/final/published.tap" 2>&1
bash test/helpers/runScout026M.sh supplemental > "$out/final/026m-extra.tap" 2>&1
for kind in primary writer; do
  for i in 1 2; do
    bash test/helpers/runScout026M.sh "$kind" > "$out/final/$kind-$i.tap" 2>&1
  done
done
python3 -B "$evidence/review/verify.py" "$out/final"/primary-{1,2}.tap "$out/final"/writer-{1,2}.tap
PYTHONPATH="$evidence" python3 -B -c 'import sys;from verify026m import *;print("Verified distinct results",calculate(Path(sys.argv[1]))["distinctFinalNodeResults"])' "$out"
```
