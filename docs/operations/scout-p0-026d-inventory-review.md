# SCOUT-P0-026D inventory conversion review

**Both five-exclusion batches reached Cedar Works in the same scheduled cycle.** Each recorded five exclusions, one actual qualification attempt, one verified prospect and one internal handoff. Neither the scan allowance of five nor the provider limits changed. Both independent runs passed all 17 scenarios.

[Published 026C base](https://github.com/pulseforgeatmns-ops/pulseforge-leadgen/commit/4f817da4018c839e6010721e13e838b37bda6bb2) · [Review patch only](https://github.com/pulseforgeatmns-ops/pulseforge-leadgen/commit/3aa2dc760ee07a6931f788d8c98f61cda4120d8b) · [Tested implementation](https://github.com/pulseforgeatmns-ops/pulseforge-leadgen/commit/7fa431635a172c4ecfbb49b5dc132ce823a86383) · [Machine-readable observations](scout-p0-026d-results.json) · [Runner](../../test/helpers/runScout026D.sh)

## Baseline integrity

The supplied ZIP matched SHA-256 `d20a4ca5579e578d4b5eac48843ea07345ff6d1344cdf28e25a3a8332297510c`. All seven entries in its checksum manifest verified. The independent patch matched SHA-256 `4db6c210b03d6e3fd88414ffd932cd7bf37cbdf5ec81434f328af17c130db031`.

The baseline used the exact 026C checkout with queue test blob `056d2a8af2f125ed7eb8c8a5014d7122561fe550`. Only the supplied 118-line addition to the [queue test](../../test/scoutReplenishmentReliabilityQueuePostgres.test.js) was applied. The local fixture already supported disposable PostgreSQL, so the archive's optional socket adaptation was unnecessary. The baseline completed before any product edit. It reproduced 7 passing and 10 failing scenarios. All 32 review, transaction and ticket observations matched both supplied runs after sorting unordered lists.

## Independent observations

Every row used its own database. A handoff below includes a verified prospect. The proof joins that prospect, its company, the decision, successful outcome and internal handoff by PostgreSQL transaction ID. Counts are per run.

| Scenario | Unchanged services | Both corrected runs |
| --- | --- | --- |
| clean | One Maple handoff | One Maple handoff |
| clean-footer | Rejected legitimate footer | One Maple handoff |
| clean-emphasis | Rejected inline emphasis | One Maple handoff |
| neighbor | Blocked neighboring operator | Blocked |
| neighbor-large | Incorrect Maple handoff from Birch's facility | Zero admissions or handoffs |
| neighbor-label | Incorrect Maple handoff from Birch's first-person text | Zero admissions or handoffs |
| suite-same | One Maple handoff for Suite 7-A | One Maple handoff |
| suite-different | Incorrect handoff despite Suite 7-B | Blocked |
| suite-simple | Suite 8 blocked | Blocked |
| floor-numeric | 2nd floor blocked | Blocked |
| floor-words | Incorrect handoff despite second floor | Blocked |
| prior-claims | Five attempts, scan limit, Cedar missed | Five unchanged claims, only Cedar attempted and handed off |
| prior-review-keys | Five attempts, scan limit, Cedar missed | Five preserved reviews, only Cedar attempted and handed off |
| aliases-suite | Five IDs held, one Cedar handoff | Same |
| aliases-city | One alias fetched before Cedar | Five IDs held, only Cedar attempted and handed off |
| ticket-suite | Both due counts and claims zero | Same |
| ticket-city | Both due counts and claims one | Both due counts and claims zero |

All four incorrect baseline promotions were atomic. Each consumed a simulated lookup and verification. After correction, each had zero admissions, lookups, verifications, prospects and handoffs. The four six-listing batches each used one simulated search, one lookup and one verification. Only Cedar's first-party source was read, once for capture and once for required replay. The ticket probes stop at claim selection. Each independent run had zero external transport attempts and zero outbound items.

## Implementation and guarantees tested

- [Scheduled selection](../../services/scoutAutonomousCycle.js) checks ownership and [durable history](../../services/scoutUnfinishedIntake.js) under the same transaction locks as candidate reservation. Only a successful check records a candidate attempt and spends scan capacity. Existing exclusions retain their own identity, reason and history. Eligibility rejections carry `attempted=false` and `stage=eligibility`. The [scorecard](../../scripts/anchorScoutScorecard.js) separates these and identity holds from attempted qualifications. Historical receipts remain unchanged. Admission rechecks after network reads.
- [Identity normalization](../../services/scoutIntakeIdentity.js) finds the city adjacent to the state and ZIP. [Discovery and ticket protection](../../services/scoutDiscoveryProtection.js) use the same normalized name, official host and complete premises. A conflicting ID is held independently. Neither a shared field nor a changed fingerprint transfers progress. Front-door ownership checks retain compatibility with older premises digests.
- The full visible page is checked for premises contradictions, including compound identifiers and ordinal floors. Evidence extraction retains inline emphasis and separates blocks, labels and speakers. [Preparation and replay](../../services/scoutQueueIntake.js) and [materialization](../../services/scoutQueueAdmission.js) use the same statement selection. Snapshot hashes remain over the complete original. The evidence hash carries version 2 of the business binding, checked again on promotion. A previously unscoped or version 1 admission needs separate review.
- The [mixed-disposition race](../../test/helpers/scoutDurableDispositions.cjs) includes a pending review, active claim, completed work, prior rejection and terminal queue record. It verifies five distinct exclusions, unchanged protected records and one atomic Cedar handoff. The [additional identity tests](../../test/scoutInventoryQualification.test.js) include altered but internally hash-consistent snapshots and matching address variants.

### Consecutive cycles and restart

In the [two-cycle test](../../test/helpers/scoutInventoryConversion.cjs), one competing worker replenished on each day and the other observed the existing claim. Cedar Works qualified on the first day and Ash Works on the next, with a duplicate page inserted between cycles.

| Cumulative results | Distinct companies | Verified prospects | Atomic handoffs | Mock searches | Mock lookups | Mock verifications |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Cycle 1 | 1 | 1 | 1 | 1 | 1 | 1 |
| Cycle 2 | 2 | 2 | 2 | 1 | 2 | 2 |
| Restart and successor replay | 2 | 2 | 2 | 1 | 2 | 2 |

Two fresh processes competed under the same authority and again under a synthetic successor. The test compares persisted usage, attempts, exclusions, admissions, queue rows, prospects, handoffs and outbound items. It also tests another fingerprint and changed dependency. No duplicate provider operations, unauthorized ticket claims, duplicate prospects, duplicate handoffs or outbound items were observed. A distinct suite remained independently eligible.

## Counts and fixture changes

| Check | Passed | Failed | Skipped |
| --- | ---: | ---: | ---: |
| Published checks on unchanged 026C | 170 | 0 | 0 |
| Independent baseline, 17 scenarios with nested groups | 14 | 20 | 0 |
| Corrected original suite | 76 | 0 | 0 |
| Corrected 026B regressions | 29 | 0 | 0 |
| Ticket unit and integration | 26 | 0 | 0 |
| Previous independent 026B checks | 24 | 0 | 0 |
| Published 026C additions | 15 | 0 | 0 |
| 026D supplemental results | 32 | 0 | 0 |
| Independent 026C run 1 | 34 | 0 | 0 |
| Independent 026C run 2 | 34 | 0 | 0 |
| Separately rerun subset of the 76 | 16 | 0 | 0 |

There are **236 distinct corrected Node results**, including 170 existing, 32 supplemental and 34 independent. Each independent scenario produces one parent and one nested result. The second run and the 16-result repeated subset do not increase that total. No final cancellations, skipped or pending checks occurred.

**Two legacy inputs were expanded.** Every original assertion and listing remains. The old history case counted a research hold as its third attempt. The mixed case counted two protected records among six attempts. With the corrected services and the original inputs, these counts fell to 2 and 4. The development runs recorded 74 passes and 2 failures in the 76 group, and 24 passes and 2 failures in the 29 group, including each failed parent. Three subsequent nested checks in the latter group were unreached.

To exercise the same numerical assertions with real attempts, the history input adds a new misleading directory label. The [mixed input](../../test/helpers/scoutPremisesBinding.cjs) adds a conflicting compound suite and a written floor contradiction. These fresh records fail qualification. Added assertions check the protected identities have zero new attempts, the new records were actually examined, and the original inventory and provider totals remain unchanged. The separate 17-scenario review inputs and expectations were retained. The archive includes the pre-expansion logs so reviewers can distinguish these two runs from final validation.

**Follow-up checks.** The [first correction](https://github.com/pulseforgeatmns-ops/pulseforge-leadgen/commit/a4f2230ef51be9c7e14d6a8cf82a1f75c956ded9) passed the supplied review. Six additional checks failed on that revision. They exposed speaker changes such as “We are Birch Machines”, an intervening generic heading, location descriptions, floor conflicts outside paragraph tags and compound ordinal floors. The follow-up retains the speaker across generic headings, checks unwrapped text around address blocks, and normalizes written floors through ninety-ninth. The archive includes the 23/29 development run and a 64/64 focused check after correction. The latter includes one further test with a lower-case label and ordinary service language. These are development runs. All eight new tests are included in the 32 final supplemental results.

## Reproduction

Use an unprivileged Linux x86-64 account in a fresh checkout without production variables or credentials. The recorded versions were Node v24.22.3, npm 11.19.1 and PostgreSQL 18.7. Repository and dependency downloads need network access. The test commands preload the [external transport guard](../../test/helpers/denyExternalProviders.cjs) and use local provider doubles. The restricted database must be available or validation fails.

```bash
set -eu
git clone --branch review/scout-p0-026d-4f817da4 https://github.com/pulseforgeatmns-ops/pulseforge-leadgen.git
cd pulseforge-leadgen
git switch --detach 4f817da4018c839e6010721e13e838b37bda6bb2
npm ci --ignore-scripts --no-audit --no-fund
tools_dir=$(mktemp -d)
npm install --prefix "$tools_dir" --ignore-scripts --no-audit --no-fund @embedded-postgres/linux-x64@18.7.0-beta.19
export SCOUT_PG="$tools_dir/node_modules/@embedded-postgres/linux-x64"
node "$SCOUT_PG/scripts/hydrate-symlinks.js"
export PATH="$SCOUT_PG/native/bin:$PATH"
export LD_LIBRARY_PATH="$SCOUT_PG/native/lib"
export SCOUT_CANDIDATE_REQUIRE_POSTGRES=true MAX_P005_EXPECT_PG_MAJOR=18 MAX_P005_REQUIRE_EXPECTED_PG=1
bash test/helpers/runScout026C.sh > "$tools_dir/026d-baseline-170.tap" 2>&1
```

The test-only commit below already includes the supplied patch. The independent baseline must exit 1 with the ten expected scenario failures. Inspect the saved TAP for the individual assertions.

```bash
git switch --detach 3aa2dc760ee07a6931f788d8c98f61cda4120d8b
git diff --exit-code 4f817da4018c839e6010721e13e838b37bda6bb2 HEAD -- services scripts
status=0
node --require ./test/helpers/denyExternalProviders.cjs --test --test-reporter=tap \
  --test-name-pattern='Independent 026C' test/scoutReplenishmentReliabilityQueuePostgres.test.js \
  > "$tools_dir/026d-before.tap" 2>&1 || status=$?
test "$status" -eq 1
test "$(grep -c '^not ok [0-9]* - Independent 026C ' "$tools_dir/026d-before.tap")" -eq 10
test "$(grep -c '^ok [0-9]* - Independent 026C ' "$tools_dir/026d-before.tap")" -eq 7
```

The final implementation can be run as one command with `bash test/helpers/runScout026D.sh all` after switching to the tested commit. To capture the four separate final logs, run the following in the same shell.

```bash
git switch --detach 7fa431635a172c4ecfbb49b5dc132ce823a86383
bash test/helpers/runScout026D.sh existing > "$tools_dir/026d-existing.tap" 2>&1
bash test/helpers/runScout026D.sh supplemental > "$tools_dir/026d-extra.tap" 2>&1
bash test/helpers/runScout026D.sh independent > "$tools_dir/026d-independent-1.tap" 2>&1
bash test/helpers/runScout026D.sh independent > "$tools_dir/026d-independent-2.tap" 2>&1
grep -hE '^# (tests|pass|fail|cancelled|skipped|todo) ' "$tools_dir"/026d-*.tap
```

For a separate check of the delivered logs, unpack the evidence ZIP, change into its root and run `sha256sum -c SHA256SUMS` and `python3 verify026d.py`. The verifier recalculates the case results and transaction observations, compares both independent runs and checks the exported JSON. The repository patch includes the supplied test patch. Apply only the full patch if reconstructing the published correction from the base.

## Database permissions and constraints

The owner creates, seeds and inspects each disposable database on loopback. The [fixture](../../test/helpers/scoutOrdinaryIntake.cjs) creates `pulseforge_runtime LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE`, revokes public schema creation, grants schema usage and sequence usage/select, and applies the [runtime DML grants](../../scripts/database/runtime-grants.json) to fixture tables. Runtime DDL must fail with SQLSTATE `42501`. The scheduled workers and fresh replay processes use this restricted role. The unique index `acquisition_outbound_one_program` permits one non-revoked program per tenant. No constraint was relaxed. Legacy validation also contains unit tests and owner-run fixtures.

## Limits and containment

All results are synthetic. They demonstrate conversion and exclusion behavior for the tested cases. Live yield and the missing first-party captures and historical details for the original rejected identities remain unresolved. The attribution checks are conservative and can hold pages with unfamiliar markup, multiple speakers or ambiguous premises. The city parser targets the authorized New Hampshire addresses with state and postal code. Prior evidence without the current business binding stays held for separate review.

There was no production access, merge, deployment, reactivation, live or paid provider use, outbound creation or sending, budget increase or targeting expansion. The reported revocation of `outbound_0b8d80ce7487fc0e2a1bdbbf`, historical receipts, holds and $0.2405 in reservations were left untouched and were not independently queried. Any operational execution requires separate reviewed authority.
