# SCOUT-P0-026F qualification accuracy and discovery exclusions

The independent fixtures now produce **16 legitimate handoffs from 23 qualification attempts**, up from 10 legitimate handoffs in 31 attempts. Total promotions remain 16. Five unsupported businesses and one protected provider alias had been counted as successes. The two corrected six-listing batches now reach a verified handoff on their first eligible attempt. The separate consecutive-cycle test produced two distinct verified businesses in one database.

These figures describe synthetic fixtures. They do not estimate live conversion.

## Reviewed revisions

| Item | Verified value |
| --- | --- |
| Isolated branch | `review/scout-p0-026f-3f55d8d7` |
| Published 026E base | [3f55d8d735bc7c92da879b620cb681da964a8f70](https://github.com/pulseforgeatmns-ops/pulseforge-leadgen/commit/3f55d8d735bc7c92da879b620cb681da964a8f70) |
| Unchanged independent patch only | [c36ccf38a4945405bf487833c8ae73a4cfc52f89](https://github.com/pulseforgeatmns-ops/pulseforge-leadgen/commit/c36ccf38a4945405bf487833c8ae73a4cfc52f89) |
| Tested implementation | [be59327c36e4b215ebc41fe09d8b957341afbce4](https://github.com/pulseforgeatmns-ops/pulseforge-leadgen/commit/be59327c36e4b215ebc41fe09d8b957341afbce4) |
| Base queue-test blob | `310d8f62514e32f5c50e2ef65ba9fcd2383faa23` |
| Patched queue-test blob | `5709da6b33b47c9545d39484a1e746bd436834b9` |
| Input archive SHA-256 | `225399d46da47b6e2db41843135bf1dafb3ca8a2da9135e9186eba1ee66dd75c` |
| Independent patch SHA-256 | `dea36b10df2981ba75bc4cb7fd386524d291b93f4cea0cc4233797d928cd8499` |

The ZIP and all seven internal checksums verified. All 310 published results ran on the exact base before applying the test patch. Both baseline runs finished before any service changes. The queue test is byte-identical to the patched blob. The optional loopback patch was unnecessary. The publication commit adds only this report and [machine-readable results](scout-p0-026f-results.json). Its SHA and tree ID are in the archive README.

## Results for every independent scenario

Both baseline runs reproduced **14 passing, 12 failing and zero skipped scenarios**. All 49 diagnostics per run matched both supplied logs after sorting the unordered evidence lists. Each corrected run passed **26 of 26** with identical diagnostics. Each case uses a fresh database. The observations below apply to each run.

A company in the table means one admission, one mocked Hunter operation, one mocked Bouncer verification, one verified prospect and one internal handoff. A hold means zero of all five. A scan limit means five attempts and zero admissions. Ticket figures show summary due / snapshot due / new claims after a real initial claim.

| Independent scenario | Base observation | Corrected observation | What was checked |
| --- | --- | --- | --- |
| batch-formatted | Maple Works | Maple Works | Formatted area |
| batch-digits | Scan limit, failed | Maple Works | Unformatted area |
| batch-identical | Cedar Works | Cedar Works | Five active claims, changed provider IDs |
| batch-extended | Scan limit, failed | Cedar Works | Same five, ZIP+4 in history |
| full-street | Maple Works | Maple Works | Full address |
| short-same | Held, failed | Maple Works | Same street with a separate full identity |
| short-different | Held | Held | Wrong street |
| area-formatted | Maple Works | Maple Works | Comma-separated quantity |
| area-digits | Held, failed | Maple Works | Five-digit quantity |
| plain | Maple Works | Maple Works | Paragraphs |
| bullet-list | Held, failed | Maple Works | Same speaker across list items |
| own-name | Maple Works | Maple Works | Matching declared name |
| foreign-name | Maple Works, failed | Held | Foreign declaration before first-person claims |
| local-clause | Maple Works | Maple Works | Local operation with trailing clause |
| foreign-clause | Maple Works, failed | Held | Foreign operation with trailing clause |
| foreign-upper | Maple Works, failed | Held | Uppercase foreign city |
| foreign-simple | Held | Held | Foreign city |
| active | Maple Works | Maple Works | Facility opened |
| closed | Maple Works, failed | Held | Permanent closure |
| negative-buyer | Maple Works, failed | Held | Explicit purchasing denial |
| ticket-identical | 0 / 0 / 0 | 0 / 0 / 0 | Matching ZIP5 |
| ticket-extended | 1 / 1 / 1, failed | 0 / 0 / 0 | Compatible ZIP+4 |
| ticket-distinct | 1 / 1 / 1 | 1 / 1 / 1 | Different business on the same domain |
| cycle-identical | Cedar Works | Cedar Works | Prior alias skipped |
| cycle-extended | Maple Works, failed | Cedar Works | Protected alias skipped despite postal precision |
| cycle-distinct | Maple Works | Maple Works | Unrelated prior listing |

### What changed in inventory

| Metric per independent run | Base | Correction |
| --- | ---: | ---: |
| Scheduled fixtures | 23 | 23 |
| Qualification attempts | 31 | 23 |
| Total promotions | 16 | 16 |
| Unsupported or protected promotions | 6 | 0 |
| Legitimate verified handoffs | 10 | 16 |
| Distinct legitimate business names across fixtures | 2 | 2 |
| Unauthorized ticket claims | 1 | 0 |
| Qualification attempts on protected listings | 6 | 0 |
| Research and replay reads on protected listings | 7 | 0 |
| Mocked lookup / verification calls on protected listings | 1 / 1 | 0 / 0 |
| External attempts / outbound items | 0 / 0 | 0 / 0 |

The same Maple Works and Cedar Works names recur across isolated fixtures. Counting all handoffs as distinct additions would overstate inventory. The two recovered batches have different first eligible listings. The area batch qualifies Maple Works immediately. In the protected batch, five separate identity holds precede Cedar Works at position six. Only Cedar's URL is fetched for capture and replay. The five held listings consume zero qualification attempts, research fetches or contact operations. Previously, each generated a simulated 503 on a protected URL. No prior claim was modified. The separate protected cycle previously captured and replayed Maple Works and made two simulated contact-provider calls. Both stages are now skipped for that alias. A prior claim by itself does not establish prior billing.

The [consecutive-cycle regression](../../test/helpers/scoutInventoryConversion.cjs) starts with five disputed provider IDs. Two workers race each day, with one successful worker. Cedar Works qualifies on the first day and Ash Works on the second despite a duplicate discovery page. The single database contains two attempts, two verified prospects, two distinct businesses, two handoffs and two commits. The SQL proof requires matching PostgreSQL `xmin` across company, prospect, decision, successful outcome and handoff, including the outcome fence and success reason. Cumulative mocked search / lookup / verification counts are 1 / 1 / 1 and 1 / 2 / 2. Fresh worker pairs repeat the scope and a synthetic successor authority. Assertions compare the persisted usage, attempts, holds, queue, admissions, prospects, handoffs and outbound items to the pre-replay rows. The [five-disposition fixture](../../test/helpers/scoutDurableDispositions.cjs) independently reaches Cedar after five durable exclusions.

The [postal ticket regression](../../test/scoutPostalHistory.test.cjs) exercises both directions of the ZIP5 and ZIP+4 difference, conflicting extensions, changed Place IDs, fingerprints, dependencies, two competing claims and two fresh processes. All three historical rows remain unchanged and both counters and claims stay zero. A compatible untouched identity is claimable exactly once across two fingerprints. A different suite and separate operator remain eligible. A committed operator review wins the locked recheck. There were zero observed duplicate provider operations, unauthorized claims, incorrect promotions, duplicate prospects, duplicate handoffs or outbound items in final validation.

## Root causes and changed files

- [scoutIntakeIdentity.js](../../services/scoutIntakeIdentity.js) previously treated any two letters followed by five digits as a postal code, including “is 50000”. It also treated every residual street as conflicting and every repeated list item as a new speaker. The correction recognizes postal context, separates area measurements from house numbers, and permits an exact short street only alongside independent complete binding. Contradictory streets, localities and unit identifiers remain vetoes. A list of first-person statements can inherit its speaker. Labeled entries and directory structures still require their own speaker. Company declarations and operating locations are checked before statements are selected.
- [scoutDiscoveryProtection.js](../../services/scoutDiscoveryProtection.js) previously partitioned identical businesses by postal precision. The collision key now uses normalized business name, official domain and full premises through ZIP5, including units. Every explicit extension in the group is checked together. A ZIP5 cannot bridge two different extensions. Disputed IDs retain their own provenance and holds. No candidate records are merged.
- [scoutHistoricalEligibility.js](../../services/scoutHistoricalEligibility.js), [scoutUnfinishedIntake.js](../../services/scoutUnfinishedIntake.js) and [scoutAutonomousCycle.js](../../services/scoutAutonomousCycle.js) compare the same premises across structured decisions, provider usage, active work, queue reuse and autonomous receipts. A new receipt carries a business collision digest alongside the original provider and premises identifiers. The existing ticket, summary and scheduler entry points use these checks before limits and under transaction locks. Admission rechecks after capture. Raw postal evidence, eligibility stages and retry restrictions are preserved.
- [scoutQualificationPolarity.js](../../services/scoutQualificationPolarity.js), [scoutFacilityBuyerEvidenceCompletion.js](../../services/scoutFacilityBuyerEvidenceCompletion.js) and [acquisitionFacilityBuyerQualification.js](../../services/acquisitionFacilityBuyerQualification.js) reject negative or closed-facility claims before extraction and scoring. The prior keyword and evidence-kind checks could accept a statement denying the very relationship being scored. A trusted kind cannot override the text.
- [scoutQueueIntake.js](../../services/scoutQueueIntake.js) and [scoutQueueAdmission.js](../../services/scoutQueueAdmission.js) share the substantive evidence gate across preparation, replay, materialization and stored admissions, including autonomous promotion. Original snapshot hashes and quote provenance remain required. The v4 business binding prevents earlier evidence from silently acquiring the corrected checks.
- The [original test file](../../test/scoutReplenishmentReliabilityQueuePostgres.test.js) contains only the supplied 148-line addition. [runScout026C.sh](../../test/helpers/runScout026C.sh) separates that suite from the 76-result group. [runScout026F.sh](../../test/helpers/runScout026F.sh) executes the full suite and both independent reruns. [Qualification tests](../../test/scoutQualificationAccuracy.test.cjs) and the postal history test above add synthetic controls. Altered pages receive matching updated hashes in negative attribution tests, so a stale byte hash cannot explain a hold. Positive cases test byte tampering separately.
- The final two files are this report and the linked JSON.

## Regression accounting

| Group | Final passing Node results | Included in distinct total |
| --- | ---: | ---: |
| Original tests | 76 | 76 |
| 026B added cases | 29 | 29 |
| Candidate tickets | 26 | 26 |
| Repeated batch subset | 16 | 0 |
| Independent 026B | 24 | 24 |
| Supplemental 026C | 15 | 15 |
| Supplemental 026D | 32 | 32 |
| Independent 026C twice | 34 + 34 | 34 |
| Supplemental 026E | 38 | 38 |
| Independent 026D twice | 36 + 36 | 36 |
| Qualification accuracy | 51 | 51 |
| Postal history, including parent | 7 | 7 |
| Related buyer, lifecycle and continuity tests | 22 | 22 |
| Independent 026E twice | 52 + 52 | 52 |
| **Total** | **580** | **442** |

All 310 published results passed before and after. The new independent suite contributes 26 parent and 26 nested results once. The additional group contributes 58 new results and 22 existing checks outside the 310. Removing the 16-result subset and the repeated 34, 36 and 52 results excludes 138 repeated executions. Final failures, skips, cancellations and todos were all zero. The verifier compares the published test names against the supplied log and every baseline group against the final run.

**Development history.** The added exploratory tests on the unmodified services recorded 41 passes and 22 failures, including a parent that stopped before its nested assertions. Three protected postal aliases were due and claimed. A later postal pilot had a test-helper naming error, corrected before the 22-result combined history run. The first independent pilot passed, but one legacy manager-preview test and its parent failed in a 74/76 run. A temporary purchasing-keyword requirement exceeded the existing documented facility-operator policy. The final version preserves the established categories, screens out negation and closure, and checks attributed evidence at every gate. The targeted recovery rerun passed 29/29. Logs other than the published baseline, two independent baseline runs and final suite are exploratory and excluded from the totals.

## Environment and reproducibility

Use Linux x86-64 as an unprivileged user in a clean directory with no provider credentials or production configuration. The recorded versions are Node v24.22.3, npm 11.19.1 and PostgreSQL 18.7. The [fixture](../../test/helpers/scoutOrdinaryIntake.cjs) uses the owner for local schema setup, seeding and inspection. It creates `pulseforge_runtime LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE`, revokes public schema creation, grants schema usage and sequence usage/select, and applies the [runtime DML grants](../../scripts/database/runtime-grants.json) to fixture tables. The runtime must receive SQLSTATE `42501` on CREATE TABLE. Each independent scenario runs in a fresh loopback database with the partial unique index `acquisition_outbound_one_program` allowing one non-revoked program per tenant. The original suite also includes owner-run fixtures and unit tests. All provider operations use doubles. The [transport guard](../../test/helpers/denyExternalProviders.cjs) rejects external requests.

Start in the extracted ZIP directory. The archive includes the following block as executable `reproduce.sh`. Repository and package downloads require network access. For a local evidence-only inspection, use the first four checks through `python3 verify026f.py`. After setup at the tested revision, `bash test/helpers/runScout026F.sh all` runs all corrected groups.

```bash
set -euo pipefail
evidence=$PWD
sha256sum -c SHA256SUMS
sha256sum -c before.SHA256SUMS
(cd review && sha256sum -c SHA256SUMS)
python3 verify026f.py
work=$(mktemp -d)
git clone --branch review/scout-p0-026f-3f55d8d7 https://github.com/pulseforgeatmns-ops/pulseforge-leadgen.git "$work/repo"
cd "$work/repo"
base=3f55d8d735bc7c92da879b620cb681da964a8f70
red=c36ccf38a4945405bf487833c8ae73a4cfc52f89
impl=be59327c36e4b215ebc41fe09d8b957341afbce4
queue=test/scoutReplenishmentReliabilityQueuePostgres.test.js
git switch --detach "$base"
test "$(git hash-object "$queue")" = 310d8f62514e32f5c50e2ef65ba9fcd2383faa23
npm ci --ignore-scripts --no-audit --no-fund
npm install --prefix "$work/tools" --ignore-scripts --no-audit --no-fund @embedded-postgres/linux-x64@18.7.0-beta.19
export SCOUT_PG="$work/tools/node_modules/@embedded-postgres/linux-x64"
node "$SCOUT_PG/scripts/hydrate-symlinks.js"
export PATH="$SCOUT_PG/native/bin:$PATH" LD_LIBRARY_PATH="$SCOUT_PG/native/lib"
export SCOUT_CANDIDATE_REQUIRE_POSTGRES=true MAX_P005_EXPECT_PG_MAJOR=18 MAX_P005_REQUIRE_EXPECTED_PG=1
export TMPDIR="$work"
out="$work/logs"
mkdir -p "$out/final"
published() {
  bash test/helpers/runScout026D.sh existing > "$1/026d-existing.tap" 2>&1
  bash test/helpers/runScout026D.sh supplemental > "$1/026d-extra.tap" 2>&1
  bash test/helpers/runScout026E.sh supplemental > "$1/026e-extra.tap" 2>&1
  for i in 1 2; do
    bash test/helpers/runScout026D.sh independent > "$1/026d-independent-$i.tap" 2>&1
    bash test/helpers/runScout026E.sh independent > "$1/026e-after-$i.tap" 2>&1
  done
}
published "$out"
PYTHONPATH="$evidence" python3 -c 'import sys; from published import published,Path; print(published(Path(sys.argv[1]))["distinct"])' "$out"
git apply --check "$evidence/independent-review.patch"
git apply --index "$evidence/independent-review.patch"
test "$(git write-tree)" = "$(git rev-parse "$red^{tree}")"
git diff --exit-code "$base" -- services scripts
for i in 1 2; do
  log="$out/026f-before-$i.tap"
  status=0
  node --require ./test/helpers/denyExternalProviders.cjs --test --test-reporter=tap \
    --test-name-pattern='Independent 026E' "$queue" > "$log" 2>&1 || status=$?
  test "$status" -eq 1
  test "$(grep -c '^not ok [0-9]* - Independent 026E ' "$log")" -eq 12
  test "$(grep -c '^ok [0-9]* - Independent 026E ' "$log")" -eq 14
  grep -q '^# skipped 0$' "$log"
done
git switch --detach "$red"
git switch --detach "$impl"
git diff --exit-code "$red" HEAD -- "$queue"
published "$out/final"
bash test/helpers/runScout026F.sh supplemental > "$out/final/026f-extra.tap" 2>&1
for i in 1 2; do
  bash test/helpers/runScout026F.sh independent > "$out/final/026f-after-$i.tap" 2>&1
done
grep -HE '^# (tests|pass|fail|cancelled|skipped|todo) ' "$out"/final/*.tap
cp -r "$evidence/review" "$work/review"
PYTHONPATH="$evidence" python3 -c 'import sys; from verify026f import calculate,Path; print(calculate(Path(sys.argv[1]))["distinctFinalNodeResults"])' "$out"
```

## Limits and containment

The controls cover the reported failures and additional variants. They cannot reconstruct missing first-party captures, prove historical causes, or establish live conversion rates. English-language location and attribution rules remain conservative. Unfamiliar markup, unresolved postal associations and contradictory evidence can require operator review. Historical identity resolution depends on retained identifiers, business facts or linked discovery evidence. No legacy history is rewritten. Earlier evidence without the current binding remains held. History projection cost and lock contention have not been measured on production-scale data.

No live environment was accessed. No merge, deployment, reactivation, real provider request, outbound operation, retry authorization, targeting expansion or change to financial, scan or provider ceilings occurred. The revoked program `outbound_0b8d80ce7487fc0e2a1bdbbf`, historical receipts, holds and reported $0.2405 in reservations were left untouched. Their production state was not independently queried.
