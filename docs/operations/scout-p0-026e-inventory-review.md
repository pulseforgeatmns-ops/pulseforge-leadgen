# SCOUT-P0-026E qualification and historical eligibility

The correction recovered three valid website layouts, stopped three incorrect promotions before contact lookup and prevented all three unauthorized ticket claims. Both independent reruns passed all 18 scenarios. The consecutive scheduled test created two distinct verified prospects with matching internal handoffs in two transactions. All examples use synthetic businesses in disposable databases.

## Revision and verification

| Item | Value |
| --- | --- |
| Isolated branch | `review/scout-p0-026e-5e993245` |
| Published 026D base | [5e993245b931b25393366a5c9b6ba90d589dbb0c](https://github.com/pulseforgeatmns-ops/pulseforge-leadgen/commit/5e993245b931b25393366a5c9b6ba90d589dbb0c) |
| Supplied tests only | [d3c88b7a640f9be9941e83ff770be064d4ef3bb3](https://github.com/pulseforgeatmns-ops/pulseforge-leadgen/commit/d3c88b7a640f9be9941e83ff770be064d4ef3bb3) |
| Tested implementation | [2ae5d46420d11f9a38e929094a486a23f1744f4d](https://github.com/pulseforgeatmns-ops/pulseforge-leadgen/commit/2ae5d46420d11f9a38e929094a486a23f1744f4d) |
| Original queue test Git blob | `c292687cf866aa9b491096db7ca674e972bc7fe5` |
| Input ZIP SHA-256 | `5275bffcebd595136f5dec972db56dafcb38d6cce417a19c7568db1f29bcf164` |
| Independent patch SHA-256 | `9a60e29d1387091d928ff4a8fde6cb2798f50a4ffb7dfda42f58c6ba769ed137` |

The input ZIP and all seven internal hashes verified. The original published suite ran before application of the patch. The test-only commit applied the patch unchanged. No loopback adaptation was needed. The queue test is byte-identical at the test-only and implementation revisions. The final evidence commit adds only this report and the [machine-readable diagnostics](scout-p0-026e-results.json). Its exact SHA appears in the delivery archive.

## Every independent case

Both original runs had **9 passes and 9 failures**. All 31 diagnostic records per run agree with both supplied runs after sorting unordered evidence lists. Both corrected runs had **18 passes**, with identical observations after the same sorting. No scenarios were skipped.

Each business name in the table represents one admission, one simulated Hunter lookup, one simulated Bouncer verification, one verified prospect and one atomic handoff. A hold has zero of each. Ticket numbers give summary due / snapshot due / successful claims. Each row describes an isolated database per run.

| Scenario | Before, each run | After, each run | Reason or control |
| --- | --- | --- | --- |
| single | Maple Works | Maple Works | One site |
| footer-only | Held, failed | Maple Works | Footer supplies identity, main content supplies claims |
| repeat-footer | Held, failed | Maple Works | Same site repeated |
| different-footer | Held | Held | Conflicting premises |
| topic-heading | Held, failed | Maple Works | Ordinary topic and named operator |
| two-pages | Maple Works | Maple Works | Consistent identity and operating pages |
| other-address-first | Maple Works, failed | Held | Different operating premises first |
| other-address-last | Maple Works, failed | Held | Different operating premises last |
| self | Maple Works | Maple Works | Matching self-introduction |
| other-business | Maple Works, failed | Held | Another speaker owns the claims |
| ticket-fresh | 1 / 1 / 1 | 1 / 1 / 1 | Unattempted discovery |
| ticket-operator | 0 / 0 / 0 | 0 / 0 / 0 | Pending review |
| ticket-reject | 1 / 1 / 1, failed | 0 / 0 / 0 | Prior rejection |
| ticket-usage | 1 / 1 / 1, failed | 0 / 0 / 0 | Provider attempt |
| ticket-terminal | 1 / 1 / 1, failed | 0 / 0 / 0 | Terminal queue state |
| cycle-reject | Cedar Works | Cedar Works | `prior_queue_decision` |
| cycle-usage | Cedar Works | Cedar Works | `prior_provider_attempt` |
| cycle-terminal | Cedar Works | Cedar Works | `queue_prior_disposition` |

Each scheduled control skipped the protected candidate, retrieved only Cedar's page for capture and replay, and used one qualification attempt. The three previously incorrect admissions now stop before contact resolution. Ticket fixtures stop at claim and make no provider request. All independent databases had zero external attempts and outbound items.

### Inventory accounting

| Per independent run | Before | After |
| --- | ---: | ---: |
| Scheduled fixtures and attempted qualifications | 13 | 13 |
| Promotions and matching handoffs | 9 | 9 |
| Incorrect promotions | 3 | 0 |
| Legitimate handoffs across fixtures | 6 | 9 |
| Distinct legitimate business names across fixtures | 2 | 2 |
| Unauthorized ticket claims | 3 | 0 |

The two recurring businesses are Maple Works and Cedar Works. Repeating the same business in fresh databases does not establish additional inventory. The gain is three valid conversions in place of three misattributions. The [consecutive cycle test](../../test/helpers/scoutInventoryConversion.cjs) measures inventory in **one database**. Competing workers saw five conflicting provider IDs, held them, and qualified Cedar Works. A duplicate discovery page preceded the next cycle, which qualified Ash Works. Each race had one successful worker. Cumulative search / contact / verification counts were 1 / 1 / 1 and 1 / 2 / 2. Two attempts produced two companies, two distinct verified prospects and two handoffs. The proof joins company, verified prospect, decision, successful outcome and handoff on the same PostgreSQL `xmin` for each commit, checking the outcome fence and success reason.

Fresh worker pairs replayed the scope and a synthetic successor authority. The test compared usage, attempts, holds, queue, admissions, prospects, handoffs and outbound rows with the saved state. A separate [five-exclusion test](../../test/helpers/scoutDurableDispositions.cjs) preserved an operator hold, a claim, completed work, rejection and terminal enrichment, then qualified the sixth listing in the same cycle. Both tests observed zero duplicate provider operations, duplicate prospects, duplicate handoffs or outbound items.

The new [ticket tests](../../test/scoutEligibilitySupplement.test.cjs) show both counters at zero for five protected identities and one when a sixth is added. Only the new identity won a claim under contention. Two fresh processes found zero due or claimable after changed dependencies, fingerprints and listing details. A separate cross-fingerprint race counted one global candidate and yielded one claim. A rejection inserted between selection and the provider lock stopped the claim. Tenant 12 retained all six eligible controls. Single-field similarities did not transfer a terminal decision. Historical rows remained unchanged.

## Root causes and changed files

- [scoutIntakeIdentity.js](../../services/scoutIntakeIdentity.js) previously inferred conflicts from repeated addresses and missed contradictory work locations on pages without the target street. It now removes equivalent complete premises only for contradiction detection, checks every page for residual locations and units, and requires an affirmative business and premises pair. Identity is collected before footer removal. Structural boundaries, named operators, introductions and intervening clauses govern who can supply a first-person claim. Topical sections supply no facts of their own.
- [scoutQueueIntake.js](../../services/scoutQueueIntake.js) and [scoutQueueAdmission.js](../../services/scoutQueueAdmission.js) separate identity observations from substantive statements. They retain the source URL and full original snapshot hash, verify identity-only quotes against their own page, and rederive attributed evidence on replay and materialization. The autonomous description must match a substantive statement. The versioned business binding now uses v3. Existing ordinary and autonomous promotion checks require the current binding and evidence integrity. No older admission is rewritten.
- [scoutHistoricalEligibility.js](../../services/scoutHistoricalEligibility.js) centralizes Tenant 10 queue provenance, research state, dispositions, receipts, usage, quarantine, ownership and suppression checks. The earlier ticket query missed durable decisions, provider usage and terminal queue notes. The new lookup correlates structured candidate, Place ID and queue references and business facts. A single shared attribute on otherwise distinct complete listings does not transfer prior work. Ambiguous history and independent ownership or suppression evidence retain conservative holds. [anchorEmailQuarantine.js](../../services/anchorEmailQuarantine.js) exposes its existing verifier.
- [scoutUnfinishedIntake.js](../../services/scoutUnfinishedIntake.js) invokes that assessment for the existing autonomous selection and admission path, verifies the discovery work and locks and rereads a reusable queue record. The scheduler in `scoutAutonomousCycle.js` already calls this gate before charging the qualification allowance and again on admission. Its limits and authority logic are unchanged.
- [scoutDiscoveryProtection.js](../../services/scoutDiscoveryProtection.js), [scoutCandidateTickets.js](../../services/scoutCandidateTickets.js) and [scoutQueueEligibilitySummary.js](../../services/scoutQueueEligibilitySummary.js) apply exclusions across fingerprints before the selection limit. Claims refresh the assessment after work-row and provider locks. The global Tenant 10 summary counts each due canonical key once. Discovery is provenance and confers no retry permission.
- [Queue integration tests](../../test/scoutReplenishmentReliabilityQueuePostgres.test.js) contain only the independent patch relative to the base. [runScout026C.sh](../../test/helpers/runScout026C.sh) separates those cases from the original 76. [runScout026E.sh](../../test/helpers/runScout026E.sh) runs them twice plus the published and supplemental groups. The [attribution tests](../../test/scoutAttributionSupplement.test.cjs) exercise nine valid layouts, full-byte tampering and twelve adverse layouts in both orders. Negative cases update the altered snapshot hash to isolate attribution checks at preparation, replay and materialization. The other new test file covers ticket history as described above.
- This report and the [results JSON](scout-p0-026e-results.json) complete the changed-file inventory.

## Regression accounting

| Group | Published base | Corrected | Counted once |
| --- | ---: | ---: | ---: |
| Original | 76 | 76 | 76 |
| 026B | 29 | 29 | 29 |
| Candidate tickets | 26 | 26 | 26 |
| Repeated batch subset of original | 16 | 16 | 0 |
| Independent 026B | 24 | 24 | 24 |
| Supplemental 026C | 15 | 15 | 15 |
| Supplemental 026D | 32 | 32 | 32 |
| Independent 026C run 1 | 34 | 34 | 34 |
| Independent 026C run 2 | 34 | 34 | 0 |
| Published subtotal, distinct | 236 | 236 | 236 |
| Supplemental 026E | — | 38 | 38 |
| Independent 026D run 1 | 18 pass, 18 fail with patch | 36 | 36 |
| Independent 026D run 2 | 18 pass, 18 fail with patch | 36 | 0 |

**310 distinct final Node results passed.** Each scenario in the 026C and 026D independent reviews reports one parent and one child result. The 16-result subset and the second runs of 34 and 36 results are excluded from the distinct total. The 38 new results include 33 attribution checks and five ticket results including the parent. All final groups recorded zero failures, skips, cancellations and todos. The archive verifier also compares the original and corrected test names and all independent observations.

The archive retains exploratory logs separately from acceptance results. The pre-fix supplemental probes saw 10/22 attribution results pass and the ticket probe fail. During development the original 76 group reported 72 passes and four failures including parents. A shared-domain wrong-premises case and the quarantine error category needed correction. A topic-heading probe failed in an 85/86 run. Both page orders of a different team's self-introduction failed in a 33/35 run. Follow-ups passed 45/45, 86/86 and 99/99 in their respective focused runs. These runs overlap and are excluded from acceptance totals. The initial probes predate the expanded tests. No published or supplied assertion was removed or changed.

The [first implementation](https://github.com/pulseforgeatmns-ops/pulseforge-leadgen/commit/bf3e3ea69c8fc3551ca0c23d2623e831326497e0) passed both independent runs but failed one of 32 prior 026D supplemental results. Its city detector misread a suite abbreviation ending in a period as a locality. The correction leaves unit checks in force, distinguishes abbreviated units from cities, and adds a matching-city control. The 63-result focused check passed. The complete suite then ran again on the tested implementation. The prior logs are under `logs/bf3e3ea6`.

## Reproduction

Use a fresh unprivileged Linux x86-64 checkout with no production configuration or credentials. The recorded versions are Node v24.22.3, npm 11.19.1 and PostgreSQL 18.7. Start in the extracted evidence directory. The package and repository downloads need network access. Test commands preload the [transport guard](../../test/helpers/denyExternalProviders.cjs) and use local doubles.

```bash
set -euo pipefail
evidence=$PWD
sha256sum -c SHA256SUMS
sha256sum -c before.SHA256SUMS
(cd review && sha256sum -c SHA256SUMS)
python3 verify026e.py
work=$(mktemp -d)
git clone --branch review/scout-p0-026e-5e993245 https://github.com/pulseforgeatmns-ops/pulseforge-leadgen.git "$work/repo"
cd "$work/repo"
base=5e993245b931b25393366a5c9b6ba90d589dbb0c
red=d3c88b7a640f9be9941e83ff770be064d4ef3bb3
impl=2ae5d46420d11f9a38e929094a486a23f1744f4d
queue=test/scoutReplenishmentReliabilityQueuePostgres.test.js
git switch --detach "$base"
test "$(git hash-object "$queue")" = c292687cf866aa9b491096db7ca674e972bc7fe5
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
  for i in 1 2; do
    bash test/helpers/runScout026D.sh independent > "$1/026d-independent-$i.tap" 2>&1
  done
}
published "$out"
git apply --check "$evidence/independent-review.patch"
git apply --index "$evidence/independent-review.patch"
test "$(git write-tree)" = "$(git rev-parse "$red^{tree}")"
git diff --exit-code "$base" -- services scripts
for i in 1 2; do
  log="$out/026e-before-$i.tap"
  status=0
  node --require ./test/helpers/denyExternalProviders.cjs --test --test-reporter=tap \
    --test-name-pattern='Independent 026D' "$queue" > "$log" 2>&1 || status=$?
  test "$status" -eq 1
  test "$(grep -c '^not ok [0-9]* - Independent 026D ' "$log")" -eq 9
  test "$(grep -c '^ok [0-9]* - Independent 026D ' "$log")" -eq 9
  grep -q '^# skipped 0$' "$log"
done
git switch --detach "$red"
git switch --detach "$impl"
git diff --exit-code "$red" HEAD -- "$queue"
published "$out/final"
bash test/helpers/runScout026E.sh supplemental > "$out/final/026e-extra.tap" 2>&1
for i in 1 2; do
  bash test/helpers/runScout026E.sh independent > "$out/final/026e-after-$i.tap" 2>&1
done
grep -HE '^# (tests|pass|fail|cancelled|skipped|todo) ' "$out"/final/*.tap
cp -r "$evidence/review" "$work/review"
PYTHONPATH="$evidence" python3 -c 'import sys; from verify026e import calculate,Path; print(calculate(Path(sys.argv[1]))["distinctFinalNodeResults"])' "$out"
```

For the corrected suite alone, use `bash test/helpers/runScout026E.sh all` after setup at the tested revision. Each fixture owner creates, seeds and inspects a disposable loopback database. The [runtime fixture](../../test/helpers/scoutOrdinaryIntake.cjs) creates `pulseforge_runtime LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE`, revokes public schema creation, grants schema usage and sequence usage/select, and applies the [repository table grants](../../scripts/database/runtime-grants.json). A runtime CREATE TABLE must fail with SQLSTATE `42501`. All 18 review cases per run and the new ticket integration fixture use the restricted role. The existing suite also includes unit tests and owner-run fixtures. The partial unique index `acquisition_outbound_one_program` still permits only one non-revoked program per tenant. No migration or constraint changed.

## Limitations and containment

These are synthetic reproductions. They cannot recover missing historical first-party pages or establish live conversion, attribution for the original rejected identities or production workload cost. The attribution rules are conservative heuristics for the authorized New Hampshire scope. Unfamiliar layouts, ambiguous speakers and unresolved sites can still need manual review. Older evidence lacking the current business binding remains held. The shared history projection reads tenant history at selection and again under claim locks. Its latency and memory cost on production-sized history are unmeasured.

Only isolated review code and evidence were published. No production access, merge, deployment, live provider request, outbound action, budget increase, scope change, reactivation, retry grant or new live authority occurred. Revocation of `outbound_0b8d80ce7487fc0e2a1bdbbf`, historical receipts, holds and reported reservations of $0.2405 were left untouched. The reservation balance was not independently queried.
