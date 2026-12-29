# SCOUT-P0-026G inventory qualification and business identity

The corrected implementation passed **28 of 28 independent scenarios twice**. Each run made 24 qualification attempts and committed **16 verified internal handoffs**. No protected listing consumed a qualification attempt, a website read or a contact-provider operation. All results are from synthetic fixtures.

**The requested exact total of 14 conflicts with the unchanged assertions.** Nine baseline handoffs were legitimate. Five cases with no handoff now succeed, bringing that subtotal to 14. In two additional cases, `cycle-alias` and `cycle-reverse`, the old code promoted a protected Maple Works. Each assertion requires a replacement handoff for Cedar Works. The patch has 24 scheduled cases, of which 16 require a handoff and eight require none. The four direct ticket cases do not create inventory. Omitting either replacement would fail its assertion. The results file records that the exact total of 14 was not met.

## Review revisions

| Item | Verified value |
| --- | --- |
| Isolated branch | `review/scout-p0-026g-0701844b` |
| Published 026F base | [0701844b785b49fbca25f5bca7f6647944d69f49](https://github.com/pulseforgeatmns-ops/pulseforge-leadgen/commit/0701844b785b49fbca25f5bca7f6647944d69f49) |
| Independent test patch only | [c474f9a83db385e8b90bbae0cf39a4bdab5215a5](https://github.com/pulseforgeatmns-ops/pulseforge-leadgen/commit/c474f9a83db385e8b90bbae0cf39a4bdab5215a5) |
| Tested implementation | [d13ff5248236d5b797a91c8d72aa4b03041c27d5](https://github.com/pulseforgeatmns-ops/pulseforge-leadgen/commit/d13ff5248236d5b797a91c8d72aa4b03041c27d5) |
| Original queue-test blob | `5709da6b33b47c9545d39484a1e746bd436834b9` |
| Patched queue-test blob | `41118a06cadf22cd21c2bd719399fce0bc0654d0` |
| Input archive SHA-256 | `6994ab6cc1950b71e77e51095a91d33884b32ccfe6f656b5bd9a38404b6813f5` |
| Independent patch SHA-256 | `23e23bd55dba2fdb06901d191949e37233738c862fd8774820e4f708aecf5410` |

The ZIP, all seven internal checksums and the patch matched. All 442 published results were reproduced before the patch was applied. The two baseline runs finished before service changes. Both runs matched the supplied 52 diagnostics per run after sorting evidence statements. Twelve initial logs are pinned by `before.SHA256SUMS`. The publication commit adds only this report and [machine-readable results](scout-p0-026g-results.json). The archive records the publication SHA and tree in `commits.json`.

## Per-run evidence

| Measure | 026F | 026G |
| --- | ---: | ---: |
| Scenarios passed / failed / skipped | 15 / 13 / 0 | 28 / 0 / 0 |
| Node results passed / failed | 30 / 26 | 56 / 0 |
| Mocked discovery searches | 24 | 24 |
| Qualification attempts | 32 | 24 |
| Website reads including replay | 47 | 40 |
| Mocked Hunter calls / Bouncer verifications | 15 / 15 | 16 / 16 |
| Admissions / prospects / atomic handoffs | 15 / 15 / 15 | 16 / 16 / 16 |
| Legitimate verified handoffs | 9 | 16 |
| Required handoffs absent entirely | 5 | 0 |
| Wrong business promoted in place of an eligible business | 2 | 0 |
| Promotions on unsupported evidence | 4 | 0 |
| Additional ticket claims on protected identities | 2 | 0 |
| Protected attempts / website reads | 7 / 9 | 0 / 0 |
| Protected Hunter calls / Bouncer verifications | 2 / 2 | 0 / 0 |
| Outbound items / unexpected external transport attempts | 0 / 0 | 0 / 0 |

The 16 handoffs span isolated databases that reuse two synthetic names. They do not represent 16 distinct businesses in a single inventory. The separate consecutive-cycle test below verifies net-new inventory in one database. Provider counts describe test doubles. Each eligible success reads the website once for capture and once for verification. That second read verifies the original snapshot.

## Root causes and outcomes

The table gives the complete set of 13 failures. A named business means one verified prospect and an atomic handoff. Each ticket count is the summary due count, store due count and actual new claim count, which agree in every case.

| Scenario | 026F | 026G | Cause and correction |
| --- | --- | --- | --- |
| batch-sunday | Five attempts, scan limit | Maple Works | A weekend office closure vetoed every page. Office hours are neutral, so the first eligible listing passes in one attempt. |
| batch-alias | Five protected reads, scan limit | Cedar Works | Different suffix keys let five claimed aliases reach synthetic 503 responses. All five are held before research and the sixth progresses in the same cycle. |
| ticket-alias | 1 | 0 | Old Pkwy and new Parkway produced different collision keys. Both now use the same numbered street suffix. |
| ticket-reverse | 1 | 0 | Old Parkway and new Pkwy bypassed the same check in reverse. Legacy long-form digest lookups also retain historical exclusions. |
| cycle-alias | Maple Works | Cedar Works | The selected alias bypassed the active ticket. Canonical membership history now holds it before the attempt. |
| cycle-reverse | Maple Works | Cedar Works | The opposite spelling also bypassed the ticket. The same locked eligibility path now skips the alias. |
| office-sunday | Held | Maple Works | A broad closure test confused an office schedule with permanent cessation. The independent operating and buyer claims survive. |
| tours-required | Held | Maple Works | The speaker heuristic interpreted an appointment as a company. Access instructions supply no business evidence. |
| tours-optional | Held | Maple Works | Negation of an appointment requirement vetoed facility evidence. Scope is now the visitor instruction. |
| facility-demolished | Maple Works | Held | A facility noun survived without an active operation. Demolition contradicts the operating claim. |
| facility-future | Maple Works | Held | A future first opening counted as current. A planned site cannot establish current operations. |
| buyer-zero | Maple Works | Held | A trusted kind and topic words masked explicit zero authority. A denial now takes precedence over kind and other statements. |
| only-remote | Maple Works | Held | An exclusivity modifier separated the site from its location. The locality comparison now checks the specified operating city against the assigned premises. |

The remaining 15 cases kept their expected outcomes in both runs.

| Outcome | Independent controls |
| --- | --- |
| Maple Works | batch-open, cycle-distinct, office-open, facility-running, buyer-active, local, only-local |
| Cedar Works | batch-prior, cycle-prior |
| No prospect or handoff | facility-closed, buyer-negated, buyer-absent, remote |
| No new claim | ticket-prior |
| One new claim | ticket-distinct |

## Implementation and safeguards

- [Identity](../../services/scoutIntakeIdentity.js) uses one numbered-street suffix vocabulary for premises keys, street references and unit context. It retains house numbers, direction, buildings, floors, compound suites, city and postal distinctions. Complete name, domain and site collisions retain each Place ID and create holds. A domain alone never transfers completed work.
- [Historical eligibility](../../services/scoutHistoricalEligibility.js) and the [scheduled cycle](../../services/scoutAutonomousCycle.js) read previous long and short address digests for exclusions. Those variants confer no eligibility. Existing membership, due, claim and admission checks consume the same normalization. The transaction locks, immutable receipts, operator reviews, ownership checks, suppression checks, work states and scan limit are unchanged.
- [Claim classification](../../services/scoutQualificationPolarity.js) separates access instructions, projects, past claims, current operations and contradictions. A current operating predicate must describe the physical site. Statements retain their original text. The business speaker, locality, reviewed URL and complete snapshot are checked again during replay and materialization. An unrelated speaker cannot donate a clause to the reviewed operator.
- [Evidence extraction](../../services/scoutFacilityBuyerEvidenceCompletion.js) checks denials before minimum length and truncation. [Scoring](../../services/acquisitionFacilityBuyerQualification.js) excludes access policies and noncurrent claims even with a supplied evidence kind. [Governed intake](../../services/scoutQueueIntake.js) uses a current operating statement for the autonomous description. [Admission](../../services/scoutQueueAdmission.js) and both promotion paths require current evidence and a version 5 business binding. Earlier evidence cannot silently acquire this binding. The existing documented facility-operator buyer category remains available, subject to the requirement for two sourced statements and explicit denial checks.

## Repetition and transaction checks

The independent SQL proof joins the verified prospect, company, decision and fenced successful outcome to each handoff using the same PostgreSQL transaction ID. Each successful case had exactly one prospect, one handoff and one simulated lookup and verification. Every rejected case had zero. The original ticket rows stayed unchanged.

In [the persistent two-cycle test](../../test/helpers/scoutInventoryConversion.cjs), two workers competed for each scheduled cycle. One replenished and one observed the claim. After five conflicting IDs, the first cycle committed Cedar Works. A duplicate discovery page was inserted in the fixture. The second cycle committed Ash Works. The cumulative SQL counts were one then two distinct verified prospects, businesses and atomic commits. The cumulative discovery / lookup / verification counts were 1 / 1 / 1 then 1 / 2 / 2. Two fresh processes replayed under the original and successor test authorities. The test compares usage, attempts, holds, queue, admissions, prospects, handoffs and outbound rows to the saved snapshot.

[New street history tests](../../test/scoutStreetHistory.test.cjs) race claims across searches and restart two processes under changed dependencies. Old claims in both spelling directions, a pre-change digest-only attempt and an operator hold produced zero due and zero claims. A single untouched ID with two spellings won once. Distinct suite, direction and business controls remained independently claimable.

## Counting and fixture changes

| Group | Distinct passing Node results | Repeated passes excluded |
| --- | ---: | ---: |
| Published 026F suite | 442 | 138 |
| Independent 026F review, 28 scenarios with a nested result each | 56 | 56 |
| Additional 026G controls | 72 | 0 |
| Total | 570 | 194 |

The final 764 Node results had zero failures, cancellations, skips or todos. The prior 138 repeats are the 16-result subset of the original 76 and second runs of 34, 36 and 52 results. Published test names were compared with the supplied log. The baseline and exploratory runs are separate from final results.

The supplied patch is the only change to the queue test. Its original assertions and diagnostics were retained. The optional loopback patch was unnecessary. The 026C runner separates the new independent group from the original 76. The [026G runner](../../test/helpers/runScout026G.sh) adds two independent runs, [69 claim and identity results](../../test/scoutOperatingClaims.test.cjs) and three database history results. New tests use synthetic HTML and database records. Existing controls, production uniqueness and thresholds were preserved.

The exploratory pre-fix controls passed 21 of 55. One focused run failed to separate an operating claim and a weekend restriction. The new test was refined to expect only the original operating clause as the description. A later focused run exposed two inline-emphasis whitespace regressions. Both were corrected. The last focused run passed 239 of 239. Development logs and the initial exploratory file are in the ZIP.

## Reproduction

Use an isolated Linux x86-64 checkout as an unprivileged user, without production configuration or credentials. The observed versions were Node 24.22.3, npm 11.19.1 and PostgreSQL 18.7. Repository download and package installation need network access. The test preload denies external transports. The database owner creates the disposable schema, seeds fixtures and inspects results. The [restricted setup](../../test/helpers/scoutOrdinaryIntake.cjs) creates `pulseforge_runtime` with LOGIN, NOSUPERUSER, NOCREATEDB and NOCREATEROLE. It revokes public schema creation, grants schema usage and sequence usage and select, then applies the matching [runtime table grants](../../scripts/database/runtime-grants.json). The fixture checks DDL denial with SQLSTATE 42501 and retains the partial unique index `acquisition_outbound_one_program` for non-revoked programs. The independent and new integration cases run through this restricted role. Older standalone tests retain their own local harnesses.

From the extracted archive, run `python3 -B verify026g.py` to recompute outcomes from the logs or `./reproduce.sh` to execute the commands below in a fresh checkout. The grouped runs were executed concurrently on separate disposable databases here. The script runs the same groups serially. With dependencies installed and SCOUT_PG set, `bash test/helpers/runScout026G.sh all` runs just the corrected suite.

```bash
set -euo pipefail
evidence=$PWD
echo '6994ab6cc1950b71e77e51095a91d33884b32ccfe6f656b5bd9a38404b6813f5  SCOUT-P0-026F-independent-review.zip' | sha256sum -c -
echo '23e23bd55dba2fdb06901d191949e37233738c862fd8774820e4f708aecf5410  independent-review.patch' | sha256sum -c -
sha256sum -c SHA256SUMS
sha256sum -c before.SHA256SUMS
(cd review && sha256sum -c SHA256SUMS)
python3 -B verify026g.py
work=$(mktemp -d)
git clone --branch review/scout-p0-026g-0701844b https://github.com/pulseforgeatmns-ops/pulseforge-leadgen.git "$work/repo"
cd "$work/repo"
base=0701844b785b49fbca25f5bca7f6647944d69f49
red=c474f9a83db385e8b90bbae0cf39a4bdab5215a5
impl=d13ff5248236d5b797a91c8d72aa4b03041c27d5
queue=test/scoutReplenishmentReliabilityQueuePostgres.test.js
git switch --detach "$base"
test "$(git hash-object "$queue")" = 5709da6b33b47c9545d39484a1e746bd436834b9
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
  bash test/helpers/runScout026F.sh supplemental > "$1/026f-extra.tap" 2>&1
  for i in 1 2; do
    bash test/helpers/runScout026F.sh independent > "$1/026f-after-$i.tap" 2>&1
    bash test/helpers/runScout026D.sh independent > "$1/026d-independent-$i.tap" 2>&1
    bash test/helpers/runScout026E.sh independent > "$1/026e-after-$i.tap" 2>&1
  done
}
published "$out"
PYTHONPATH="$evidence" python3 -c 'import sys; from published import published,Path; print(published(Path(sys.argv[1]))["distinct"])' "$out"
git apply --check "$evidence/independent-review.patch"
git apply --index "$evidence/independent-review.patch"
test "$(git hash-object "$queue")" = 41118a06cadf22cd21c2bd719399fce0bc0654d0
test "$(git write-tree)" = "$(git rev-parse "$red^{tree}")"
git diff --exit-code "$base" -- services scripts
for i in 1 2; do
  log="$out/026g-before-$i.tap"
  status=0
  node --require ./test/helpers/denyExternalProviders.cjs --test --test-reporter=tap \
    --test-name-pattern='Independent 026F' "$queue" > "$log" 2>&1 || status=$?
  test "$status" -eq 1
  test "$(grep -c '^not ok [0-9]* - Independent 026F ' "$log")" -eq 13
  test "$(grep -c '^ok [0-9]* - Independent 026F ' "$log")" -eq 15
  grep -q '^# skipped 0$' "$log"
done
git switch --detach "$red"
git switch --detach "$impl"
git diff --exit-code "$red" HEAD -- "$queue"
published "$out/final"
bash test/helpers/runScout026G.sh supplemental > "$out/final/026g-extra.tap" 2>&1
for i in 1 2; do
  bash test/helpers/runScout026G.sh independent > "$out/final/026g-after-$i.tap" 2>&1
done
grep -HE '^# (tests|pass|fail|cancelled|skipped|todo) ' "$out"/final/*.tap
cp -r "$evidence/review" "$work/review"
PYTHONPATH="$evidence" python3 -c 'import sys; from verify026g import calculate,Path; print(calculate(Path(sys.argv[1]))["distinctFinalNodeResults"])' "$out"
```

## Limitations and containment

The independent tests establish synthetic behavior. Missing historical captures remain unresolved. These figures cannot estimate live yield or identify the cause of an undocumented production rejection. Interpretation is rule-based and English-language. Unusual wording, ambiguous locations and unknown address spellings can still need review. Historical exclusion depends on retained identity data or usable digests. Production-scale costs and lock contention were not measured.

No production system was accessed or changed. There was no merge, deployment, reactivation, live provider request, outbound operation, targeting expansion or increase in financial, provider or scan ceilings. The reported revocation of `outbound_0b8d80ce7487fc0e2a1bdbbf`, historical receipts, holds and reported $0.2405 in reservations were left untouched. No production balance or status was queried.
