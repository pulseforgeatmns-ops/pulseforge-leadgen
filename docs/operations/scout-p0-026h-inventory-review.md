# SCOUT-P0-026H · Inventory qualification and premises identity

Both corrected runs delivered **19 of 19 expected verified internal handoffs to the right business**, with eight other scheduled cases withheld. The unchanged 026G implementation delivered ten correctly. The nine recovered outcomes consist of six previously missed handoffs and three replacements of protected Maple Works with eligible Cedar Works. The correction also prevented five unsupported promotions and three unauthorized ticket claims.

These are synthetic tests. Each independent scenario uses a separate disposable database. Repeated names count as fixture outcomes. The persistent two-day experiment below measures distinct inventory growth in one database.

## Review chain

| Artifact | Verified identifier |
|---|---|
| Isolated branch | `review/scout-p0-026h-bd4b3018` |
| Published 026G | `bd4b301859c7c44e6eec6a85408a4cbccc70fa82` |
| Supplied tests alone | `025f34f1cf03d201efcb8a1bde4e510485ccd210` |
| Tested implementation | `0b0bb88b8e5d0bd143b7a17172bb29e52852711f` |
| 026F comparison | `0701844b785b49fbca25f5bca7f6647944d69f49` |
| Input archive SHA-256 | `199add0f5d184da55fb43fe09e3f5fd2c8884501cb8f3a0e047b1188648d231c` |
| Independent patch SHA-256 | `769df6499d1ae1fa9ba0808ed9ecf4f9510bb4ebbd731a57aed2dfa6e3bafcc5` |
| Original queue Git blob | `41118a06cadf22cd21c2bd719399fce0bc0654d0` |
| Test-only and final queue Git blob | `49d4f283ab2eeece1b7b7df9972c000bec5ce03f` |

All seven input file checksums verified. I ran the published groups at the exact base, then applied the independent patch unchanged. The two 026G runs and the 026F comparison preceded implementation work. The 16 local baseline log hashes are in `before.SHA256SUMS`. The publication commit adds only this report and [machine-readable results](scout-p0-026h-results.json). The archive's `commits.json` identifies the publication SHA and tree.

## Per-run reconciliation

| Measured outcome | 026F, once | 026G, each of two | 026H, each of two |
|---|---:|---:|---:|
| Scenarios passed / failed | 16 / 16 | 15 / 17 | 32 / 0 |
| Scheduled cycles / direct ticket cases | 27 / 5 | 27 / 5 | 27 / 5 |
| Qualification attempts | 35 | 35 | 27 |
| Admissions, verified prospects and atomic handoffs, each | 19 | 18 | 19 |
| Correct Maple Works / Cedar Works | 9 / 2 | 8 / 2 | 13 / 6 |
| Correct handoffs | 11 | 10 | 19 |
| Missed entirely / sent to protected identity | 5 / 3 | 6 / 3 | 0 / 0 |
| Unsupported promotions / correctly withheld | 5 / 3 | 5 / 3 | 0 / 8 |
| Protected attempts / protected site reads | 8 / 11 | 8 / 11 | 0 / 0 |
| Protected Hunter / Bouncer operations | 3 / 3 | 3 / 3 | 0 / 0 |
| All synthetic searches / site reads including replay | 27 / 54 | 27 / 53 | 27 / 46 |
| All synthetic Hunter / Bouncer operations | 19 / 19 | 18 / 18 | 19 / 19 |
| Legitimate new tickets / unauthorized extra tickets | 1 / 3 | 1 / 3 | 1 / 0 |
| External transport attempts / outbound items | 0 / 0 | 0 / 0 | 0 / 0 |

The verifier reads individual TAP results, the unchanged expectation map, ticket diagnostics, company arrays, URLs, counts and joined SQL proofs. It compares both reproduced baselines and the 026F comparison to the supplied diagnostics, sorting only evidence statement order. The two corrected runs must agree case by case. The decision table below and the JSON use the same per-case diagnostics. Each successful case has one original read and one required snapshot replay. Each withheld case has one read. Both contact operations are synthetic. A valid transaction alone cannot establish that the recipient was eligible.

**Bold entries** show assertion failures. Ticket entries show additional claims. In the supplied `ticket-south` control the *prior* claim is South, the new `maple-test` record is North. Their directions are distinct. The original work remains unchanged in all five ticket cases and the summary and snapshot due counts match the actual new claims.

| Scenario | Expected | 026F | 026G | 026H, both runs |
|---|---|---|---|---|
| `batch-plain` | Maple Works | Maple Works | Maple Works | Maple Works |
| `batch-currently` | Maple Works | **scan limit** | **scan limit** | Maple Works |
| `batch-matched` | Cedar Works | Cedar Works | Cedar Works | Cedar Works |
| `batch-direction` | Cedar Works | **scan limit** | **scan limit** | Cedar Works |
| `ticket-matched` | 0 claims | 0 claims | 0 claims | 0 claims |
| `ticket-direction` | 0 claims | **1 × `maple-test`** | **1 × `maple-test`** | 0 claims |
| `ticket-reversed` | 0 claims | **1 × `maple-test`** | **1 × `maple-test`** | 0 claims |
| `ticket-units` | 0 claims | **1 × `maple-test`** | **1 × `maple-test`** | 0 claims |
| `ticket-south` | 1 × `maple-test` | 1 × `maple-test` | 1 × `maple-test` | 1 × `maple-test` |
| `cycle-matched` | Cedar Works | Cedar Works | Cedar Works | Cedar Works |
| `cycle-direction` | Cedar Works | **Maple Works** | **Maple Works** | Cedar Works |
| `cycle-reversed` | Cedar Works | **Maple Works** | **Maple Works** | Cedar Works |
| `cycle-units` | Cedar Works | **Maple Works** | **Maple Works** | Cedar Works |
| `cycle-south` | Maple Works | Maple Works | Maple Works | Maple Works |
| `operator` | Maple Works | Maple Works | Maple Works | Maple Works |
| `operator-currently` | Maple Works | **withheld** | **withheld** | Maple Works |
| `area-long` | Maple Works | Maple Works | Maple Works | Maple Works |
| `area-short` | Maple Works | **withheld** | **withheld** | Maple Works |
| `production-local` | Maple Works | Maple Works | **withheld** | Maple Works |
| `simulation` | withheld | **Maple Works** | **Maple Works** | withheld |
| `software` | withheld | **Maple Works** | **Maple Works** | withheld |
| `campus-local` | Maple Works | Maple Works | Maple Works | Maple Works |
| `campus-remote` | withheld | **Maple Works** | **Maple Works** | withheld |
| `plant-local` | Maple Works | Maple Works | Maple Works | Maple Works |
| `plant-remote` | withheld | withheld | withheld | withheld |
| `footer-hours` | Maple Works | Maple Works | Maple Works | Maple Works |
| `footer-closed` | withheld | **Maple Works** | **Maple Works** | withheld |
| `body-closed` | withheld | withheld | withheld | withheld |
| `footer-denial` | withheld | **Maple Works** | **Maple Works** | withheld |
| `body-denial` | withheld | withheld | withheld | withheld |
| `visits-allowed` | Maple Works | Maple Works | Maple Works | Maple Works |
| `visits-prohibited` | Maple Works | **withheld** | **withheld** | Maple Works |

## Why the 17 cases failed

| Case or cases | Failure on 026G | Correction |
|---|---|---|
| `ticket-direction`, `cycle-direction` | The old active claim used N, the fresh listing used North. Literal spelling split the identity, permitting an extra claim or a protected Maple promotion. | Parse the prefix in relation to the number and street. Hold the conflicting Place IDs and leave the old work intact. The scheduled cycle reaches Cedar. |
| `ticket-reversed`, `cycle-reversed` | The old claim used North and the new listing used N. The same mismatch worked in reverse. | Both inputs use the same parser. Read historical spellings for exclusion even when only supported digests remain. |
| `ticket-units`, `cycle-units` | Suite 7-A preceding Building 2 produced a different key from the same typed fields in the reverse order. | Compare typed fields independently, preserving their labels and complete identifiers. Unknown or competing components cannot authorize work. |
| `batch-direction` | The five existing claims no longer matched. Five synthetic 503 responses consumed the full attempt allowance before the sixth listing. | All five get identity holds before accounting or research. Cedar is the only attempt, with one verified handoff in the same cycle. |
| `operator-currently`, `batch-currently` | The page parser treated “We currently” as a new actor. The batch rejected the first five legitimate listings and hit the scan limit. | Identify the subject of the finite predicate separately from its modifiers. The first Maple listing now succeeds in one attempt in both cases. |
| `area-short` | Sentence splitting at the periods in “sq. ft.” separated the operator from its facility. | Preserve measurement abbreviations and inline text while retaining original excerpts and snapshot hashes. |
| `production-local` | The 026G current-operation check missed a first-person manufacturing verb with a product and an explicit local facility. | Accept direct current production tied to the speaker's physical site and approved locality. The buyer statement and premises binding remain required. |
| `simulation` | A participle describing what was simulated counted as a physical operation. | Require the predicate and physical object to describe the identified operator. |
| `software` | The software supplier inherited the activity of its customers. | Resolve the main actor and predicate before interpreting embedded activity. Customer, advisory and service descriptions cannot supply an operation. |
| `campus-remote` | The address card said Manchester. A named Nashua campus following “at our” escaped the direct city check. | Check named campuses and facilities as well as explicit location clauses. A conflicting site vetoes the page. |
| `footer-closed` | Boilerplate removal discarded visible permanent closure. | Inspect visible, attributable contradictions before removing secondary content. Ordinary hours remain neutral. |
| `footer-denial` | Removing the footer also discarded explicit lack of purchasing authority. | Apply the same negative check to purchasing statements. Exclude footer text from affirmative evidence. |
| `visits-prohibited` | Denial of public tours was treated as denial of operations. | Scope visitor policies to access. Both tour cases retain exactly the operating and buyer statements from the plain control. |

### 026F comparison

Only `production-local` changed pass status from 026F to 026G. With the same test file, “We manufacture precision tooling at our manufacturing facility in Manchester.” plus “Our facilities director manages janitorial contracts.” succeeded on 026F. The 026G current-operation gate returned `scout_queue_insufficient_verified`. The other 16 failures were already present on 026F. Its 19 gross handoffs included eight wrong recipients or unsupported outcomes. Only 11 were eligible. The comparison used a separate 026F source tree and the identical patched test, without backporting any implementation.

## How the protections work

- **Identity.** `services/scoutPremises.js` parses number, optional directional prefix and suffix, street name and type, building, floor, typed occupancy, municipality, state, ZIP5 and extension. Only valid directional positions normalize. North Street and N Street remain distinct names. Typed order is canonical. Multiple competing qualifiers or incomplete addresses cannot prove equivalence. ZIP5 supports collision detection. Two incompatible known extensions cannot authorize reuse.
- **History.** `scoutDiscoveryProtection` and `scoutHistoricalEligibility` use the canonical business, domain and site along with stable provider references. Earlier supported compound business digests and separate field digests are checked using bounded variants of direction, street type, postal form and up to six typed orders. This lookup can hold work and cannot merge identities. Incomplete historical sites with matching name and domain remain unresolved. Raw memberships, old work and receipts are retained.
- **Scheduling.** Ticket summaries, snapshots and transactional claims use the same exclusions. The existing tenant lock and per-key checks protect selection and reservation. The scheduler checks eligibility before consuming candidate capacity and rechecks history at intake. An active claim, operator hold, attempt, prior decision, suppression or ownership cannot become a fresh authorization merely through rediscovery. Untouched eligible discovery can still proceed. Existing limits and targeting are unchanged.
- **Evidence.** `scoutIntakeIdentity` and `scoutQualificationPolarity` separate visibility, premises, attribution, clause structure, time, operating object and contradictions. The shared assessment feeds extraction, preparation, replay, materialization and current admission checks. The original full-page SHA-256, source, timestamp, observation and evidence integrity checks still apply. The v6 business binding ties evidence to the queue row, business, domain and location. Both ordinary and autonomous promotion paths check the binding and substantive evidence. Earlier unbound evidence stays held. This change grants no automatic retries.

## Independent controls and replay

The new [structural checks](../../test/scoutStructuralEvidence.test.cjs) combine modifier placement, tense, products, service suppliers, embedded activity, inline emphasis, area formatting, visitor access, current versus planned activity, named sites and conflict placement in body, footer and aside. Positive cases replay original bytes. Mutation controls change the bytes, and separate contradiction controls update the expected hash as well, so rejection must also occur on substance. Address controls vary direction in both positions, typed order, unit kind, compound ID, locality, postal extension, missing fields and materially different premises.

The [history test](../../test/scoutComponentHistory.test.cjs) exposes six disputed listings under a successor fingerprint. These exercise two existing active claims, two older digest formats, an operator review and an incomplete reviewed site. Summary due, snapshot due and competing claims are all zero. Two fresh worker processes report zero again. The original work, memberships, operator records and receipts compare unchanged. Overlapping searches for untouched work get exactly one claim. A separate unit, direction and company sharing a domain remain independently eligible. Additional cases retain uncertain provider work, including an incomplete earlier site.

The prior [persistent database exercise](../../test/helpers/scoutInventoryConversion.cjs) races two workers on each of two scheduled days. One wins each day. Day one produces Cedar Works after five identity holds. A copied discovery receipt precedes day two, which progresses Ash Works. Cumulative distinct prospects, businesses, handoffs and transactions are one then two. The SQL proof joins the verified prospect, company, decision, matching fenced success outcome and handoff on their inserting transaction IDs. Synthetic search, Hunter and Bouncer counts are respectively `[1,1,1]` then `[1,2,2]`. Two fresh processes replay the batch and two more replay it under a successor authority. The saved usage, attempts, admissions, holds, queue, prospects, handoffs and empty outbound set remain unchanged. An overlapping search with changed dependencies can claim only the separate unit. No duplicate operations, prospects or handoffs were observed.

## Test accounting

| Group | Distinct passing Node results | Additional passing executions |
|---|---:|---:|
| Existing 18 published groups | 570 | 194 |
| New 32 independent scenarios, each with a nested test | 64 | 64 |
| New structural and component history checks | 99 | 0 |
| **Corrected implementation** | **733** | **258** |

The final run set includes 991 successful Node executions and zero failures, skips, cancellations or todos. The original groups ran separately at baseline and again on the corrected implementation. Each set produced 764 passes including the repeated 16-result subset and the second executions of 34, 36, 52 and 56 results. The verifier compares names as well as counts. The previous 28-scenario cohort retained 16 legitimate verified atomic handoffs per run. On the test-only commit each new 32-scenario run counted 30 passing and 34 failing Node results because each scenario contains a nested result. The corrected runs each count 64 passes. Development, comparison, supplied and baseline logs are excluded from the corrected totals.

## Fixtures and intermediate results

- The supplied patch is the only queue-test change. All original and independent assertions, fixtures, diagnostics and limits remain intact. The optional loopback patch was unused. For comparison only, the identical patched queue test was copied into a separate 026F archive.
- The existing 026C runner excludes the new `Independent 026G` heading when isolating the original 76. The [026H runner](../../test/helpers/runScout026H.sh) runs those new tests separately twice and adds 94 structural results and five database history results. The new synthetic controls use reserved domains, mock transport, a disposable schema and historical records constructed solely for these tests. The existing persistent-cycle scenario is unchanged.
- During development I corrected a string replacement in the new Southwest direction generator so the suffix replacement could not alter a prefix. The database set grew from five disputed entries to six by adding a three-digest historical identity, plus a separate check for incomplete prior provider evidence. I added progressive verbs, an embedded customer subject, named sites, inline emphasis, visible versus hidden notices and a compound office noun to the structural controls. The early synthetic sources are under `development/` in the archive. No reviewed inputs were edited.
- Exploratory logs are under `logs/development/`. Initial additional structural probes passed 29 of 87 and the initial database probe exposed extra claims. Intermediate runs include the still-failing evidence tests after the premises change and a relative-clause parsing failure. A preliminary combined run caught three existing queue workflows rejecting “commercial office facilities.” The parser had stopped at the modifier “office.” It now recognizes the compound physical object while withholding “office software for facilities.” The archive includes that interim run under `pre-compound/` and the incremental development change in `development/compound.patch`. All final suites were run again on the exact tested implementation.

## Environment, scope and limits

Linux x64, Node 24.22.3, npm 11.19.1 and PostgreSQL 18.7 from `@embedded-postgres/linux-x64@18.7.0-beta.19`. The disposable owner creates local schemas and fixtures and inspects the resulting rows. The independent runs, new history integration and scheduled inventory tests use [restrictedRuntime](../../test/helpers/scoutOrdinaryIntake.cjs) for application work. It creates `pulseforge_runtime LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE`, revokes public schema creation, grants schema usage, sequence usage and select, and applies matching DML grants from [runtime-grants.json](../../scripts/database/runtime-grants.json). It requires SQLSTATE 42501 on attempted table creation. The unique index `acquisition_outbound_one_program` covers each tenant where mode differs from revoked. Earlier standalone tests keep their existing local harnesses. The [transport guard](../../test/helpers/denyExternalProviders.cjs) denies external provider access, including non-loopback TCP, TLS, HTTP, fetch, DNS and UDP. Synthetic source, search and contact responses are test doubles.

No production access, change in authority, merge, deployment, live provider usage or outbound activity occurred. The revoked program `outbound_0b8d80ce7487fc0e2a1bdbbf`, historical receipts, holds and reported $0.2405 in reservations were left untouched. Their production state was not queried. Scan, provider and financial ceilings, targeting and suppression policy remain unchanged.

These tests establish behavior for the supplied and supplemental synthetic cases. They do not measure live inventory yield, network reliability or production-scale locking costs. The parser is conservative and scoped to supported English statements and New Hampshire address forms. It uses visible markup, without a browser CSS engine. Unsupported or incomplete sites and ambiguous associations require review. Digest-only history can be matched only against retained identifiers and supported historical representations. Missing historical captures remain unresolved. Earlier evidence without current binding cannot be silently upgraded.

## Reproduction

From the extracted evidence root, use `sha256sum -c SHA256SUMS` and `python3 -B verify026h.py` to check the recorded run offline. To check the Git bundle and reconstruct each tree with a temporary index, run `./verify-git.sh /absolute/path/to/clone` against a clone containing the review branch. To reproduce the database runs, execute `./reproduce.sh` in an unprivileged Linux environment with repository read access and no production configuration. The clone and dependency installation require network access. The test runners preload the transport guard. The commands below use a fresh temporary checkout and run the groups sequentially. The recorded groups ran in parallel on separate disposable instances. Each pair of independent runs was sequential. The script checks the expected failing exit codes before switching to the corrected implementation.

```bash
set -euo pipefail
evidence=$PWD
echo '199add0f5d184da55fb43fe09e3f5fd2c8884501cb8f3a0e047b1188648d231c  SCOUT-P0-026G-independent-review.zip' | sha256sum -c -
echo '769df6499d1ae1fa9ba0808ed9ecf4f9510bb4ebbd731a57aed2dfa6e3bafcc5  independent-review.patch' | sha256sum -c -
sha256sum -c SHA256SUMS
sha256sum -c before.SHA256SUMS
(cd review && sha256sum -c SHA256SUMS)
python3 -B verify026h.py
work=$(mktemp -d)
git clone --branch review/scout-p0-026h-bd4b3018 https://github.com/pulseforgeatmns-ops/pulseforge-leadgen.git "$work/repo"
cd "$work/repo"
base=bd4b301859c7c44e6eec6a85408a4cbccc70fa82
red=025f34f1cf03d201efcb8a1bde4e510485ccd210
impl=0b0bb88b8e5d0bd143b7a17172bb29e52852711f
queue=test/scoutReplenishmentReliabilityQueuePostgres.test.js
git switch --detach "$base"
test "$(git hash-object "$queue")" = 41118a06cadf22cd21c2bd719399fce0bc0654d0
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
  bash test/helpers/runScout026G.sh supplemental > "$1/026g-extra.tap" 2>&1
  for i in 1 2; do
    bash test/helpers/runScout026G.sh independent > "$1/026g-after-$i.tap" 2>&1
    bash test/helpers/runScout026F.sh independent > "$1/026f-after-$i.tap" 2>&1
    bash test/helpers/runScout026D.sh independent > "$1/026d-independent-$i.tap" 2>&1
    bash test/helpers/runScout026E.sh independent > "$1/026e-after-$i.tap" 2>&1
  done
}
published "$out"
PYTHONPATH="$evidence" python3 -c 'import sys; from published import published,Path; print(published(Path(sys.argv[1]))["distinct"])' "$out"
git apply --check "$evidence/independent-review.patch"
git apply --index "$evidence/independent-review.patch"
test "$(git hash-object "$queue")" = 49d4f283ab2eeece1b7b7df9972c000bec5ce03f
test "$(git write-tree)" = "$(git rev-parse "$red^{tree}")"
git diff --exit-code "$base" -- services scripts
for i in 1 2; do
  log="$out/026h-before-$i.tap"
  status=0
  node --require ./test/helpers/denyExternalProviders.cjs --test --test-reporter=tap \
    --test-name-pattern='Independent 026G' "$queue" > "$log" 2>&1 || status=$?
  test "$status" -eq 1
  test "$(grep -c '^not ok [0-9]* - Independent 026G ' "$log")" -eq 17
  test "$(grep -c '^ok [0-9]* - Independent 026G ' "$log")" -eq 15
  grep -q '^# skipped 0$' "$log"
done
mkdir "$work/comparison"
git archive 0701844b785b49fbca25f5bca7f6647944d69f49 | tar -x -C "$work/comparison"
ln -s "$PWD/node_modules" "$work/comparison/node_modules"
cp "$queue" "$work/comparison/$queue"
(
  cd "$work/comparison"
  status=0
  node --require ./test/helpers/denyExternalProviders.cjs --test --test-reporter=tap --test-name-pattern='Independent 026G' "$queue" > "$out/026f-comparison.tap" 2>&1 || status=$?
  test "$status" -eq 1
  test "$(grep -c '^ok [0-9]* - Independent 026G ' "$out/026f-comparison.tap")" -eq 16
)
git switch --detach "$red"
git switch --detach "$impl"
git diff --exit-code "$red" HEAD -- "$queue"
published "$out/final"
bash test/helpers/runScout026H.sh supplemental > "$out/final/026h-extra.tap" 2>&1
for i in 1 2; do
  bash test/helpers/runScout026H.sh independent > "$out/final/026h-after-$i.tap" 2>&1
done
grep -HE '^# (tests|pass|fail|cancelled|skipped|todo) ' "$out"/final/*.tap
cp -r "$evidence/review" "$work/review"
PYTHONPATH="$evidence" python3 -c 'import sys; from verify026h import calculate,Path; print(calculate(Path(sys.argv[1]))["distinctFinalNodeResults"])' "$out"

```
