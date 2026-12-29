# SCOUT-P0-026L • Discovery consistency and purchasing qualification

Both corrected runs passed **33 of 33 scenarios**. Each produced 18 verified prospects for the intended business and 18 transaction-matched internal handoffs, up from 11 correct handoffs on 026K. The corrections recovered five missed prospects and redirected two disputed selections to eligible businesses. They also prevented four unsupported promotions and two unauthorized ticket claims. These are synthetic results.

| Review reference | Git object |
|---|---|
| Published 026K base | `e29af5c419f1cc5e069b4bbfdc7b3fbdd403859c` |
| Unchanged services with isolated probe | `253e9d2ce7eb2cba9d74e9b8ede2195deb122913` |
| Initial correction | `56f7da0e98f82e3f2355764b0cbc8b968a668162` |
| Tested implementation | `32ad88acaaad01dac6f01187373ca543b7c347cc` |
| Review branch | `review/scout-p0-026l-e29af5c4` |

The publication adds this report and [machine-readable results](scout-p0-026l-results.json) to the implementation. The archive records its exact SHA and tree in `commits.json`. Scout [#1072](https://github.com/pulseforgeatmns-ops/pulseforge-leadgen/issues/1072) remains open.

## Independent results per run

Each suite has 27 scheduled cases and six ticket cases. Each case uses a separate disposable database. The unchanged reviewer verifier compared both corrected logs. The reproduction also compared each baseline case with the original diagnostic record, including reasons, operations, ticket winners and proof fields.

| Measure | 026K, each run | 026L, each run |
|---|---:|---:|
| Passed / failed scenarios | 20 / 13 | 33 / 0 |
| Qualification attempts | 35 | 27 |
| Admissions / verified prospects / handoffs | 17 / 17 / 17 | 18 / 18 / 18 |
| Correct verified atomic handoffs | 11 | 18 |
| Correct Maple Works / Cedar Works | 8 / 3 | 13 / 5 |
| Correct scheduled holds | 5 | 9 |
| Unsupported / disputed promotions | 4 / 2 | 0 / 0 |
| Missing expected handoffs | 5 | 0 |
| Legitimate / unauthorized additional claims | 2 / 2 | 2 / 0 |
| Protected attempts / website reads / contact operations | 2 / 4 / 4 | 0 / 0 / 0 |
| Exhausted six-listing batches | 2 | 0 |
| Synthetic searches / website reads | 27 / 52 | 27 / 45 |
| Synthetic Hunter / Bouncer operations | 17 / 17 | 18 / 18 |
| External transport attempts / outbound items | 0 / 0 | 0 / 0 |

All four six-listing batches completed in one attempt each. In `batch-host` five protected aliases were skipped before research and Cedar Works qualified in slot six. In the active, passive and named local batches the first listing, Maple Works, qualified. Each successful case had one capture, one replay and one operation per contact provider. Each of the nine withheld cases had one capture and no contact operations. No scheduled case produced extra attempts, provider operations, prospects or handoffs. Scan, provider and financial limits were unchanged.

## All 33 scenarios

Bold outcomes differ from the expectation. A business name means a verified atomic handoff. A hold has no handoff. Ticket counts measure additional claims above the existing claim. Both runs in each paired column agreed. The separate 026J comparison at `b153dca0658a729686cddb20197760720f3de253` reproduced the archived 18 passes and 15 failures with 35 attempts.


| Case | Expected | 026J | 026K × 2 | 026L × 2 |
|---|---|---|---|---|
| `ticket-host` | 0 claims | **1 × `maple-test`** | 0 claims | 0 claims |
| `ticket-otherunit` | 1 claim | 1 × `maple-test` | 1 × `maple-test` | 1 × `maple-test` |
| `ticket-pagesame` | 1 claim | 1 × `maple-test` | 1 × `maple-test` | 1 × `maple-test` |
| `ticket-pagehost` | 0 claims | **1 × `maple-test`** | **1 × `maple-test`** | 0 claims |
| `ticket-pagesuite` | 0 claims | **1 × `maple-test`** | **1 × `maple-test`** | 0 claims |
| `ticket-memberhost` | 0 claims | 0 claims | 0 claims | 0 claims |
| `cycle-host` | Cedar Works | **Maple Works** | Cedar Works | Cedar Works |
| `cycle-otherunit` | Maple Works | Maple Works | Maple Works | Maple Works |
| `cycle-pagesame` | Maple Works | Maple Works | Maple Works | Maple Works |
| `cycle-pagehost` | Cedar Works | **Maple Works** | **Maple Works** | Cedar Works |
| `cycle-pagesuite` | Cedar Works | **Maple Works** | **Maple Works** | Cedar Works |
| `cycle-memberhost` | Cedar Works | Cedar Works | Cedar Works | Cedar Works |
| `batch-host` | Cedar Works | **scan limit** | Cedar Works | Cedar Works |
| `batch-active` | Maple Works | Maple Works | Maple Works | Maple Works |
| `batch-passive` | Maple Works | **scan limit** | **scan limit** | Maple Works |
| `batch-named` | Maple Works | Maple Works | **scan limit** | Maple Works |
| `employees` | held | **Maple Works** | **Maple Works** | held |
| `division` | held | **Maple Works** | **Maple Works** | held |
| `titleonly` | held | held | held | held |
| `contract` | Maple Works | Maple Works | Maple Works | Maple Works |
| `purchase` | Maple Works | Maple Works | Maple Works | Maple Works |
| `possessive-own` | Maple Works | Maple Works | Maple Works | Maple Works |
| `possessive-other` | held | **Maple Works** | **Maple Works** | held |
| `curly-own` | Maple Works | Maple Works | Maple Works | Maple Works |
| `curly-other` | held | **Maple Works** | **Maple Works** | held |
| `active-here` | Maple Works | Maple Works | Maple Works | Maple Works |
| `active-away` | held | held | held | held |
| `passive-here` | Maple Works | **held** | **held** | Maple Works |
| `passive-away` | held | held | held | held |
| `named-here` | Maple Works | Maple Works | **held** | Maple Works |
| `named-away` | held | **Maple Works** | held | held |
| `named-passive-here` | Maple Works | Maple Works | **held** | Maple Works |
| `named-passive-away` | held | **Maple Works** | held | held |

## Why 13 cases failed

### Four inconsistent discovery decisions

A saved page and a membership could describe different domains or suites under the same provider identity. The building index deliberately separates domains and distinct suites for unrelated listings. Only memberships received the additional stable-key comparison. A conflicting page therefore allowed one extra claim in each of `ticket-pagehost` and `ticket-pagesuite`. The two corresponding scheduled cases read the disputed website, verified a contact and handed off the wrong company.

[Discovery history](../../services/scoutDiscoveryProtection.js) now checks complete observations from both sources by Place ID digest and canonical ticket key. A mismatch of linked keys, normalized business, host or premises withholds work. A ZIP5 observation cannot erase a known extension. Earlier digest-only page references can still be compared by Place ID. A key without a linked Place ID cannot grant permission. This check never merges identities, alters receipts or marks work complete. An unchanged page with no attempt remains eligible. A distinct provider ID at an independently different suite remains separate. The existing cross-ID comparison still holds aliases, ambiguous precision and pending reviews.

Ticket counts, snapshots and claims use the same exclusions. [Scheduled selection](../../services/scoutAutonomousCycle.js) retains separate cross-ID receipts. [Locked intake](../../services/scoutUnfinishedIntake.js) preserves prior disposition reasons and checks same-ID disputes before attempting work. The scheduler rechecks under the discovery advisory lock before source capture, replay, admission, contact reservations and final promotion reconciliation. Transactions release the lock before network I/O. An observation arriving during a call can stop the next stage. It cannot reverse the call already in progress.

### Five missed local decisions

The location parser consumed the start of a passive predicate as part of the town. This rejected `passive-here` and exhausted `batch-passive`. The beneficiary comparison also tried to match a business plus its geographic complement as a single name. This withheld `named-here`, `named-passive-here` and all five attempts in `batch-named`.

[Premises validation](../../services/scoutPremises.js) now checks the named party and its location separately against the established business and site. It recognizes a following passive predicate and coordinated operating clauses. A matching town cannot supply missing physical premises. The original checks still reject contradictory branches, addresses, suites, states and postal components. Active and passive evidence must identify the same supported buyer.

### Four unsupported decisions

In `employees` and `division`, a form of “have” combined with a service keyword was treated as authority. In `possessive-other` and `curly-other`, an apostrophe following a name ending in s evaded the beneficiary check.

[Purchasing attribution](../../services/scoutQualificationPolarity.js) now evaluates what the identified actor controls. Contracts, selecting vendors, buying a service or explicit decision responsibility can establish authority. Staff counts, department descriptions, titles and service offerings alone cannot. Straight and typographic possessives are checked with and without a following s. Supplying services to an internal buyer is distinct from making purchases on behalf of an outside beneficiary. Extraction, packet preparation, replay and [admission](../../services/scoutQueueAdmission.js) use the shared assessment. Promotion requires current business binding v10. Earlier proofs do not acquire the new binding automatically. Whole-source snapshot verification, the separately sealed manager supplement, suppression and target criteria are unchanged.

## Verification and counting

| Node result group | Distinct passes | Repeated passes |
|---|---:|---:|
| Published 026K suite, 30 groups | 1,266 | 434 |
| [Purchasing and locality](../../test/scoutPurchasingScope.test.cjs) | 168 | 0 |
| [Discovery and concurrent claims](../../test/scoutPageIdentity.test.cjs) | 4 | 0 |
| [Late observations](../../test/fixtures/scout026L/reconciliation.patch), six parents and six nested checks | 12 | 0 |
| Independent suite, 33 parents and 33 nested checks | 66 | 66 |
| Total | **1,516** | **500** |

The complete corrected suite recorded **2,016 passes** with zero failures, skips, cancellations or todos. The original groups passed unchanged before and after. Their 1,700 executions include a repeated 16-result subset of the original 76 and second runs of 34, 36, 52, 56, 64, 56, 62 and 58 results. Each independent baseline recorded 40 passing and 26 failing Node results. Each corrected run recorded 66 passing Node results. The two baseline runs, earlier comparison and development checks are excluded from the final count.

### Persistent cycles and changed history

The [persistent conversion regression](../../test/helpers/scoutInventoryConversion.cjs) races two scheduled workers on each of two days using a single disposable database. One worker replenishes and the other reports an existing claim. The test duplicates the saved page between cycles. The cumulative SQL proof in `logs/final/026d-existing.tap` joins each handoff to the verified prospect, business, decision and fenced successful outcome by PostgreSQL transaction ID (`xmin`).

| New business | Verified prospects | Businesses | Handoffs | Matched commits | Discovery / Hunter / Bouncer |
|---|---:|---:|---:|---:|---:|
| Day 1 • Cedar Works | 1 | 1 | 1 | 1 | 1 / 1 / 1 |
| Day 2 • Ash Works | 2 | 2 | 2 | 2 | 1 / 2 / 2 |

Fresh worker processes replay the history, then repeat with a synthetic successor authority. Usage, attempts, holds, admissions, queue, prospects, handoffs and outbound rows remain unchanged. Changing the fingerprint and dependency does not revive protected work.

The new 14-listing race preserved every saved page. Ten disputes were withheld by the history check, exclusion list and locked intake. The summary and snapshot each reported four due. Competing workers claimed exactly those four once. Two restarted processes each saw zero due and zero claims. The late-change tests injected a new page while lookup or verification was in progress. Both consistent controls completed once. Both domain and suite conflicts during lookup stopped verification. Both conflicts during verification stopped promotion. All four conflicts recorded `scout_queue_autonomous_discovery_identity`. These deliberate in-flight cases are separate from the independent cases with conflicts already present at selection.

### Intermediate results and fixture changes

| Development TAP file | Passed / failed | Observation |
|---|---:|---|
| structural-before | 69 / 37 | New local, attribution and authority checks on unchanged services |
| pages-before | 1 / 3 | Eight excess claims, two failed assertions and their parent |
| late-before | 4 / 8 | All four conflicting changes still reached handoff |
| pages-first | 12 / 0 | Page, host and suite tests after stable-ID reconciliation |
| late-first | 12 / 0 | Six late-change cases including two positive controls |
| buyer-first | 780 / 0 | Initial purchasing changes and earlier evidence checks |
| expanded | 145 / 3 | Three staffing excerpts still surfaced from extraction despite blocked admission |
| expanded-repeat | 821 / 1 | Filtering discarded relevant operating context in an existing deferred-research case |
| context | 822 / 0 | Preserved operating context while withholding unsupported purchasing authority |
| initial/ | 1,996 / 0 | First full run on `56f7da0e`, including 1,496 distinct results and both verified independent runs |
| verbs-before | 157 / 11 | Extended the purchasing fixture by ten pairs on the initial correction |
| verbs-after | 842 / 0 | Final focused run including all 20 new checks |

The initial correction still used a smaller verb list to recognize possessives. Six external-owner examples reached preparation and two more were wrongly classified as purchases. Three legitimate controls were withheld, one with the quantifier “all” and two because the excerpt filter missed a cleaning purchase or vendor choice without the word “contract”. The final correction checks the object of the parsed decision in either voice. [Extraction](../../services/scoutFacilityBuyerEvidenceCompletion.js) retains a cleaning decision with a scoped site and affirmative purchaser finding. A keyword alone supplies no authority. All acceptance groups ran again on the final commit.

No supplied assertion, original test or independent patch changed. The new purchasing fixture grew from 106 to 168 results. Additions comprised 36 active and passive site cases, five direct extraction checks, one binding-version check and 20 paired possessive examples. The six late-change cases use a separate copy of the original queue fixture. The ZIP includes the early test sources, development logs and five successive development patches. Git's general whitespace check flags one mandatory single-space unified-diff context line in each stored patch (lines 5 and 11 respectively). Both patched blobs are checked separately. Every other changed file passes the whitespace check.

## Environment and limits

* The supplied ZIP SHA-256 is `cfb4dc6487ef646313455cda186fd107e82d2c71fbba2be9bbbdebd835ac5f85`. All nine internal checksums and the original offline verifier passed. The published suite and both independent baselines ran before service edits. The [original queue test](../../test/scoutReplenishmentReliabilityQueuePostgres.test.js) stayed at blob `5c151eb513504f077186102a35442812dea20573`. The [unaltered reviewer patch](../../test/fixtures/scout026L/independent-review.patch) produced `a2b7b6c3a416567354fbe93e9d024d0c39b02ae5` on a private copy. The loopback-only patch was unnecessary.
* Linux x64, Git 2.56.1, Node 24.22.3, npm 11.19.1, Python 3.12.14 and PostgreSQL 18.7. The reviewer used Node 24.24.0. Both local baselines matched the archived case data. A local owner creates the disposable schema and inspects results. The [restricted runtime setup](../../test/helpers/scoutOrdinaryIntake.cjs) creates `pulseforge_runtime` with LOGIN, NOSUPERUSER, NOCREATEDB and NOCREATEROLE. It revokes public schema creation, grants schema usage, sequence usage and select, and applies [repository table permissions](../../scripts/database/runtime-grants.json). Runtime CREATE TABLE must fail with SQLSTATE 42501. The unique index `acquisition_outbound_one_program` still covers tenant IDs where mode differs from revoked.
* The [transport guard](../../test/helpers/denyExternalProviders.cjs) denies external transports and fails a test process on attempted access. All business and provider data are synthetic. No production access, merge, deployment, reactivation, live provider operations, outbound items, sending, targeting change or increased ceiling occurred. Revocation, historical receipts, holds, suppression and the reported $0.2405 reservation balance were left untouched. Production state was never queried.
* These results do not establish live yield, production-scale performance or the cause of losses without historical captures. Missing postal or suite details cannot be reconstructed from a digest. Ambiguous identities, unsupported language and evidence lacking current binding still require review. This branch authorizes no execution.

## Reproduction

Run `./reproduce.sh` from the extracted evidence directory as an unprivileged Linux user without credentials for the application or production configuration. Repository and package access are needed for setup. The [test runner](../../test/helpers/runScout026L.sh) supports `all`, `published`, `supplemental`, `reconciliation` and `independent`. The recorded run used separate clusters with groups in parallel. These commands run the groups serially.

```bash
set -euo pipefail
evidence=$PWD
echo 'cfb4dc6487ef646313455cda186fd107e82d2c71fbba2be9bbbdebd835ac5f85  SCOUT-P0-026K-independent-review.zip' | sha256sum -c -
echo '1bd452e95509604d4cc0837415946bd764722564ba0f2b54044995ae97d7dc56  independent-review.patch' | sha256sum -c -
sha256sum -c SHA256SUMS
sha256sum -c before.SHA256SUMS
(cd review && sha256sum -c SHA256SUMS)
python3 -B review/verify.py
python3 -B verify026l.py
work=$(mktemp -d)
git clone --branch review/scout-p0-026l-e29af5c4 https://github.com/pulseforgeatmns-ops/pulseforge-leadgen.git "$work/repo"
cd "$work/repo"
base=e29af5c419f1cc5e069b4bbfdc7b3fbdd403859c
red=253e9d2ce7eb2cba9d74e9b8ede2195deb122913
impl=32ad88acaaad01dac6f01187373ca543b7c347cc
queue=test/scoutReplenishmentReliabilityQueuePostgres.test.js
git switch --detach "$base"
test "$(git rev-parse HEAD)" = "$base"
test ! -e .env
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
published() {
  bash test/helpers/runScout026D.sh existing > "$1/026d-existing.tap" 2>&1
  bash test/helpers/runScout026D.sh supplemental > "$1/026d-extra.tap" 2>&1
  bash test/helpers/runScout026E.sh supplemental > "$1/026e-extra.tap" 2>&1
  bash test/helpers/runScout026F.sh supplemental > "$1/026f-extra.tap" 2>&1
  bash test/helpers/runScout026G.sh supplemental > "$1/026g-extra.tap" 2>&1
  bash test/helpers/runScout026H.sh supplemental > "$1/026h-extra.tap" 2>&1
  bash test/helpers/runScout026I.sh supplemental > "$1/026i-extra.tap" 2>&1
  bash test/helpers/runScout026J.sh supplemental > "$1/026j-extra.tap" 2>&1
  bash test/helpers/runScout026K.sh supplemental > "$1/026k-extra.tap" 2>&1
  for i in 1 2; do
    bash test/helpers/runScout026D.sh independent > "$1/026d-independent-$i.tap" 2>&1
    for code in E F G H I J K; do
      bash test/helpers/runScout026"$code".sh independent > "$1/026${code,,}-after-$i.tap" 2>&1
    done
  done
}
published "$out"
PYTHONPATH="$evidence" python3 -B -c 'import sys;from verify026l import *; print(published(Path(sys.argv[1])))' "$out"
git switch --detach "$red"
git diff --exit-code "$base" -- services scripts "$queue"
git apply --check "$evidence/independent-review.patch"
cmp test/fixtures/scout026L/independent-review.patch "$evidence/independent-review.patch"
for i in 1 2; do
  log="$out/026l-before-$i.tap"
  status=0
  bash test/helpers/runScout026L.sh independent > "$log" 2>&1 || status=$?
  test "$status" -eq 1
  test "$(grep -c '^not ok [0-9]* - Independent 026K ' "$log")" -eq 13
  test "$(grep -c '^ok [0-9]* - Independent 026K ' "$log")" -eq 20
done
PYTHONPATH="$evidence" python3 -B -c 'import sys;from verify026l import *;print(probes(Path(sys.argv[1]),False)["perRun"])' "$out"
mkdir "$work/comparison"
git archive b153dca0658a729686cddb20197760720f3de253 | tar -x -C "$work/comparison"
ln -s "$PWD/node_modules" "$work/comparison/node_modules"
test "$(git hash-object "$evidence/test/independent-026k.cjs")" = a2b7b6c3a416567354fbe93e9d024d0c39b02ae5
cp "$evidence/test/independent-026k.cjs" "$work/comparison/test/independent-k.cjs"
(
  cd "$work/comparison"
  status=0
  node --require ./test/helpers/denyExternalProviders.cjs --test --test-reporter=tap --test-name-pattern='Independent 026K' test/independent-k.cjs > "$out/026j-comparison.tap" 2>&1 || status=$?
  test "$status" -eq 1
)
git switch --detach "$impl"
git diff --exit-code "$base" -- "$queue"
published "$out/final"
bash test/helpers/runScout026L.sh supplemental > "$out/final/026l-extra.tap" 2>&1
for i in 1 2; do
  bash test/helpers/runScout026L.sh independent > "$out/final/026l-after-$i.tap" 2>&1
done
python3 -B "$evidence/review/verify.py" "$out/final/026l-after-1.tap" "$out/final/026l-after-2.tap"
PYTHONPATH="$evidence" python3 -B - "$out" <<'CHECK'
import sys
from verify026l import *
d=Path(sys.argv[1])
assert comparison(d)['metrics']['passed']==18
assert published(d)==published(d/'final')
print(probes(d/'final',True)['perRun'])
s=tap(d/'final/026l-extra.tap')
print(supplement(s))
print(inventory(probes(d/'final',True)['cases']))
print('Passed 1266 published results, 184 additional results and 33 independent scenarios twice.')
CHECK

```
