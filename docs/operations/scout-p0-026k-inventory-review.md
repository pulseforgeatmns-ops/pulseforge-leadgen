# SCOUT-P0-026K independent review

**Review scope** — [Scout #1072](https://github.com/pulseforgeatmns-ops/pulseforge-leadgen/issues/1072) stays open. This isolated change addresses discovery collisions, operating premises and purchasing attribution. All results below use synthetic businesses and providers. Nothing in this report authorizes production execution.

| Revision | Git commit |
|---|---|
| Published 026J base | [`b153dca0658a729686cddb20197760720f3de253`](https://github.com/pulseforgeatmns-ops/pulseforge-leadgen/commit/b153dca0658a729686cddb20197760720f3de253) |
| Test copy and runner only | [`8044110656dd6ed6f4469153736e16ec45c4bdc2`](https://github.com/pulseforgeatmns-ops/pulseforge-leadgen/commit/8044110656dd6ed6f4469153736e16ec45c4bdc2) |
| Tested implementation | [`d053eca5204678b797ce7aa99b9081ba873e2b0c`](https://github.com/pulseforgeatmns-ops/pulseforge-leadgen/commit/d053eca5204678b797ce7aa99b9081ba873e2b0c) |
| Publication | Documentation and [machine-readable results](scout-p0-026k-results.json) only. The evidence archive records the final commit and tree in `commits.json`. |

The isolated branch is [review/scout-p0-026k-b153dca0](https://github.com/pulseforgeatmns-ops/pulseforge-leadgen/tree/review/scout-p0-026k-b153dca0). Each corrected independent run reached **17 intended verified atomic handoffs**. The base produced 19 total handoffs, of which 12 were legitimate. Five intended outcomes were recovered. Six unsupported handoffs and one promotion of an already protected business were prevented.

## Results per independent run

The supplied verifier checks equality of the two runs, SQL transaction evidence, exact read sequences and the expected ticket winners. Each scenario has its own disposable database. The separate two-cycle proof below keeps one database throughout.

| Measure | 026J before, each of two runs | 026K after, each of two runs |
|---|---:|---:|
| Cases passed / failed | 17 / 12 | 29 / 0 |
| Scheduled cases / direct ticket cases | 26 / 3 | 26 / 3 |
| Qualification attempts | 34 | 26 |
| Legitimate verified handoffs | 12 | 17 |
| Correct Maple Works / Cedar Works | 10 / 2 | 13 / 4 |
| Missing / wrong protected business | 4 / 1 | 0 / 0 |
| Unsupported promotions | 6 | 0 |
| Correct scheduled holds out of nine | 3 | 9 |
| Legitimate / unauthorized additional claims | 1 / 1 | 1 / 0 |
| Protected attempts / website reads / contact operations | 6 / 7 / 2 | 0 / 0 / 0 |
| Batches that hit the scan limit | 2 | 0 |
| Simulated discovery searches / website reads | 26 / 53 | 26 / 43 |
| Simulated Hunter / Bouncer calls | 19 / 19 | 17 / 17 |
| Admissions / prospects / internal handoffs, including incorrect ones | 19 / 19 / 19 | 17 / 17 / 17 |
| External transport attempts / outbound items | 0 / 0 | 0 / 0 |

Each corrected scheduled case used one search and one qualification attempt. Each positive made two reads of the same source, one for capture and one for required replay. Each negative made one read. Only positives reached the two contact doubles. The per-case verifier checks each provider count, prospect and handoff against the intended result, with no duplicate operations, prospects or handoffs. The four six-listing batches all finished in one attempt. The two hostname batches each recorded five holds, skipped the protected listings and reached Cedar Works in slot six. Both local-branch batches qualified the first eligible Maple Works.

## Case ledger

Bold cells mark incorrect results. A held case has no handoff. The ticket columns count only claims issued after the original active claim. A separate run on 026I (`dd5217f806eb167e713273f262d4def3fd422bff`) reproduced the archived comparison with the same patched probe. The 026I and 026J totals conceal five improvements and five regressions. The JSON includes each case's transaction proof, rejection, reads, claims and outcome where applicable.

| Case | Expected | 026I | 026J × 2 | 026K × 2 |
|---|---|---|---|---|
| `ticket-www` | 0 claims | 0 claims | 0 claims | 0 claims |
| `ticket-rootdot` | 0 claims | **1 × `maple-test`** | **1 × `maple-test`** | 0 claims |
| `ticket-otherunit` | 1 × `maple-test` | 1 × `maple-test` | 1 × `maple-test` | 1 × `maple-test` |
| `cycle-www` | Cedar Works | Cedar Works | Cedar Works | Cedar Works |
| `cycle-rootdot` | Cedar Works | **Maple Works** | **Maple Works** | Cedar Works |
| `cycle-otherunit` | Maple Works | Maple Works | Maple Works | Maple Works |
| `batch-www` | Cedar Works | Cedar Works | Cedar Works | Cedar Works |
| `batch-rootdot` | Cedar Works | **scan limit** | **scan limit** | Cedar Works |
| `batch-city` | Maple Works | Maple Works | Maple Works | Maple Works |
| `batch-state` | Maple Works | Maple Works | **scan limit** | Maple Works |
| `city` | Maple Works | Maple Works | Maple Works | Maple Works |
| `state` | Maple Works | Maple Works | **held** | Maple Works |
| `fullstate` | Maple Works | Maple Works | **held** | Maple Works |
| `foreignstate` | held | **Maple Works** | held | held |
| `localaddress` | Maple Works | Maple Works | Maple Works | Maple Works |
| `otheraddress` | held | **Maple Works** | **Maple Works** | held |
| `updatedlocal` | Maple Works | Maple Works | Maple Works | Maple Works |
| `updatedforeign` | held | **Maple Works** | **Maple Works** | held |
| `otherfacility` | held | held | held | held |
| `buyer-own` | Maple Works | Maple Works | Maple Works | Maple Works |
| `buyer-other` | held | **Maple Works** | **Maple Works** | held |
| `passive-own` | Maple Works | **held** | Maple Works | Maple Works |
| `passive-other` | held | held | **Maple Works** | held |
| `buyer-here` | Maple Works | Maple Works | Maple Works | Maple Works |
| `buyer-away` | held | **Maple Works** | **Maple Works** | held |
| `passive-here` | Maple Works | **held** | Maple Works | Maple Works |
| `passive-away` | held | held | **Maple Works** | held |
| `vendor` | Maple Works | **held** | Maple Works | Maple Works |
| `customer` | held | **Maple Works** | held | held |

## Causes and safeguards

### Three discovery failures

The original ticket key remained tied to the provider Place ID. The comparison across IDs used a hostname that retained the terminal DNS root dot. One business at one site could therefore appear in two different history groups. In **ticket-rootdot** the due count and claim both increased by one. In **cycle-rootdot** the protected record reached contact verification and displaced the intended business. In **batch-rootdot** five disputed IDs each consumed an attempt and a forbidden website read. The synthetic 503 responses exposed this error at selection time.

[Hostname comparison](../../services/scoutHostIdentity.js) now parses a hostname, folds case, handles one DNS root label and the existing www spelling, and refuses empty labels. The key applies only to comparisons. Raw URLs, discovery observations and stable provider keys remain intact. [Business identity](../../services/scoutBusinessIdentity.js) still requires the full normalized name and numbered premises. Different explicit suites, businesses and unrelated subdomains remain separate. Missing precision, competing Place IDs and conflicting postal extensions continue to hold work. A matching host never completes a ticket.

[Discovery protection](../../services/scoutDiscoveryProtection.js) feeds summaries and claims and checks collisions on scheduled selection. [Historical eligibility](../../services/scoutHistoricalEligibility.js) checks original and dotted forms of old compound and three-field digests as exclusions only. It also projects structured decisions, earlier attempts, operator actions, ownership, suppression and quarantine. The [scheduled writer](../../services/scoutAutonomousCycle.js) compares both historical domain hashes for prior handoffs. [Unfinished intake](../../services/scoutUnfinishedIntake.js) rechecks stable identity, ticket state and disposition inside the existing locked reservation and again at admission. The operator path keeps its stricter checks. Exact source and queue requirements are still enforced. A domain mismatch that would require changing a stored row or the official host needs reconciliation. No alias grants a retry.

The [restricted hostname test](../../test/scoutHostProtection.test.cjs) introduced ten protected cases and four eligible controls. With two concurrent claimants the base issued 12 claims, including nine wrong winners, and missed the untouched candidate. The corrected summary and snapshot each reported four due. Exactly four won, one each for a subdomain, a different suite, a different business and consistent pending work on the same Place ID. Both new worker processes then observed zero due and zero claims. The recorded rows from the earlier search, decisions, attempts, suppression and ownership were unchanged.

### Five location failures

**state**, **fullstate** and **batch-state** treated a matching state as part of the municipality. Each failed at the identity check. The batch spent all five attempts on that mistake. **otheraddress** escaped the branch check because address was missing as a site descriptor. **updatedforeign** escaped the later-location check because an intervening time modifier broke the predicate.

[Premises validation](../../services/scoutPremises.js) compares the complete municipality, optional state and any stated ZIP components separately. It uses the existing normalization of the supported state's full name and abbreviation. Named sites, updated location predicates and numbered references are checked for conflict. A corroborating locality or matching address restatement cannot replace the original business-specific physical address. The [page inspector](../../services/scoutIntakeIdentity.js) retains whole-page checks for street, postal extension, building, floor, unit and contradictory visible claims, including footer text. Shipping destinations remain separate from operating locations.

### Four purchasing failures

**buyer-other**, **passive-other**, **buyer-away** and **passive-away** relied on the internal role alone. The earlier veto recognized generic customer wording but missed named beneficiaries and other branches. Each led to a verified but unsupported handoff.

[Decision attribution](../../services/scoutQualificationPolarity.js) separates the decision maker from the subject of the contract and any supplier. It checks beneficiaries on both sides of a passive decision, including named businesses, local sites, possession and agency. A landlord providing the service may coexist with an internal purchasing decision. Evidence of purchasing for another party or another branch cannot establish that decision here. Unscoped indexing cannot certify a named beneficiary. Scoped extraction, preparation, signed replay, [materialization and promotion](../../services/scoutQueueAdmission.js) share the claim assessment. New evidence uses business binding v9. Old proofs do not silently acquire the new binding. The existing separately sealed manager supplement, snapshot digest checks and targeting rules are unchanged.

## Verification and counting

| Result group | Distinct passes | Additional repeated passes |
|---|---:|---:|
| Existing 026J suite, 27 groups | 1,078 | 376 |
| [New identity and statement checks](../../test/scoutBeneficiaryBinding.test.cjs) | 126 | 0 |
| New restricted PostgreSQL history checks | 4 | 0 |
| Independent review, 29 parent and 29 nested results | 58 | 58 |
| Total | **1,266** | **434** |

The corrected run has **1,700 passing Node results** including repeats and zero failures, skips, cancellations or todos. The published suite passed before and after with the same counts and names. Its 1,454 raw results include a repeated 16-result subset of the original 76 plus second runs of 34, 36, 52, 56, 64, 56 and 62. Each reproduced independent baseline has 34 passing and 24 failing Node results, with no skips. Each corrected independent run has 58 passing Node results. Comparison, baseline and development logs are separate from the acceptance totals.

### Persistent database, concurrency and replay

The [existing conversion test](../../test/helpers/scoutInventoryConversion.cjs) races scheduled workers on successive days in one database. Each race has one successful worker and one already-claimed result. It deliberately duplicates the discovery receipt between cycles. Cumulative counts from the SQL join in `logs/final/026d-existing.tap` are below.

| Day | Distinct verified prospects | Distinct businesses | Handoffs | Matching commits | Discovery / Hunter / Bouncer |
|---|---:|---:|---:|---:|---:|
| First | 1 | 1 | 1 | 1 | 1 / 1 / 1 |
| Second | 2 | 2 | 2 | 2 | 1 / 2 / 2 |

The first winner was Cedar Works, followed by Ash Works. Each handoff shares PostgreSQL xmin with its verified prospect, company, decision and fenced successful outcome. Two fresh processes replay the same data and repeat under a synthetic successor authority. The test compares saved usage, attempts, holds, admissions, queue, prospects, handoffs and outbound rows before and after replay. No additional provider work or inventory appeared. A separate fingerprint and changed dependency exercise ticket protection.

### Intermediate results and fixture disclosure

| Development log | Passed / failed | Explanation |
|---|---:|---|
| evidence-base.tap | 57 / 59 | Initial new checks on untouched services, including a deliberately absent v9 binding |
| host-base.tap | 1 / 3 | Two assertion groups and their parent failed, earlier rows stayed intact |
| host-first.tap | 4 / 0 | Host projection and historical exclusions |
| first.tap | 661 / 3 | Three new examples combined manufacturing and warehouse categories |
| harden.tap | 672 / 0 | Corrected supplemental warehouse examples and eight added beneficiary checks |
| boundary.tap | 674 / 0 | Added two passive possessive cases and retained strict source boundaries |

The comparison on 026I also recorded 17 passing and 12 failing cases with 30 attempts and one exhausted batch. Its ledger and complete TAP log are included.

The three preliminary warehouse positives were ambiguous under the unchanged targeting policy. They now use distribution facilities at warehouses. Each original mixed-category sentence remains checked for a local reference and a category hold. No supplied tests, assertions, queue source or reviewer patch were changed. The evidence ZIP contains both preliminary test files, the full development logs and three reproducible tree snapshots. The supplied patch retains the mandatory single space on unified-diff context line 5. The general Git whitespace check flags that line. The archive checks the patch byte for byte and runs the whitespace check on every other file.

## Environment, limits and reproduction

* The input ZIP SHA-256 was `90a78a486542d8f075f8ab558a854a471714d2357ef5e647697384fdc770d6d1`. All nine internal checksums and the original offline verifier passed. Its comparison and both baseline records were reproduced before editing services. The original [queue test](../../test/scoutReplenishmentReliabilityQueuePostgres.test.js) stayed at blob `5c151eb513504f077186102a35442812dea20573`. Applying the [unchanged review patch](../../test/fixtures/scout026K/independent-review.patch) to a separate copy produced `c3c244815f8388a49e609e7497e5c0a947026bc4`. The supplied loopback-only patch was unnecessary.
* Linux x64, Node 24.22.3, npm 11.19.1, Python 3.12.14, Git 2.56.1 and disposable PostgreSQL 18.7. The original independent author reported Node 24.24.0. Both local runs reproduce that author's case data. Integration fixtures use a local owner for schema setup and assertions. [Runtime setup](../../test/helpers/scoutOrdinaryIntake.cjs) creates pulseforge_runtime with LOGIN, NOSUPERUSER, NOCREATEDB and NOCREATEROLE. It revokes public schema creation, grants schema and sequence access plus [repository table permissions](../../scripts/database/runtime-grants.json), and checks CREATE TABLE fails with SQLSTATE 42501. The production one-program partial unique index on tenant for non-revoked programs remains present.
* The [transport guard](../../test/helpers/denyExternalProviders.cjs) denies external network operations and fails the process on any attempt. Local databases and synthetic provider responses only. No production access or changes, merge, deployment, reactivation, live calls, sending, outbound creation, targeting changes or ceiling increases. The reported revocation, historical receipts, suppression, holds and $0.2405 in reservations remain untouched. Production state was not queried.
* Limits remain. These synthetic tests cannot establish live yield, production-scale latency or the causes of historical records missing their source captures. The supported geography is unchanged. Unknown or ambiguous language still needs review. A digest cannot reveal information never recorded, including an undisclosed suite. Unresolved work and stale evidence require separate authority.

Run the [executable runner](../../test/helpers/runScout026K.sh) from an isolated checkout with SCOUT_PG set as below. Its modes are `published`, `supplemental`, `independent` and `all`. The last includes both independent runs. For full reproduction, start from the extracted ZIP root without any application credentials or production configuration and run `./reproduce.sh` as an unprivileged user. The commands below serialize the independent test groups for convenience. The recorded runs used separate disposable clusters with groups in parallel. Git and package access are only for setup.

```bash
set -euo pipefail
evidence=$PWD
echo '90a78a486542d8f075f8ab558a854a471714d2357ef5e647697384fdc770d6d1  SCOUT-P0-026J-independent-review.zip' | sha256sum -c -
echo 'fcb9c1c42616d17eff9b8bdcc60411ed94a43fa6cdbbac9fa8962964a0739127  independent-review.patch' | sha256sum -c -
sha256sum -c SHA256SUMS
sha256sum -c before.SHA256SUMS
(cd review && sha256sum -c SHA256SUMS)
python3 -B review/verify.py
python3 -B verify026k.py
work=$(mktemp -d)
git clone --branch review/scout-p0-026k-b153dca0 https://github.com/pulseforgeatmns-ops/pulseforge-leadgen.git "$work/repo"
cd "$work/repo"
base=b153dca0658a729686cddb20197760720f3de253
red=8044110656dd6ed6f4469153736e16ec45c4bdc2
impl=d053eca5204678b797ce7aa99b9081ba873e2b0c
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
  for i in 1 2; do
    bash test/helpers/runScout026D.sh independent > "$1/026d-independent-$i.tap" 2>&1
    for code in E F G H I J; do
      bash test/helpers/runScout026"$code".sh independent > "$1/026${code,,}-after-$i.tap" 2>&1
    done
  done
}
published "$out"
PYTHONPATH="$evidence" python3 -B -c 'import sys;from verify026k import *; print(published(Path(sys.argv[1])))' "$out"
git switch --detach "$red"
git diff --exit-code "$base" -- services scripts "$queue"
git apply --check "$evidence/independent-review.patch"
cmp test/fixtures/scout026K/independent-review.patch "$evidence/independent-review.patch"
for i in 1 2; do
  log="$out/026k-before-$i.tap"
  status=0
  bash test/helpers/runScout026K.sh independent > "$log" 2>&1 || status=$?
  test "$status" -eq 1
  test "$(grep -c '^not ok [0-9]* - Independent 026J ' "$log")" -eq 12
  test "$(grep -c '^ok [0-9]* - Independent 026J ' "$log")" -eq 17
done
PYTHONPATH="$evidence" python3 -B -c 'import sys;from verify026k import *;print(probes(Path(sys.argv[1]),False)["perRun"])' "$out"
mkdir "$work/comparison"
git archive dd5217f806eb167e713273f262d4def3fd422bff | tar -x -C "$work/comparison"
ln -s "$PWD/node_modules" "$work/comparison/node_modules"
test "$(git hash-object "$evidence/test/independent-026j.cjs")" = c3c244815f8388a49e609e7497e5c0a947026bc4
cp "$evidence/test/independent-026j.cjs" "$work/comparison/test/independent-j.cjs"
(
  cd "$work/comparison"
  status=0
  node --require ./test/helpers/denyExternalProviders.cjs --test --test-reporter=tap --test-name-pattern='Independent 026J' test/independent-j.cjs > "$out/026i-comparison.tap" 2>&1 || status=$?
  test "$status" -eq 1
)
git switch --detach "$impl"
git diff --exit-code "$base" -- "$queue"
published "$out/final"
bash test/helpers/runScout026K.sh supplemental > "$out/final/026k-extra.tap" 2>&1
for i in 1 2; do
  bash test/helpers/runScout026K.sh independent > "$out/final/026k-after-$i.tap" 2>&1
done
python3 -B "$evidence/review/verify.py" "$out/final/026k-after-1.tap" "$out/final/026k-after-2.tap"
PYTHONPATH="$evidence" python3 -B - "$out" <<'CHECK'
import sys
from verify026k import *
d=Path(sys.argv[1])
assert comparison(d)['metrics']['passed']==17
assert published(d)==published(d/'final')
print(probes(d/'final',True)['perRun'])
s=tap(d/'final/026k-extra.tap')
assert counts(s)==[dict(tests=130,**{'pass':130,'fail':0,'todo':0,'skipped':0,'cancelled':0})]
proof=hostProof(s)
assert proof['summary']==proof['due']==4 and proof['unchanged']
assert proof['winners']==['new-3','new-4','new-5','same-6']
assert proof['restarts']==[dict(summary=0,due=0,claimed=[])]*2
print(proof)
print('Passed 1078 published, 130 additional and 29 independent scenarios twice.')
CHECK

```
