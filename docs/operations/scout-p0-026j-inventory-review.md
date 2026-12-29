# SCOUT-P0-026J · Inventory qualification and discovery identity

**Ready for independent review only.** Each of the two corrected runs qualified the intended business 19 times across 26 scheduled cases. Seven scheduled cases correctly produced no handoff. Only the independently identified other suite was due for an additional ticket. All results are synthetic, including company names, source pages, contact lookups and verifications.

[Scout #1072](https://github.com/pulseforgeatmns-ops/pulseforge-leadgen/issues/1072) remains open. This review grants no execution authority. No production access, deployment, reactivation, real provider traffic, outbound work, targeting changes or ceiling changes occurred. The reported revocation of `outbound_0b8d80ce7487fc0e2a1bdbbf`, historical receipts, suppression, holds and $0.2405 in reservations were left untouched. No live balance or production outcome was independently checked.

## Lineage and inputs

| Artifact | Identifier |
|---|---|
| Branch | `review/scout-p0-026j-dd5217f8` |
| Published 026I base | `dd5217f806eb167e713273f262d4def3fd422bff` |
| Test-only commit | `1a0e1561bbb6bd6ed784239ac6e7fa37ab615ec0` |
| [Tested implementation](https://github.com/pulseforgeatmns-ops/pulseforge-leadgen/commit/8764312886c8e24e6d6b1db436c400b686d4c72b) | `8764312886c8e24e6d6b1db436c400b686d4c72b` |
| 026H comparison | `fc44e3b7e0e5e68a6097c0d8f1f6979858cea9b2` |
| Original queue test, unchanged | `5c151eb513504f077186102a35442812dea20573` |
| Private copy after patch | `f150c52c2c065cf9ba58f4ad81856cc02b3502a9` |
| SCOUT-P0-026I-independent-review.zip SHA-256 | `4e566166af353ae17363492c3683198d4687d33a7cfbdf47d977a10cd225bdc3` |
| Independent patch SHA-256 | `481fa5a9921bc155e10f14a79390e98893a256f241a04b0b723dbab79ba20781` |

The publication commit adds this report and the [machine-readable evidence](scout-p0-026j-results.json). Its SHA and tree appear in the downloadable archive's `commits.json`. The archive includes the original review ZIP, verifier, patches, test sources, baseline and final TAP, development diagnostics and a Git bundle with the 026I base as prerequisite.

All nine input manifest entries passed. The reviewer's unchanged verifier checked the supplied files. At the test-only revision, services, scripts and the original queue test matched the base. The [runner](../../test/helpers/runScout026J.sh) checks the input, applies the exact supplied patch to a separate copy with zero fuzz, verifies the resulting Git blob and removes the temporary copy after the process exits. The optional socket patch was unnecessary here. The fixture uses a local owner for setup and inspection. Application paths use repository DML grants under `pulseforge_runtime` and assert SQLSTATE 42501 for forbidden DDL. The partial unique index `acquisition_outbound_one_program` remains in place.

Both fresh baseline runs matched the archived case records after the supplied parser's evidence sorting. The independent 026H comparison also matched the archived records. The pre-change manifest fixes 19 earlier-suite logs, the two baseline logs, one comparison and three development logs before the first service change.

## Inventory ledger

Counts are per run over separate disposable databases. The 026H comparison ran once. Both 026I and both 026J runs matched within each pair. A correct scheduled success requires the expected company, verified prospect and matching decision, successful fenced outcome and handoff in the same transaction. A protected handoff cannot substitute for a missing eligible business.

| Measure | 026H | 026I | 026J |
|---|---:|---:|---:|
| Scenarios passed / failed | 18 / 13 | 15 / 16 | 31 / 0 |
| Qualification attempts | 34 | 38 | 26 |
| Six-listing batches exhausted | 2 | 3 | 0 |
| Handoffs recorded | 16 | 17 | 19 |
| Correct atomic handoffs | 11 | 10 | 19 |
| Correct Maple Works / Cedar Works | 9 / 2 | 8 / 2 | 12 / 7 |
| Missing eligible handoffs | 5 | 6 | 0 |
| Protected / unsupported handoffs | 3 / 2 | 3 / 4 | 0 / 0 |
| Correctly withheld scheduled cases | 5 | 3 | 7 |
| Legitimate / unauthorized additional claims | 1 / 3 | 1 / 3 | 1 / 0 |
| Protected attempts / website reads / contact operations | 13 / 16 / 6 | 13 / 16 / 6 | 0 / 0 / 0 |
| Mock searches / total mock site reads | 26 / 50 | 26 / 55 | 26 / 45 |
| Mock Hunter / Bouncer operations | 16 / 16 | 17 / 17 | 19 / 19 |
| External attempts / outbound items | 0 / 0 | 0 / 0 | 0 / 0 |

All five six-listing batches finished in one attempt each. The two buyer batches processed the first eligible listing. The three history batches issued five separate holds and reached Cedar Works in the same cycle. Each correct success made one acquisition read, one full replay and one of each contact operation. Each correct withholding made one source read. The verifier checks the exact URLs and the expected business, including prior-row immutability.

Bold cells below identify failed scenarios. Ticket entries refer only to the extra claim after an initial active ticket.
| Case | Expected | 026H | 026I × 2 | 026J × 2 |
|---|---|---|---|---|
| `batch-plainbuyer` | Maple Works | Maple Works | Maple Works | Maple Works |
| `batch-currentbuyer` | Maple Works | Maple Works | **scan limit** | Maple Works |
| `batch-ltd` | Cedar Works | Cedar Works | Cedar Works | Cedar Works |
| `batch-limited` | Cedar Works | **scan limit** | **scan limit** | Cedar Works |
| `batch-omitted` | Cedar Works | **scan limit** | **scan limit** | Cedar Works |
| `ticket-ltd` | 0 claims | 0 claims | 0 claims | 0 claims |
| `ticket-limited` | 0 claims | **1 × `maple-test`** | **1 × `maple-test`** | 0 claims |
| `ticket-omitted` | 0 claims | **1 × `maple-test`** | **1 × `maple-test`** | 0 claims |
| `ticket-added` | 0 claims | **1 × `maple-test`** | **1 × `maple-test`** | 0 claims |
| `ticket-otherunit` | 1 × `maple-test` | 1 × `maple-test` | 1 × `maple-test` | 1 × `maple-test` |
| `cycle-ltd` | Cedar Works | Cedar Works | Cedar Works | Cedar Works |
| `cycle-limited` | Cedar Works | **Maple Works** | **Maple Works** | Cedar Works |
| `cycle-omitted` | Cedar Works | **Maple Works** | **Maple Works** | Cedar Works |
| `cycle-added` | Cedar Works | **Maple Works** | **Maple Works** | Cedar Works |
| `cycle-otherunit` | Maple Works | Maple Works | Maple Works | Maple Works |
| `plainbuyer` | Maple Works | Maple Works | Maple Works | Maple Works |
| `currentbuyer` | Maple Works | Maple Works | **held** | Maple Works |
| `directbuyer` | Maple Works | Maple Works | **held** | Maple Works |
| `passivebuyer` | Maple Works | **held** | **held** | Maple Works |
| `externalbuyer` | held | held | held | held |
| `actualoperator` | Maple Works | **held** | Maple Works | Maple Works |
| `clientsalone` | held | held | held | held |
| `clientssoftware` | held | held | **Maple Works** | held |
| `customersoperate` | held | held | **Maple Works** | held |
| `localbranch` | Maple Works | Maple Works | Maple Works | Maple Works |
| `otherbranch` | held | **Maple Works** | **Maple Works** | held |
| `shipping` | Maple Works | **held** | Maple Works | Maple Works |
| `oursbody` | Maple Works | Maple Works | Maple Works | Maple Works |
| `oursfooter` | Maple Works | Maple Works | Maple Works | Maple Works |
| `foreignbody` | held | held | held | held |
| `foreignfooter` | held | **Maple Works** | **Maple Works** | held |

## Why the 16 cases failed

### Eight history failures

The ticket key correctly used Place ID. A separate exact digest grouped observations by name, domain and full address. That digest distinguished “Limited” from “Ltd.” and a street with a suite from the same street without the suite. All eight failures predate 026I.

* **batch-limited and batch-omitted** spent five attempts apiece on protected sites. The synthetic site returned 503 on contact, producing `scout_queue_source_unavailable`. The error exposed a selection failure before the first read.
* **ticket-limited, ticket-omitted and ticket-added** each reported one due and issued another claim despite an existing claim in a different search. The other explicit suite correctly stayed eligible.
* **cycle-limited, cycle-omitted and cycle-added** permitted the disputed listing to reach verification and promotion. These were real database commits for the wrong candidate in the disposable fixture.

[Business identity](../../services/scoutBusinessIdentity.js) projects queue, provider and discovery fields into the same business and site model. [Name normalization](../../services/scoutIntakeIdentity.js) handles terminal expanded legal forms only. [Premises comparison](../../services/scoutPremises.js) compares the numbered street, directional components, locality, ZIP5 and typed building, floor and occupancy. Within the same normalized name, domain and street, the rules are as follows.

| Observation | Consequence |
|---|---|
| Two complete, explicitly different units, floors or buildings | Separate premises. No transfer of history or eligibility. Ownership and suppression remain separate. |
| A missing component or unequal occupancy labels with the same identifier | Hold for unresolved precision. Neither a merge nor proof of a separate site. |
| Two conflicting ZIP+4 extensions | Postal hold, including where a ZIP5-only observation also exists. |
| Same complete business and premises, different Place IDs | Hold the conflicting IDs and preserve their provenance. |
| Same Place ID, consistent observations, untouched pending work | Eligible once, subject to all existing holds, ownership, suppression and stage requirements. |

[Discovery protection](../../services/scoutDiscoveryProtection.js) indexes typed observations and reviews. Its holds feed scheduled selection and ticket exclusions before the claim or scan limit. The transaction lock still precedes per-key locks. [Historical eligibility](../../services/scoutHistoricalEligibility.js) applies the comparison to attempts, decisions, operator actions and structured receipts. Stable IDs and prior digest forms remain exclusion keys. A precise candidate can match an older digest lacking components by enumerating subsets of at most three typed fields. Only lookups expand. Stored membership, subaddresses and receipts remain intact.

The [unfinished intake check](../../services/scoutUnfinishedIntake.js) runs inside the reservation and again at admission after source replay. It checks the membership, work rows, claim fence and prior queue evidence. A previously attempted, held or unresolved row cannot progress. An unlinked queue row at another street with the same business and domain still requires reconciliation. The separate operator writer keeps its stricter exclusions and takes the discovery lock in its write transaction. Neither writer manufactures a new provider reference. No change to scan size, geographic scope, transport, prices, budget, grants, scheduler or outbound authority was necessary.

### Four missed purchases

In **batch-currentbuyer, currentbuyer and directbuyer**, one subject parser stripped modifiers, while a separate allocation test treated the modifier as part of the buyer's name. “All” then appeared to grant an outsider exclusive control. This produced `scout_queue_intake_identity` and exhausted the batch. In **passivebuyer** the decision maker was present after “by” but the fragment was discarded, yielding `scout_queue_insufficient_verified`. The three modifier cases regressed in 026I. The passive case already failed on 026H.

[Qualification polarity](../../services/scoutQualificationPolarity.js) now exposes the same purchasing decision to the fragment collector and the conflict check. It resolves modifiers, passive agents, transfers and exclusive allocations, and distinguishes a purchasing actor from a supplier. A customer contract cannot establish the supplier's own buying authority. [Governed qualification](../../services/acquisitionFacilityBuyerQualification.js) requires current operation and an affirmative buyer for new intake. Two operating excerpts cannot supply both.

The existing manager-reviewed predecessor has a separately pinned supplemental evidence policy. Only a server-derived supplemental row outside a new window can invoke the existing policy, after its original queue hash and sealed revision are checked. It retains the original two-source, current-operation, evidence and approval checks. The private policy marker cannot be supplied by a packet. New discovery, new windows and ordinary unsupplemented records always require the purchasing check.

### Four unsupported handoffs

**clientssoftware and customersoperate** regressed when a coordinated verb following a purpose or result clause was attributed to the main speaker. The supplier designed software or equipment. The customers operated the facility. The subject now stops at the subordinate clause. Directly coordinated tooling and operation remain eligible, as do shipping and customer destinations separate from the operating site.

**otherbranch and foreignfooter** already failed on 026H. A named branch was absent from the site grammar, and visible name declarations were checked after footer removal. Branch locality now participates in the premises check. Visible identity conflicts veto the source before positive extraction, including in non-content regions. Hidden and quoted material cannot donate support. The [admission service](../../services/scoutQueueAdmission.js) still verifies the complete original page digest, statement, domain, row and review binding. The v8 business binding prevents earlier records from silently receiving the new attribution proof. Promotion rechecks stored evidence and the binding.

## Regression and containment evidence

| Distinct result set | Passing | Additional repeated results |
|---|---:|---:|
| Published 026I, 24 groups, including the original 76 | 916 | 314 |
| [Additional authority, operator and identity cases](../../test/scoutAuthorityAttribution.test.cjs) | 96 | 0 |
| [Additional PostgreSQL history and concurrency checks](../../test/scoutSuitePrecision.test.cjs) | 4 | 0 |
| 31 independent scenarios, parent and child for each | 62 | 62 |
| Total | **1,078** | **376** |

The tested implementation produced **1,454 passing Node results** with zero failures, skips, cancellations or todos. The 314 published repeats comprise the 16-result subset and second executions of groups of 34, 36, 52, 56, 64 and 56. All published group counts and test names match the input archive. Each 026I baseline recorded 30 passing and 32 failing Node results. Each 026J independent run recorded 62 passing results. The supplied verifier accepted both corrected logs together. Baseline, comparison and exploratory runs are excluded from the final counts.

The supplemental race initially exposed eight claims, seven on disputed listings, while missing an untouched compatible listing. After two additional digest-only histories were added, the final fixture held all nine protected listings. Both due views agreed on two, and concurrent consumers won the distinct unit and the untouched matching ID exactly once each. Two fresh processes saw zero due and zero claims under changed dependencies. Prior records were identical and there were zero external calls, prospects and outbound items in this ticket-only test.

The [persistent conversion fixture](../../test/helpers/scoutInventoryConversion.cjs) races two workers per scheduled cycle in one disposable database. Five ambiguous listings receive separate holds. Cedar Works and Ash Works then qualify in successive cycles. The SQL proof joins verified prospect, company, candidate decision, successful outcome and handoff by PostgreSQL transaction ID and fence. Restart and successor replay compare saved usage, queue, prospects, holds, admissions, attempts, handoffs and outbound state. The second result below is cumulative.

| Cycle | Verified prospects | Businesses | Atomic handoffs | Distinct commits | Search / Hunter / Bouncer doubles |
|---|---:|---:|---:|---:|---|
| First | 1 | 1 | 1 | 1 | 1 / 1 / 1 |
| Second | 2 | 2 | 2 | 2 | 1 / 2 / 2 |

No duplicate provider operations, duplicate prospects, duplicate handoffs, unauthorized claims or outbound items occurred in these replay checks. The PostgreSQL schema and tests remain local. Node 24.22.3, npm 11.19.1 and embedded PostgreSQL 18.7 ran under an unprivileged Linux account. All test invocations preload the [transport guard](../../test/helpers/denyExternalProviders.cjs). No production secrets or service configuration are required.

## Limits and verification notes

* The evidence is synthetic. Missing historical first-party captures remain unresolved. The results cannot establish production conversion, past case attribution or live performance.
* A digest with no recoverable membership or address cannot reveal a previously undisclosed unit. An isolated digest of a more specific unknown address cannot always be linked to a less specific new listing. The code uses available structured facts, provider IDs and compatible historical digests. It does not guess missing identifiers.
* The language and address rules are bounded. They provide no general natural-language or geocoding guarantee. Explicit contradictions and uncertain associations remain grounds for review. A new authority does not release an old attempt.
* The independent patch contains one space-only context line. Full-range `git diff --check` flags that line. It is preserved byte for byte. The archive checks all other changed paths for whitespace and separately verifies the supplied patch hash and patched Git blob.
* Development failures are retained in the archive with the corresponding intermediate patches. Two broader checks caught an unsafe queue mismatch and a regression in the sealed manager path. Both original assertions pass in the final run. No existing assertion or supplied probe changed.

## Reproduction

Run from the extracted evidence directory as an unprivileged user with Bash, Git, GNU patch, Node 24, npm, Python 3 and no production settings or credentials. The initial verification is offline. Cloning and installing dependencies require repository and package access. The application tests use only disposable databases and denied external transports. The following commands are also available as `./reproduce.sh`. The groups may run sequentially, as here, or concurrently in isolated processes.

```bash
set -euo pipefail
evidence=$PWD
echo '4e566166af353ae17363492c3683198d4687d33a7cfbdf47d977a10cd225bdc3  SCOUT-P0-026I-independent-review.zip' | sha256sum -c -
echo '481fa5a9921bc155e10f14a79390e98893a256f241a04b0b723dbab79ba20781  independent-review.patch' | sha256sum -c -
sha256sum -c SHA256SUMS
sha256sum -c before.SHA256SUMS
(cd review && sha256sum -c SHA256SUMS)
python3 -B review/verify.py
python3 -B verify026j.py
work=$(mktemp -d)
git clone --branch review/scout-p0-026j-dd5217f8 https://github.com/pulseforgeatmns-ops/pulseforge-leadgen.git "$work/repo"
cd "$work/repo"
base=dd5217f806eb167e713273f262d4def3fd422bff
red=1a0e1561bbb6bd6ed784239ac6e7fa37ab615ec0
impl=8764312886c8e24e6d6b1db436c400b686d4c72b
queue=test/scoutReplenishmentReliabilityQueuePostgres.test.js
git switch --detach "$base"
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
  for i in 1 2; do
    bash test/helpers/runScout026D.sh independent > "$1/026d-independent-$i.tap" 2>&1
    for code in E F G H I; do
      bash test/helpers/runScout026"$code".sh independent > "$1/026${code,,}-after-$i.tap" 2>&1
    done
  done
}
published "$out"
PYTHONPATH="$evidence" python3 -B -c 'import sys;from verify026j import *; print(published(Path(sys.argv[1])))' "$out"
git switch --detach "$red"
git diff --exit-code "$base" -- services scripts "$queue"
git apply --check "$evidence/independent-review.patch"
cmp test/fixtures/scout026J/independent-review.patch "$evidence/independent-review.patch"
for i in 1 2; do
  log="$out/026j-before-$i.tap"
  status=0
  bash test/helpers/runScout026J.sh independent > "$log" 2>&1 || status=$?
  test "$status" -eq 1
  test "$(grep -c '^not ok [0-9]* - Independent 026I ' "$log")" -eq 16
  test "$(grep -c '^ok [0-9]* - Independent 026I ' "$log")" -eq 15
done
PYTHONPATH="$evidence" python3 -B -c 'import sys;from verify026j import *;print(probes(Path(sys.argv[1]),False)["perRun"])' "$out"
mkdir "$work/comparison"
git archive fc44e3b7e0e5e68a6097c0d8f1f6979858cea9b2 | tar -x -C "$work/comparison"
ln -s "$PWD/node_modules" "$work/comparison/node_modules"
test "$(git hash-object "$evidence/test/independent-026i.cjs")" = f150c52c2c065cf9ba58f4ad81856cc02b3502a9
cp "$evidence/test/independent-026i.cjs" "$work/comparison/test/independent-i.cjs"
(
  cd "$work/comparison"
  status=0
  node --require ./test/helpers/denyExternalProviders.cjs --test --test-reporter=tap --test-name-pattern='Independent 026I' test/independent-i.cjs > "$out/026h-comparison.tap" 2>&1 || status=$?
  test "$status" -eq 1
)
git switch --detach "$impl"
git diff --exit-code "$base" -- "$queue"
published "$out/final"
bash test/helpers/runScout026J.sh supplemental > "$out/final/026j-extra.tap" 2>&1
for i in 1 2; do
  bash test/helpers/runScout026J.sh independent > "$out/final/026j-after-$i.tap" 2>&1
done
python3 -B "$evidence/review/verify.py" "$out/final/026j-after-1.tap" "$out/final/026j-after-2.tap"
PYTHONPATH="$evidence" python3 -B - "$out" <<'CHECK'
import sys
from verify026j import *
d=Path(sys.argv[1])
assert comparison(d)['metrics']['passed']==18
assert published(d)==published(d/'final')
print(probes(d/'final',True)['perRun'])
s=tap(d/'final/026j-extra.tap')
assert counts(s)==[dict(tests=100,**{'pass':100,'fail':0,'todo':0,'skipped':0,'cancelled':0})]
print(precision(s))
print('Passed 916 published, 100 additional and 31 independent scenarios twice.')
CHECK

```
