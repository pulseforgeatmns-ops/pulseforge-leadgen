# SCOUT-P0-026I · Structural inventory qualification

The corrected implementation produced the expected business in **16 of 16 eligible scheduled cases** and held the other eight. The baseline got nine right. In the seven recoveries, five previously missing handoffs succeeded and two handoffs went to Cedar Works after protected Maple Works listings were held. The changes also prevented seven unsupported promotions and two unauthorized ticket claims.

The scenarios are synthetic. Each independent scenario starts with its own disposable database. The names in this report describe fixture outcomes. A separate persistent database exercise checks that consecutive cycles can increase distinct inventory. **Scout #1072 remains open** pending legitimate production inventory and atomic handoffs.

## Source and integrity

| Input | Value |
|---|---|
| Branch | `review/scout-p0-026i-fc44e3b7` |
| 026H published base | `fc44e3b7e0e5e68a6097c0d8f1f6979858cea9b2` |
| Unmodified independent patch alone | `2c37011b9ece3997c6dc128a80a7ea5471c0064a` |
| Tested implementation | `f254021f6ab2b3a24f9b1827082cc76f833e83a7` |
| 026G comparison | `bd4b301859c7c44e6eec6a85408a4cbccc70fa82` |
| Supplied archive SHA-256 | `c5f2c62c28459e26f9d0d104a43d8414072c8cfc74f75fd81aa1f99fff944209` |
| Independent patch SHA-256 | `fe902ae8a35c0c0d8bb52b772e0cc86618a3d6ba46e25b09c685137b2358fd16` |
| Queue blob before | `49d4f283ab2eeece1b7b7df9972c000bec5ce03f` |
| Queue blob after patch and in final tree | `5c151eb513504f077186102a35442812dea20573` |

I checked the remote base, the original queue blob, the input SHA-256 and nine internal checksums and ran the supplied offline verifier. The full published groups ran at the exact base. Only the supplied independent patch was applied for the two 026H baseline runs. The comparison used a separate 026G archive with that same queue-test file. All three probe runs preceded service edits. The evidence ZIP includes the unchanged input archive, extracted files, 19 pre-change log hashes, development and final logs, executable commands, incremental and combined patches, Git bundle and `commits.json` with the publication hash. The publication adds this report and the [results JSON](scout-p0-026i-results.json) to the tested implementation.

## Inventory per run

| Outcome | 026G comparison | 026H each run | 026I each run |
|---|---:|---:|---:|
| Scenarios passed / failed | 14 / 14 | 12 / 16 | 28 / 0 |
| Scheduled / direct ticket scenarios | 24 / 4 | 24 / 4 | 24 / 4 |
| Qualification attempts | 28 | 32 | 24 |
| Gross admissions, verified prospects and atomic handoffs, each | 20 | 18 | 16 |
| Legitimate handoffs | 11 | 9 | 16 |
| Missing / protected recipient / unsupported | 3 / 2 / 7 | 5 / 2 / 7 | 0 / 0 / 0 |
| Correct holds | 1 | 1 | 8 |
| Protected attempts / protected site reads | 7 / 9 | 7 / 9 | 0 / 0 |
| Protected Hunter and Bouncer operations combined | 4 | 4 | 0 |
| Legitimate / unauthorized new ticket claims | 1 / 2 | 1 / 2 | 1 / 0 |
| External transport attempts / outbound items | 0 / 0 | 0 / 0 | 0 / 0 |

The supplied verifier checks names, receipts, URLs, proof joins, counts and agreement across runs. It sorts evidence sentence order only for comparison. All 24 corrected scheduled cases used exactly one qualification attempt. The 11 Maple Works and five Cedar Works successes had one research read, one required source replay, one mock Hunter lookup and one mock Bouncer verification apiece. Each withheld case had one research read. That yields 24 synthetic searches, 40 website reads and 16 operations per contact provider. Identity holds consumed none of these qualification or contact operations.

The ledger counts the company attached to a verified prospect and its atomic handoff. Ticket rows count additional claims and identify the claimed Place ID. The prior work remains intact. **Bold** indicates a failed case.

| Case | Expected | 026G | 026H × 2 | 026I × 2 |
|---|---|---|---|---|
| `batch-simple` | Maple Works | Maple Works | Maple Works | Maple Works |
| `batch-joint` | Maple Works | Maple Works | **scan limit** | Maple Works |
| `batch-suffix` | Cedar Works | Cedar Works | Cedar Works | Cedar Works |
| `batch-dotted` | Cedar Works | **scan limit** | **scan limit** | Cedar Works |
| `ticket-suffix` | 0 claims | 0 claims | 0 claims | 0 claims |
| `ticket-dotted` | 0 claims | **1 × `maple-test`** | **1 × `maple-test`** | 0 claims |
| `ticket-compass` | 0 claims | **1 × `maple-test`** | **1 × `maple-test`** | 0 claims |
| `ticket-west` | 1 × `maple-test` | 1 × `maple-test` | 1 × `maple-test` | 1 × `maple-test` |
| `cycle-suffix` | Cedar Works | Cedar Works | Cedar Works | Cedar Works |
| `cycle-dotted` | Cedar Works | **Maple Works** | **Maple Works** | Cedar Works |
| `cycle-compass` | Cedar Works | **Maple Works** | **Maple Works** | Cedar Works |
| `cycle-west` | Maple Works | Maple Works | Maple Works | Maple Works |
| `simple` | Maple Works | Maple Works | Maple Works | Maple Works |
| `joint` | Maple Works | Maple Works | **held** | Maple Works |
| `local-shipping` | Maple Works | **held** | **held** | Maple Works |
| `local-postal` | Maple Works | **held** | **held** | Maple Works |
| `conflicting-postal` | held | held | held | held |
| `location-here` | Maple Works | Maple Works | Maple Works | Maple Works |
| `location-elsewhere` | held | **Maple Works** | **Maple Works** | held |
| `headquarters-here` | Maple Works | Maple Works | Maple Works | Maple Works |
| `headquarters-elsewhere` | held | **Maple Works** | **Maple Works** | held |
| `moved-body` | held | **Maple Works** | **Maple Works** | held |
| `moved-footer` | held | **Maple Works** | **Maple Works** | held |
| `buyer-inside` | Maple Works | Maple Works | Maple Works | Maple Works |
| `buyer-landlord` | held | **Maple Works** | **Maple Works** | held |
| `buyer-footer` | held | **Maple Works** | **Maple Works** | held |
| `physical-output` | Maple Works | Maple Works | Maple Works | Maple Works |
| `simulation-only` | held | **Maple Works** | **Maple Works** | held |

## Root causes of all 16 failures

| Affected probes | Why 026H failed | How the correction addresses the failure |
|---|---|---|
| `joint`, `batch-joint` | The first verb “own” consumed “and operate” as part of its object. No current operator survived. In the batch this spent five attempts on legitimate businesses and stopped. | Resolve the coordinated predicates under a common subject and associate the facility with the operating verb. Both cases now reach Maple on the first attempt. |
| `ticket-dotted`, `cycle-dotted`, `batch-dotted` | Punctuation splitting left three initials in a terminal legal suffix. An earlier active claim for the same business and premises failed to collide. One extra ticket was issued, a protected Maple replaced Cedar, and five protected reads returning synthetic 503s exhausted the batch. | Normalize only supported terminal legal forms, and consult earlier digest spellings for exclusions. The five protected batch entries receive separate holds. Cedar qualifies on the first qualification attempt at listing six. |
| `ticket-compass`, `cycle-compass` | A punctuated compound prefix split into a direction and a new street-name token. A fresh Place ID received an unauthorized claim or displaced Cedar at handoff. | Recognize the compound in street-direction positions before punctuation loss. Preserve direction and street-name boundaries and check earlier stored variants. |
| `local-shipping` | The city check consumed a separate shipping predicate as part of the municipality. | Determine the scope of the locality and evaluate the following predicate separately. Shipping destinations cannot establish an operating site. |
| `local-postal` | After the complete address was matched, the remaining matching state and ZIP were flagged as a second address. | Validate the complete locality and postal components against the already bound site. A partial reference cannot establish premises. The wrong ZIP control stays held. |
| `location-elsewhere`, `headquarters-elsewhere` | Named operating sites were checked for certain nouns such as campus, leaving location and headquarters unverified. A local identity card could support a remote facility. | Check explicit operating-site descriptions against the identified municipality, including named sites following a locative preposition. |
| `moved-body`, `moved-footer` | A separate relocation statement left stale operating copy usable. Boilerplate removal also discarded one of the moves. | Treat attributable relocation of the operating site as contrary evidence before removing secondary content. A move of an unrelated object is a separate event. |
| `buyer-landlord`, `buyer-footer` | A purchasing keyword with a first-person possessive masked the outside party holding exclusive authority. The footer version failed to veto stale affirmative copy. | Identify the party controlling the purchase, including passive assignments. A delegated exclusive right blocks qualification even when a separate internal statement exists. |
| `simulation-only` | The physical object check stopped at a relative clause that denied the facility's physical existence. | Evaluate what the entire clause says about the facility. A virtual-only object cannot establish an operating site. Use of simulation tools at a real site is a separate claim. |

Only `joint` and `batch-joint` changed pass status between the 026G comparison and 026H. All 14 other failures predated 026H. The four six-listing tests now use one attempt each. The two unprotected cases reach Maple first. Both protected batches bypass all five aliases and reach Cedar sixth in the same cycle. In the distinct-direction control, the earlier Northwest and new Northeast listings remain separate. The new `maple-test` listing is the sole legitimate direct ticket claim.

## Implementation and structural controls

### Identity and history

[The shared premises parser](../../services/scoutPremises.js) resolves dotted two-letter prefixes between the number and a street name and suffixes following a numbered street's type. The comparison still includes directional position, street name, street type, building, floor, occupancy type and identifier, locality, state and ZIP. Dotted terminal abbreviations of supported legal designations use the same business-name comparison as the undotted form. Initials within the name remain part of the name.

Raw memberships, prior attempts and operator records keep their original values. Earlier writers could hash a split direction as two letters or as the expanded first direction plus the second letter. They could retain spaced legal initials as well. [Historical eligibility](../../services/scoutHistoricalEligibility.js) looks up the earlier compound business and three-field digest forms for the full business, domain and premises combination, including typed component permutations. A digest can hold work but cannot establish a new candidate or transfer a completion. Identity conflicts, incomplete sites and incompatible known postal extensions continue to require review.

The same canonical comparison feeds discovery protection, ticket summaries, snapshots, lock-protected claims and autonomous selection. Existing transaction lock ordering and admission checks remain in place. Claim and qualification history stay separate from mere discovery membership. No limit, provider rate, eligibility threshold, targeting configuration or schema was changed.

The [new disposable database exercise](../../test/scoutSpellingHistory.test.cjs) introduces eight disputed identities under a new fingerprint. Two have active prior claims, three have legacy attempt digests, two have operator reviews including a digest-only record, and one has an uncertain provider attempt. The summary, snapshot and competing workers returned zero due or claimed. Two fresh processes changed the dependency key and saw zero again. Original work, raw memberships, receipts, holds and usage compared unchanged. Two overlapping searches of an untouched listing received one claim. Distinct building, floor, suite, prefix, suffix and business controls yielded six legitimate claims. Conflicting postal extensions stayed held.

### Evidence

[The statement assessment](../../services/scoutQualificationPolarity.js) retains the source excerpt while evaluating the subject and its coordinated predicates. A trailing object may be shared by a bare verb. Existing objects and subordinate actors remain distinct. Evidence of production must still apply to the identified operator and a physical facility. The assessment checks relocation, relative clauses limiting physical existence and who controls purchasing. It distinguishes delivery destinations from operating locations. Matching partial postal references can corroborate an independently bound premises. They cannot establish identity by themselves.

[First-party identity checks](../../services/scoutIntakeIdentity.js) inspect visible contradictions before dropping secondary page regions. Footers cannot provide affirmative operating or buyer evidence. The statement checks also apply to retained evidence. First-party extraction receives the candidate's identity context. Preparation, replay and materialization verify the original captures. Admission and promotion require current substantive evidence and a v7 business binding. The binding version prevents previously accepted evidence from gaining the new assurance without review. There is no automatic re-evaluation or retry of historical work.

The [new evidence controls](../../test/scoutCompleteClaims.test.cjs) vary the order of coordinated verbs and subjects, the physical object, activity modifiers, legal forms, compass position, city and postal precision, shipping scope, named locations, relocation, internal and delegated purchasing and simulation qualifiers. They combine dotted legal names, compound directions, reordered typed units, inline emphasis, postal text and shipping. Conflicting notices appear in both the body and footer. Semantic replay controls also update the supplied test hash so a changed snapshot alone cannot explain rejection. Other controls preserve the old digest and confirm byte changes fail verification.

## Counts and intermediate failures

| Corrected test group | Distinct passing Node results | Repeated passing executions |
|---|---:|---:|
| All 21 published groups | 733 | 258 |
| 28 new independent scenarios with one nested test each | 56 | 56 |
| Supplemental evidence and identity controls | 123 | 0 |
| Supplemental database history controls | 4 | 0 |
| **Total** | **916** | **314** |

There were **1,230 passing Node executions** and zero failures, skips, cancellations or todos on the tested implementation. The 733 published results also passed before the patch. The published repeats comprise a 16-result subset and second runs of 34, 36, 52, 56 and 64 results. Both earlier 32-scenario runs retained 19 correct handoffs, and both previous 28-scenario runs retained 16. The two new baseline runs each had 24 passing and 32 failing Node results across 28 scenarios. The two corrected runs each had 56 passing Node results. The supplied `review/verify.py` validated both final TAP files together. Baseline, comparison, supplied and exploratory executions are excluded from final totals.

### Fixture disclosure

The supplied independent patch is the only change to the queue test. Original assertions, fixtures and diagnostics remain unchanged. The optional loopback patch was unused. The separate 026G comparison used the same patched queue file. The original 76-result runner excludes the new `Independent 026H` heading so that the [026I runner](../../test/helpers/runScout026I.sh) can execute it twice separately.

The two added synthetic files reuse the local capture and database setup patterns. The initial versions are included under `development/`. I added 22 structural checks after the first focused run, including combined service-area, postal and simulation clauses, indirect purchasing assignments and multiple movement statements. I added the eighth disputed listing with a digest-only operator hold and ordered the snapshot of operator rows for stable comparison. A further 16 checks pair internal authority with external recipients and vary indirect transfers, timing of moves and physical versus virtual status in the body and footer. No data or expected outcomes from the supplied probes changed.

| Development log under `logs/development/` | Passed | Failed | Finding |
|---|---:|---:|---|
| `supplemental-before.tap` | 28 | 58 | The initial controls exposed both evidence failures and an incomplete parse of a valid dotted suffix. The database setup reached only one of two expected initial claims, stopping before its nested checks. |
| `identity.tap` | 45 | 44 | The address and legacy controls passed. Evidence work was still outstanding. |
| `focus-1.tap` | 414 | 0 | Initial focused suite passed. |
| `independent.tap` | 56 | 0 | First complete development pass of the supplied probes. |
| `extra-forms.tap` | 89 | 18 | Additional location, attribution, movement and simulation combinations exposed gaps. |
| `focus-2.tap` | 436 | 0 | Expanded focused controls passed after the refinements. |
| `operator-digest-before.tap` | 0 | 1 | The new digest-only review returned one unauthorized due record and claim. Extending the historical lookup to review identities prevented it. |
| `supplemental.tap` | 111 | 0 | Complete supplemental suite passed. |
| `delegation-before.tap` | 109 | 14 | The first draft still missed indirect delegation to a third party, an adverb modifying a move and additional virtual-only descriptions. |
| `focus-3.tap` | 452 | 0 | Transfer recipients, role assertions and later qualifications now pass the expanded controls. |

A preliminary complete suite with the original role vocabulary and 111 supplemental results is under `logs/development/pre-delegation/`. It used the pre-refinement tree, reconstructed by reversing `development/delegation.patch` on the implementation. This is an additional development run. I ran the full acceptance set afresh after pinning the revised implementation.

## Validation environment and reproducibility

Linux x86-64, Node.js 24.22.3, npm 11.19.1 and disposable PostgreSQL 18.7 from `@embedded-postgres/linux-x64@18.7.0-beta.19`. A local fixture owner creates schemas, seeds history and inspects rows. The new integration cases use [restrictedRuntime](../../test/helpers/scoutOrdinaryIntake.cjs) for application work. It creates a login role `pulseforge_runtime` without superuser, database creation or role creation privileges, revokes public schema creation, grants schema usage and sequence usage and select, and applies the matching [runtime table grants](../../scripts/database/runtime-grants.json). Each setup expects SQLSTATE 42501 for a runtime table-creation attempt. The one-program partial unique index covers every non-revoked program per tenant. Existing standalone tests retain their own local setup. The [transport guard](../../test/helpers/denyExternalProviders.cjs) rejects external DNS, TCP, TLS, HTTP, fetch and UDP. All provider and website operations are synthetic.

The [persistent scheduled exercise](../../test/helpers/scoutInventoryConversion.cjs) races two workers on each day. One wins each cycle. Cedar Works qualifies after five separate holds on day one and Ash Works after a repeated discovery receipt on day two. Distinct businesses, verified prospects, handoffs and commits rise from one to two. The proof joins the decision, prospect, company, fenced successful outcome and handoff by transaction ID. Cumulative mock searches, Hunter and Bouncer counts are `[1,1,1]` then `[1,2,2]`. Two fresh processes replay the scope and another two replay with a successor authority. The usage, attempts, holds, queue, admissions, prospects, handoffs and empty outbound set remain unchanged. The overlapping search and changed dependency checks keep only the separate unit eligible.

### Limits and containment

The tests establish synthetic behavior for supported English statements and New Hampshire address forms. They cannot measure live yield, recover unavailable historical captures or determine production-scale latency. Markup visibility is based on the parsed document and explicit HTML and style markers. Historical digest comparison is limited to supported earlier representations and available identity evidence. Ambiguous or incomplete data requires review. Existing evidence without the current business binding cannot authorize promotion automatically.

No production access, live provider requests, deployment, merge, reactivation, outbound activity, targeting expansion or financial or scan ceiling increases occurred. Revocation of `outbound_0b8d80ce7487fc0e2a1bdbbf`, historical receipts, holds, suppression and the reported $0.2405 in reservations were preserved without querying production.

### Commands

From the extracted archive root, check the saved logs with `sha256sum -c SHA256SUMS` and `python3 -B verify026i.py`. The included `./verify-git.sh /absolute/path/to/clone` reconstructs each tree in a temporary index using a clone containing the review branch. The full commands below are also supplied as `./reproduce.sh`. Run from the extracted archive root as an unprivileged user without production credentials. Repository and package setup need network access. Independent groups ran in parallel on disposable instances, with each repeated pair run sequentially. The reproduction commands run the groups serially.

```bash
set -euo pipefail
evidence=$PWD
echo 'c5f2c62c28459e26f9d0d104a43d8414072c8cfc74f75fd81aa1f99fff944209  SCOUT-P0-026H-independent-review.zip' | sha256sum -c -
echo 'fe902ae8a35c0c0d8bb52b772e0cc86618a3d6ba46e25b09c685137b2358fd16  independent-review.patch' | sha256sum -c -
sha256sum -c SHA256SUMS
sha256sum -c before.SHA256SUMS
(cd review && sha256sum -c SHA256SUMS)
python3 -B review/verify.py
python3 -B verify026i.py
work=$(mktemp -d)
git clone --branch review/scout-p0-026i-fc44e3b7 https://github.com/pulseforgeatmns-ops/pulseforge-leadgen.git "$work/repo"
cd "$work/repo"
base=fc44e3b7e0e5e68a6097c0d8f1f6979858cea9b2
red=2c37011b9ece3997c6dc128a80a7ea5471c0064a
impl=f254021f6ab2b3a24f9b1827082cc76f833e83a7
queue=test/scoutReplenishmentReliabilityQueuePostgres.test.js
git switch --detach "$base"
test "$(git hash-object "$queue")" = 49d4f283ab2eeece1b7b7df9972c000bec5ce03f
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
  for i in 1 2; do
    bash test/helpers/runScout026H.sh independent > "$1/026h-after-$i.tap" 2>&1
    bash test/helpers/runScout026G.sh independent > "$1/026g-after-$i.tap" 2>&1
    bash test/helpers/runScout026F.sh independent > "$1/026f-after-$i.tap" 2>&1
    bash test/helpers/runScout026D.sh independent > "$1/026d-independent-$i.tap" 2>&1
    bash test/helpers/runScout026E.sh independent > "$1/026e-after-$i.tap" 2>&1
  done
}
published "$out"
PYTHONPATH="$evidence" python3 -c 'import sys; from published import publishedH,Path; print(publishedH(Path(sys.argv[1]))["distinct"])' "$out"
git apply --check "$evidence/independent-review.patch"
git apply --index "$evidence/independent-review.patch"
test "$(git hash-object "$queue")" = 5c151eb513504f077186102a35442812dea20573
test "$(git write-tree)" = "$(git rev-parse "$red^{tree}")"
git diff --exit-code "$base" -- services scripts
for i in 1 2; do
  log="$out/026i-before-$i.tap"
  status=0
  node --require ./test/helpers/denyExternalProviders.cjs --test --test-reporter=tap \
    --test-name-pattern='Independent 026H' "$queue" > "$log" 2>&1 || status=$?
  test "$status" -eq 1
  test "$(grep -c '^not ok [0-9]* - Independent 026H ' "$log")" -eq 16
  test "$(grep -c '^ok [0-9]* - Independent 026H ' "$log")" -eq 12
  grep -q '^# skipped 0$' "$log"
done
mkdir "$work/comparison"
git archive bd4b301859c7c44e6eec6a85408a4cbccc70fa82 | tar -x -C "$work/comparison"
ln -s "$PWD/node_modules" "$work/comparison/node_modules"
cp "$queue" "$work/comparison/$queue"
(
  cd "$work/comparison"
  status=0
  node --require ./test/helpers/denyExternalProviders.cjs --test --test-reporter=tap --test-name-pattern='Independent 026H' "$queue" > "$out/026g-comparison.tap" 2>&1 || status=$?
  test "$status" -eq 1
  test "$(grep -c '^ok [0-9]* - Independent 026H ' "$out/026g-comparison.tap")" -eq 14
)
git switch --detach "$red"
git switch --detach "$impl"
git diff --exit-code "$red" HEAD -- "$queue"
published "$out/final"
bash test/helpers/runScout026I.sh supplemental > "$out/final/026i-extra.tap" 2>&1
for i in 1 2; do
  bash test/helpers/runScout026I.sh independent > "$out/final/026i-after-$i.tap" 2>&1
done
grep -HE '^# (tests|pass|fail|cancelled|skipped|todo) ' "$out"/final/*.tap
python3 -B "$evidence/review/verify.py" "$out/final/026i-after-1.tap" "$out/final/026i-after-2.tap"
PYTHONPATH="$evidence" python3 -c 'import sys; from verify026i import calculate,Path; print(calculate(Path(sys.argv[1]))["distinctFinalNodeResults"])' "$out"

```
