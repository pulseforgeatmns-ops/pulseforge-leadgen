# SCOUT-P0-026C inventory conversion review

[Original 026B commit](https://github.com/pulseforgeatmns-ops/pulseforge-leadgen/commit/54b2093046bf19aa39954090260b43a28253c7a3) · [Independent tests alone](https://github.com/pulseforgeatmns-ops/pulseforge-leadgen/commit/6680a98ac1e163f875f51fd35adac6a8f827109c) · [Tested implementation](https://github.com/pulseforgeatmns-ops/pulseforge-leadgen/commit/bd0c22192d3391ad34613ecffeecba231a3e02ca) · [Before and after JSON](scout-p0-026c-results.json)

**Five conflicting Place IDs left the sixth listing eligible in the same cycle.** Cedar Works produced one verified prospect and one internal handoff. Ash Works did the same in the next cycle. The two cycles used one simulated discovery search in total. Each business used one simulated contact lookup and one simulated verification. Worker restart and successor replay added no provider work, prospects, handoffs or outbound items.

All business facts, operator actions, receipts, authorizations and provider responses in these tests are synthetic. The result demonstrates behavior on disposable databases. It does not establish live conversion rates. The [historical investigation](scout-p0-026-zero-inventory.md) still lacks the original per-business rejection receipts, captures, hashes, fences and network errors. Those evidence gaps remain unresolved.

## Independent reproduction

The uploaded ZIP passed all eight integrity checks. Its SHA-256 is `0a22be00d495dbe8c3734261d361a168362f4721a3ce0d7611112de36d51a640`. The SHA-256 of `independent-review.patch` is `133faeb2650b67fc663c90a56ebb9dbc9ea04cc540e17e830c4973fcd6b4ccbf`. Before any service edits, the patch applied cleanly on a separate checkout of `54b2093046bf19aa39954090260b43a28253c7a3`. The fixture bytes matched the test-only commit. Its only change was to [the queue test file](../../test/scoutReplenishmentReliabilityQueuePostgres.test.js). The corrections retain the independent expectations.

| Independent case | Base plus patch | Corrected |
| --- | --- | --- |
| same-id | One failed Maple capture, then one Cedar handoff | Same, repeated ID tried only once |
| different-ids | Five failed Maple captures consumed the scan limit, zero handoffs | Zero Maple captures, only Cedar attempted, one verified handoff |
| prior-review | New ID promoted Maple despite review | No research, admission, lookup or handoff. Scope incomplete |
| in-flight | One ticket due and claimed during capture | Zero due, zero claimed |
| after-failure | One ticket due and claimed after HTTP 503 | Zero due, zero claimed |
| pending-action | One ticket due and claimed while review was pending | Zero due, zero claimed |
| other-buyer | Birch's facility and purchasing evidence promoted Maple | Zero admissions and handoffs |
| other-buyer-pronoun | Birch's first-person statements promoted Maple | Zero admissions and handoffs |
| plain | One verified Maple handoff | One verified Maple handoff |
| floor-care | False premises conflict | One verified Maple handoff |
| building-maintenance | False premises conflict | One verified Maple handoff |
| suite | Detached Suite 29 rejected | Still rejected |

Each row ran in a separate disposable database. The three ticket probes stop at the claim and never execute a follow-up provider action. A first-party capture and its required hash replay are two reads within one successful qualification. All twelve probes reported zero external transport attempts and zero outbound items on both implementations.

## What changed

- [Discovery history](../../services/scoutDiscoveryProtection.js) keeps each Place ID and its canonical ticket key. Multiple IDs sharing a complete normalized name, official host and full local premises, including units, trigger a hold before research. The [cycle](../../services/scoutAutonomousCycle.js) records separate holds without consuming the candidate scan allowance. It retains the page and marks unresolved scope incomplete. No ticket is completed on the strength of a shared field. [Admission](../../services/scoutUnfinishedIntake.js) rechecks after capture under lock.
- [Ticket claims](../../services/scoutCandidateTickets.js), snapshots and [queue counts](../../services/scoutQueueEligibilitySummary.js) use the same eligibility predicate before limiting the results. Tenant 10 discovery pages, membership transfer, autonomous reservations and ticket claims share a transaction lock. Provider calls happen outside the lock. Prior attempts, rejection, operator review, active claims and unresolved aliases remain protected across search fingerprints and dependency changes. The implementation reads existing history without schema changes. Its cost grows with retained history and was not benchmarked at production scale.
- [Evidence selection](../../services/scoutIntakeIdentity.js) checks the full page for premises conflicts and scopes buyer evidence to the business before sentence extraction. [Preparation and replay](../../services/scoutQueueIntake.js) and [materialization](../../services/scoutQueueAdmission.js) keep the original snapshot digest. The evidence hash covers a new binding to queue ID, company, domain and location, checked again at ordinary and autonomous promotion. Ambiguous layouts may hold a legitimate business. Older admissions missing that binding require separate review. No backfill or automatic retry was performed.
- The [additional tests](../../test/scoutInventoryEvidence.test.js) cover neighboring headings, later sentences naming another purchaser, list entries, altered card placement, ordinary service language, real unit conflicts and unit normalization. During development, four supplemental checks exposed remaining issues with standalone headings, second-sentence purchasers, an embedded suite and abbreviated building designators. Those checks now pass.

## Concurrency and conversion

The [conversion fixture](../../test/helpers/scoutInventoryConversion.cjs) varies legal name suffix and address spelling across the five aliases. Each retains its own canonical key and hold. A duplicate discovery page is injected between the two qualifying cycles. In each race one worker replenishes and the other observes the existing claim. Each company, verified prospect, decision, outcome and handoff has the same PostgreSQL transaction ID within its cycle. The two cycles have distinct transaction IDs.

| Cumulative observation | Searches | Contact lookups | Verifications | Distinct companies | Verified prospects | Atomic handoffs |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| First cycle, Cedar | 1 | 1 | 1 | 1 | 1 | 1 |
| Next cycle, Ash | 1 | 2 | 2 | 2 | 2 | 2 |
| Restart and successor replay | 1 | 2 | 2 | 2 | 2 | 2 |

Two [fresh Node processes](../../test/helpers/scoutReplayWorker.cjs) race on another day and again under a synthetic successor authority. Each pair observes one existing claim and one incomplete scope. The fixture compares the ledger, attempts, holds, admissions, queue, prospects, handoffs and empty outbound table to the saved state. A transfer under a new fingerprint includes another alias and a distinct Suite 8. Only Suite 8 is due and claimable. A changed dependency yields no further claims.

## Test accounting

| Suite | Passed | Failed | Skipped |
| --- | ---: | ---: | ---: |
| Existing queue, identity, snapshot and diagnostic checks | 76 | 0 | 0 |
| 026B regressions | 29 | 0 | 0 |
| Ticket unit and PostgreSQL checks | 26 | 0 | 0 |
| Independent review, 12 scenarios with nested groups | 24 | 0 | 0 |
| Additional 026C checks, including the two-cycle fixture | 15 | 0 | 0 |
| **Distinct Node results** | **170** | **0** | **0** |
| Separate repeated-batch rerun, already counted in the 76 | 16 | 0 | 0 |

The original total is 131. Node includes parents and nested tests. No final cancellations or pending tests occurred. The independent baseline had 3 passing and 9 failing scenarios, or 6 passes and 18 failures with nesting, zero skips.

The supplied baseline logs show all 131 existing results passing. In this workspace the unmodified 026B suite passed the 76, 26 ticket checks and 16 repeated results. On two runs the mixed 026B replay hit PostgreSQL lock timeout `55P03` in a cold worker. Its group recorded 24 passes and 2 failures including the parent, with three later checks unreached and zero skips. Moving initial module loading ahead of the scheduler lock resolved that local failure. The lock timeout, provider limits, database constraints and test assertions were retained.

## Reproduce

Use an unprivileged Linux x86-64 user, Node v24.22.3 and npm 11.19.1 in a fresh checkout with no credentials or production settings. Only repository and dependency installation require network access. The [runner](../../test/helpers/runScout026C.sh) checks the PostgreSQL 18.7 binary, requires the expected server major, and preloads the [external transport guard](../../test/helpers/denyExternalProviders.cjs). Disposable servers reported version 18.7.

```bash
set -eu
git clone --branch review/scout-p0-026c-54b20930 https://github.com/pulseforgeatmns-ops/pulseforge-leadgen.git
cd pulseforge-leadgen
git switch --detach bd0c22192d3391ad34613ecffeecba231a3e02ca
npm ci --ignore-scripts --no-audit --no-fund
tools_dir=$(mktemp -d)
npm install --prefix "$tools_dir" --ignore-scripts --no-audit --no-fund @embedded-postgres/linux-x64@18.7.0-beta.19
export SCOUT_PG="$tools_dir/node_modules/@embedded-postgres/linux-x64"
node "$SCOUT_PG/scripts/hydrate-symlinks.js"
bash test/helpers/runScout026C.sh
```

To reproduce the nine failures in the same clone, the last command below should exit 1. The test-only checkout already contains the supplied patch.

```bash
git switch --detach 6680a98ac1e163f875f51fd35adac6a8f827109c
git diff --exit-code 54b2093046bf19aa39954090260b43a28253c7a3 HEAD -- services
export PATH="$SCOUT_PG/native/bin:$PATH"
export LD_LIBRARY_PATH="$SCOUT_PG/native/lib"
export SCOUT_CANDIDATE_REQUIRE_POSTGRES=true MAX_P005_EXPECT_PG_MAJOR=18 MAX_P005_REQUIRE_EXPECTED_PG=1
node --require ./test/helpers/denyExternalProviders.cjs --test --test-reporter=tap \
  --test-name-pattern='SCOUT-P0-026B independent' \
  test/scoutReplenishmentReliabilityQueuePostgres.test.js
```

For the original unpatched validation in this clone, run `git switch --detach 54b2093046bf19aa39954090260b43a28253c7a3` followed by `bash test/helpers/runScout026B.sh review`. That older runner also executes 76 tests on its earlier parent tree.

The fixture owner sets up, seeds and inspects loopback PostgreSQL. It preserves the unique index `acquisition_outbound_one_program` on tenant for every non-revoked program. The [restricted fixture](../../test/helpers/scoutOrdinaryIntake.cjs) creates `pulseforge_runtime LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE`, revokes public schema creation, grants schema usage and sequence usage/select, and applies [repository DML permissions](../../scripts/database/runtime-grants.json) to existing fixture tables. It requires SQLSTATE 42501 for runtime DDL. Autonomous cases and fresh processes use this role. The legacy suites include unit checks and owner-run fixtures.

## Containment

No production access, deployment, merge, reactivation, paid or live provider requests, targeting changes, budget increases, outbound creation or sends occurred. The reported revocation of `outbound_0b8d80ce7487fc0e2a1bdbbf`, receipts, holds and $0.2405 reservations were left untouched and were not independently queried. Further execution requires separate reviewed authority.
