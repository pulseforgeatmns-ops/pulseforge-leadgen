# SCOUT-P0-026B review evidence

[Base c97ef379](https://github.com/pulseforgeatmns-ops/pulseforge-leadgen/commit/c97ef37972fe433382f3616d71f343fa405e5b08) · [Tests on the unchanged implementation](https://github.com/pulseforgeatmns-ops/pulseforge-leadgen/commit/74c34f4deb301b7ee0df79d6867a3deb5911e9c0) · [Tested corrections](https://github.com/pulseforgeatmns-ops/pulseforge-leadgen/commit/6093eb27b424575ededd74f8b5293fb2eda64b4f)

## What the synthetic fixtures establish

All organizations, pages, operator actions, receipts and provider replies below are invented test data. See the [earlier diagnosis](scout-p0-026-zero-inventory.md) for the 19 reported identities. Original rejection receipts, first-party captures, snapshot hashes, claim fences and network errors remain unavailable. These tests cannot establish the historical per-business causes, production eligibility or future yield.

| Case | [Base run](https://github.com/pulseforgeatmns-ops/pulseforge-leadgen/actions/runs/52163148753) | [Corrected run](https://github.com/pulseforgeatmns-ops/pulseforge-leadgen/actions/runs/52170553987) |
| --- | --- | --- |
| A. Crossed directory | 1 admission and 1 simulated Hunter lookup | Identity rejection, 0 admissions, 0 contact operations, 0 handoffs |
| B. Four different Place IDs sharing a domain, name or premises | 4 tickets marked handled after a single admission | 1 handled ticket, 3 unchanged tickets with separate identity holds, scope incomplete |
| C. Renamed blocked Place with another pending search | 1 admission and 1 simulated Hunter lookup | Both tickets preserved, 0 source fetches, 0 admissions, 0 contact operations |
| D. Three prior research attempts and autonomous exhaustion | 1 admission and 1 simulated Hunter lookup | Exhaustion retained, same queue row and notes, 0 source fetches, 0 admissions, 0 contact operations |
| Mixed batch | Stopped on budget exhaustion after processing protected identities | 6 distinct attempts, 3 admissions, 1 unresolved contact, 2 distinct verified prospects and 2 atomic handoffs |

The mixed batch used one simulated search, three simulated Hunter lookups and two simulated Bouncer verifications. Its duplicate page, consecutive cycles, competing workers and fresh Node processes under a successor produced zero additional provider operations, duplicate queue inserts, prospects or handoffs. The test compares the original ledger, protected rows, memberships and checkpoints. It joins company, prospect, decision, outcome and handoff by PostgreSQL transaction ID and verifies zero outbound items. The identity check and mandatory hash replay use separate reads of the original first-party page.

## Review points

* [Premises](../../services/scoutIntakeIdentity.js) must be bound to the business in a visible statement or directly labeled address. [Preparation and replay](../../services/scoutQueueIntake.js) and [materialization](../../services/scoutQueueAdmission.js) use the same evidence check. Missing premises, conflicting units, multiple address blocks, hidden evidence and unrelated labels fail closed. This intentionally holds some legitimate but ambiguous directory layouts.
* [Discovery](../../services/scoutAutonomousCycle.js) retains the prior Place digest and the canonical provider key. A shared field does not complete work. [History reconciliation](../../services/scoutUnfinishedIntake.js) locks exact work across searches, checks operator review and stored research, preserves prior notes, and advances only untouched qualification. Earlier pages without a key need an exact raw provider ID match. Unresolved identities stay held.
* [Ticket scheduling](../../services/scoutCandidateTickets.js) serializes matching provider-backed work for tenant 10 across fingerprints. A listing change, lease expiry or changed dependency cannot confer retry authority. The ordinary ownership, suppression, quarantine, decision and budget checks continue to apply.

## Execution evidence

All disposable servers reported PostgreSQL 18.7. The review ran on GitHub Actions with repository contents limited to read access. The Cloud shell was unavailable. The test-only commit changes the fixture and adds a runner without modifying the six service files.

| Run | Passed | Failed | Skipped |
| --- | ---: | ---: | ---: |
| Original tests on unchanged `c97ef379` | 76 | 0 | 0 |
| Same tests on the corrections with strengthened inputs | 76 | 0 | 0 |
| Repeated batch rerun, included in the preceding 76 | 16 | 0 | 0 |
| New 026B regressions | 29 | 0 | 0 |
| Existing ticket unit and PostgreSQL tests | 26 | 0 | 0 |

Node test counts include parent and nested tests. There were no cancellations or pending tests. The review total is 131 distinct test results. The replay subset and the baseline run are excluded from that sum. The review retains the 76 original test cases. Positive synthetic fixtures now include full addresses and the repository’s canonical key derivation, and the long location-page fixture places the heading next to its address. A separate negative covers a detached heading.

The initial baseline run reported 0 passes, 10 failures and 0 skips across five scenarios, each with its own parent. [First correction](https://github.com/pulseforgeatmns-ops/pulseforge-leadgen/actions/runs/52167943449) passed 12 of 22 new results. Scope exhaustion and the order of provenance and identity checks needed alignment. [Second correction](https://github.com/pulseforgeatmns-ops/pulseforge-leadgen/actions/runs/52168594515) passed 23 of 25 with a hidden-page error and its parent failing. [Expanded run](https://github.com/pulseforgeatmns-ops/pulseforge-leadgen/actions/runs/52168925164) passed 26 of 29. The expiry fixture violated the lease constraint by assigning an expiry to an unclaimed ticket. The fixture now expires only the winning claim and retains the database constraint. No tests were skipped in these runs.

The fixture owner creates a disposable loopback database and applies the queue constraints, checkpoint, ticket and operator-review migrations. The unique index `acquisition_outbound_one_program` remains active for every non-revoked program. The [restricted runtime setup](../../test/helpers/scoutOrdinaryIntake.cjs) creates `pulseforge_runtime LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE`, revokes public schema creation, grants schema and sequence access and applies [repository DML grants](../../scripts/database/runtime-grants.json) to the fixture tables. It requires SQLSTATE 42501 on attempted runtime DDL. Fixture seeding and inspection use the owner connection. The autonomous scenarios and both [fresh workers](../../test/helpers/scoutReplayWorker.cjs) use the restricted role. The older suite also contains unit tests and owner-run fixture tests.

### Reproduce on an isolated Linux x86-64 host

Use an unprivileged account, Node v24.22.3, npm 11.19.1, and no production settings or credentials. The [review workflow](../../.github/workflows/scout-p0-026b-review.yml) is specific to this branch. The [test script](../../test/helpers/runScout026B.sh) checks the PostgreSQL binary, requires PostgreSQL 18 on the server and preloads the [external transport guard](../../test/helpers/denyExternalProviders.cjs). Only installation needs package registry access.

```bash
git clone --branch review/scout-p0-026b-c97ef379 https://github.com/pulseforgeatmns-ops/pulseforge-leadgen.git
cd pulseforge-leadgen
git switch --detach 6093eb27b424575ededd74f8b5293fb2eda64b4f
npm ci --ignore-scripts --no-audit --no-fund
tools_dir=$(mktemp -d)
npm install --prefix "$tools_dir" --ignore-scripts --no-audit --no-fund @embedded-postgres/linux-x64@18.7.0-beta.19
export SCOUT_PG="$tools_dir/node_modules/@embedded-postgres/linux-x64"
node "$SCOUT_PG/scripts/hydrate-symlinks.js"
bash test/helpers/runScout026B.sh review
```

Reproduce the baseline failures separately in the same disposable clone. The last command is expected to exit with status 1.

```bash
git switch --detach 74c34f4deb301b7ee0df79d6867a3deb5911e9c0
bash test/helpers/runScout026B.sh baseline
```

[Database scenarios](../../test/scoutReplenishmentReliabilityQueuePostgres.test.js) · [Synthetic batches](../../test/helpers/scoutPremisesBinding.cjs) · [Three-path identity checks](../../test/scoutPremisesBinding.test.js)

Production was neither queried nor changed. The reported revocation of `outbound_0b8d80ce7487fc0e2a1bdbbf`, historical receipts, holds and $0.2405 in reservations remain outside this review. There was no merge, deployment, reactivation, paid request, budget or targeting change, outbound creation or send. Any later execution requires separate reviewed authority.
