# SCOUT-P0-026O | Pending reviews and purchasing context

**For independent review only.** The change separates review requests for distinct businesses and facilities, serializes duplicates on the same pending identity, and keeps a purchase together with its beneficiary and location. All results below come from synthetic providers and disposable PostgreSQL databases. They do not measure production conversion.

| Revision | Git commit |
|---|---|
| Published 026N | [3e073a9e89c8033af943ab98ed60acce1afb65a4](https://github.com/pulseforgeatmns-ops/pulseforge-leadgen/commit/3e073a9e89c8033af943ab98ed60acce1afb65a4) |
| Initial tests only | [1a597a1160ad35fed2c8202b8646eefd1f88b91a](https://github.com/pulseforgeatmns-ops/pulseforge-leadgen/commit/1a597a1160ad35fed2c8202b8646eefd1f88b91a) |
| Intermediate code | [c5415d9e127db3548f38d435d2054db79dbef50c](https://github.com/pulseforgeatmns-ops/pulseforge-leadgen/commit/c5415d9e127db3548f38d435d2054db79dbef50c) |
| Tested implementation | [06e1de7fecd29224949b78ac8291d7d605243ccd](https://github.com/pulseforgeatmns-ops/pulseforge-leadgen/commit/06e1de7fecd29224949b78ac8291d7d605243ccd) |

The publication on `review/scout-p0-026o-3e073a9e` adds only this report and [the complete result records](scout-p0-026o-results.json). The downloadable evidence identifies the publication revision and its Git tree in `commits.json`.

## Independent results

Both baseline runs reproduced the archived records exactly. Both corrected runs passed the supplied verifier and the full-excerpt checks. The table gives **per-run** measures. Pending actions are summed across 12 otherwise isolated scenarios.

| Measure | Intake base | Intake corrected | Writer base | Writer corrected |
|---|---:|---:|---:|---:|
| Passing scenarios | 18/30 | **30/30** | 7/12 | **12/12** |
| Searches | 30 | 30 | 12 | 12 |
| Qualification attempts | 38 | 32 | 12 | 12 |
| Website reads | 52 | 48 | 24 | 24 |
| Admissions | 14 | 16 | 12 | 12 |
| Hunter / Bouncer operations | 14 / 14 | 16 / 16 | 12 / 12 | 12 / 12 |
| All committed handoffs | 14 | 16 | 4 | 2 |
| Legitimate verified atomic handoffs | 8 | **16** | 2 | **2** |
| Unsupported or lost-review handoffs | 6 | 0 | 2 | 0 |
| Missed eligible handoffs | 6 | 0 | 0 | 0 |
| Exhausted batches | 2 | 0 | 0 | 0 |
| Pending reviews | – | – | 14 | **17** |
| Missing / duplicate pending reviews | – | – | 4 / 1 | 0 / 0 |
| Outbound items / external transport attempts | 0 / 0 | 0 / 0 | 0 / 0 | 0 / 0 |

The 16 intake winners were 14 Maple Works and two Cedar Works. In the writer cases only the unrelated business and unrelated site permitted promotion. The matching writes arrived during simulated verification. Each writer case retained the three incurred usage records and at most one company, prospect, promotion, handoff and success. The verifier checks each requested subject against both the actual pending rows and the identities protected by the historical reader.

## Root causes of the 17 failures

### Four lost actions on a shared domain

The [facility completion path](../../services/scoutFacilityBuyerEvidenceCompletion.js) used a digest of tenant 10 and the lowercased domain. The [standard writer](../../services/scoutCandidateEvidenceLifecycle.js) could return no row for that key. Completion then reported operator review without verifying that the existing action covered the requested business and site.

- In **new-business** and **new-site**, the other subject arrived first. It suppressed the reviewed subject's action, leaving the subject eligible for an incorrect handoff.
- In **reverse-business** and **reverse-site**, the target arrived first. Its own handoff was blocked, but the second business or numbered site silently lost its action. Changing request order changed the missing subject.

The [pending-review implementation](../../services/scoutPendingReview.js) uses the supported candidate or Place key where available. A facility without one receives a tenant-bound review reference derived from the normalized business, official hostname and structured premises. An unresolved observation is kept separate from a numbered address. The original name, domain, location, notes and historical keys remain available. A domain alone cannot establish a request.

Pending equality uses [business profiles](../../services/scoutBusinessIdentity.js) and the existing [site comparator](../../services/scoutPremises.js). This accounts for legal endings, DNS aliases, street spelling and supported site precision. Explicitly different locations, suites, conflicting postal extensions and mismatched premises precision cannot stand in for one another. Incomplete or key-only observations require exact repeat evidence. Distinct provider keys stay separate. A previous facility-only action can acquire its matching ticket reference without losing the original action or queue references. An ambiguous set of matches stops the write.

The [history reader](../../services/scoutHistoricalEligibility.js) includes those additional references in exclusion checks. The original historical business digests, component triples, Place references, incomplete-site holds and aliases remain in effect. An exclusion can still withhold work when the information is insufficient for pending equality. New references do not authorize candidate completion or retry. Completed and exhausted records remain untouched.

### One duplicate action after a lock wait

In **ticket-parallel**, PostgreSQL blocked the second backend as intended. The old lock and duplicate check occupied the same SQL statement. Its snapshot predated the first writer's commit. Both writers returned true and two pending rows survived. A serial request and a competing rollback already behaved correctly.

[Transaction ordering](../../services/scoutReviewOrdering.js) now takes the tenant and identity locks in a separate statement. The next READ COMMITTED statement sees the winner. The writer binds its read and mutation to the transaction ID that owns the locks, checks only pending actions of the right tenant and type, and pins a matching row by ID and original payload. A successful insert must return a single ID for the requested pending payload. A verified duplicate returns the existing ID and `created=false`. A missing return row, conflicting references, stale isolation, absent database, tenant mismatch or more than one applicable pending row prevents a success acknowledgement. Facility completion requires confirmation before reporting `operator_review_required`.

A pool operation checks out one connection for the entire critical section. On a connected PostgreSQL client, a transaction ID assigned by one statement and still present in the next identifies an already-open transaction. Only an idle client starts a writer-owned transaction. A transaction-only query facade must preserve that same database transaction. The writer leaves a caller-owned COMMIT or ROLLBACK to the caller. The [ticket finish callback](../../services/maxOutboundControlLoop.js) runs inside the [ticket store transaction](../../services/scoutCandidateTickets.js). A persistence error unwinds that transaction before it can finalize an unsupported ticket outcome.

| First writer | Second writer | Pending after both | Database observation |
|---|---|---:|---|
| Commits before serial repeat | Returns false | 1 | Existing action seen |
| Commits while second waits | Returns false | 1 | First PID blocks second |
| Rolls back while second waits | Returns true | 1 | First PID blocks second, then its provisional row disappears |

The governed writers use existing PostgreSQL advisory transaction locks and DML grants. No migration or new grant is required. The shared promotion-side locks remain active through the final action check and COMMIT in [queue recovery](../../services/scoutQueueRecovery.js), including [the autonomous path](../../services/scoutAutonomousCycle.js) and the fixed queue where the action store exists. The bounded lock wait respects a shorter caller timeout. The new critical sections contain database work only. Incurred provider operations settle separately.

### Six unsupported purchases

**client-follow**, **client-joined** and **contract-client** allowed an affirmative prefix to survive without the dependent limitation to customers or clients. **remote-follow** even retained both sentences, but evaluated the remote-site limitation separately. In **pair-client** and **pair-remote**, the same errors promoted the first company, displacing the eligible second company. These pairs are included in the six.

[The shared classifier](../../services/scoutQualificationPolarity.js) recognizes dependent phrases, pronouns, quantified contracts and purchases, and elliptical predicates before dividing a claim. It resolves the target on a working copy and retains the original excerpt. [First-party attribution](../../services/scoutIntakeIdentity.js) evaluates the decision subject on that predicate, preserving visible identity checks on the full source. Local restrictions accompany the stored purchase. Other companies, customers, tenants, unresolved beneficiaries and incompatible sites remain ineligible.

Original snapshot bytes, URL checks, replayed quotes, [admission validation](../../services/scoutQueueAdmission.js) and stored evidence checks remain required. Binding version 13 prevents a v12 proof that may have lost a dependent restriction from certifying the purchase. No old proof was rewritten. An older binding requires separately authorized review.

### Six missed purchases

**mixed-service** incorrectly attached a coordinating word to the first purchased object. Its reverse-order control already passed. **hired-company** lost a valid service decision because the cleaner was described as a company. **term-numeric** and **term-period** attached a multi-unit interval to the contract or service. **batch-mixed** and **batch-term** each repeated one such miss five times before reaching the scan limit.

The parser distributes the common decision over coordinated objects, recognizes cleaning firms in hiring context and separates purchase and renewal intervals from the object. A supplier's own offerings, supplies, equipment, software and landlord decisions remain insufficient. The two six-listing batches now use one attempt each. The paired cases withhold Maple before contact resolution and qualify Cedar on attempt two. Eight avoided batch attempts and two additional valid second choices explain the change from 38 to 32 attempts. No scan, pricing, provider, spending or targeting ceiling changed.

The first implementation exposed a second cause in **hired-company**. The service task passed the source and site-aware checks. The preliminary queue and rationale checks reclassified it without a site, so the destination failed the site comparison. The final change keeps a generic physical destination as context at that stage. It cannot establish purchasing authority on its own. A buyer still needs a bound speaker and matching premises for the hiring decision. The targeted database replay recorded one attempt, two reads and one verified internal handoff.

### Where the checks apply

- [Ticket processing](../../services/maxOutboundControlLoop.js) passes its pending action to the [ticket](../../services/scoutCandidateTickets.js) completion transaction. The standard writer uses that transaction. A missing confirmation throws before completion. The facility path requires the returned pending ID and a boolean outcome before reporting operator review.
- [Autonomous confirmation](../../services/scoutAutonomousCycle.js) locks candidate references and premises, then reads current exclusion history. [Fixed-queue confirmation](../../services/scoutReviewOrdering.js) covers the queue, approved slot and discovery references before reading the action store. These checks protect the final [internal promotion transaction](../../services/scoutQueueRecovery.js). The existing fixed-queue compatibility path for installations without the action table is unchanged.
- [Queue hygiene](../../utils/scoutUnenrichedQueueHygiene.js), [qualification](../../services/acquisitionFacilityBuyerQualification.js), [intake and replay](../../services/scoutQueueIntake.js) and admission consume the shared classification. Only the parsing copy removes a recognized cadence or resolves a dependent target. The stored excerpt still carries the supporting words and applicable restrictions.

## Regression accounting

| Final selection | Distinct Node results | Executions |
|---|---:|---:|
| Unchanged published groups through 026N | 2,048 | 2,732 |
| Independent intake, 30 scenarios with nested checks, twice | 60 | 120 |
| Independent writer, 12 scenarios with nested checks, twice | 24 | 48 |
| Added purchasing and queue controls | 152 | 152 |
| Added pending review controls, 36 cases and one enclosing test | 37 | 37 |
| **Total** | **2,321** | **3,089** |

Zero final failures, cancellations, skips or TODOs. The 42 independent scenarios are counted once each for the acceptance ledger. Each also has a nested check in Node's counts. The prior publication repeats some original results and runs its independent selections twice. The archive verifier compares all 44 historical TAP groups by name and result count, excludes the repeated groups from the distinct total, and checks provider, inventory and transaction observations. It separately compares all 42 base diagnostics with the review archive and each corrected run with its repeat. Development runs are excluded from this total.

The [new purchasing tests](../../test/scoutPurchaseContext.test.cjs) check dependent restrictions across sentences, clauses and paragraphs, service order, frequency, supplies, sellers, tenants and customers. They verify raw classification, supported evidence, replay, materialization, unmodified quotations and rejection of tampered content. The final eight compare preliminary indexing with the stricter premises-bound decision. Of 152 checks, 73 passed and 79 failed on the unchanged services.

The [new database controls](../../test/scoutPendingReview.test.cjs) cover both writing paths, creation order, historical aliases, references, unresolved identities, caller ownership of transactions, failed persistence and independent subjects. On base, nine of 36 subcases passed and 27 failed. All 36 now pass. Eight races observed a wait with the expected blocking PID before committing or rolling back. The waiting writer created the pending action after rollback and reused it after commit. Three controls proceeded while a different tenant, business or site was locked. A deliberately shortened timeout produced SQLSTATE 55P03 as asserted. The 17 [promotion ordering tests](../../test/helpers/scoutReviewOrdering.cjs) also retained all 34 passing results. The ledger records the observed backends. Their process IDs are local to a given test run.

The [persistent inventory test](../../test/helpers/scoutInventoryConversion.cjs) ran two workers per day in one database. Each day one worker replenished and the other saw an existing claim. Five conflicting identities kept separate holds. The totals for verified prospects, distinct businesses, matching internal handoffs and transactions were each one after day one and two after day two. The test joins companies, verified prospects, decisions, outcomes and handoffs by PostgreSQL transaction ID. Cumulative discovery, Hunter and Bouncer calls went from 1/1/1 to 1/2/2. Replay, two restarted worker processes, a new synthetic authority, a different fingerprint and changed dependencies added no provider operation, prospect or handoff. A distinct suite remained claimable. The prior 026M protections also retained zero protected attempts, protected contact operations and unauthorized claims.

## Environment and integrity

- Linux x86-64, Node 24.22.3, npm 11.19.1, Python 3.12.14 and PostgreSQL 18.7 from `@embedded-postgres/linux-x64@18.7.0-beta.19`. The supplied evidence used Node 24.24.0. This reproduction reused installed dependencies with the unchanged lockfile.
- A disposable cluster owner prepared the schema and fixtures and observed committed state. The application ran as `pulseforge_runtime` with LOGIN, NOSUPERUSER, NOCREATEDB and NOCREATEROLE. The queue fixture revokes public schema creation, grants schema usage and sequence usage/select, applies the [runtime grants](../../scripts/database/runtime-grants.json) to existing tables and requires CREATE TABLE to fail with 42501. The one-program unique index `acquisition_outbound_one_program` remains in the integration schema. The additional writer fixture isolates the action table. The [transport guard](../../test/helpers/denyExternalProviders.cjs) disallows external network operations. Search, website, Hunter and Bouncer responses were synthetic.
- The input `SCOUT-P0-026N-independent-review.zip` matched SHA-256 `84f5e02e09691629c5d987b3afe5020ec802e7fe0bfddad46f8fddc9fdded0cc`. All 34 manifest checks, all 34 source blobs and the supplied archive verifier passed. Original queue blob `5c151eb513504f077186102a35442812dea20573`. Applying the original intake and writer patches in sequence at zero fuzz to separate copies yielded `d8692f0619c0803318c76d16ca207d0bee8e599f` and `b65f33b5bdc0ab64eb373acd0d7464fdf114fded`. [The runner](../../test/helpers/runScout026O.sh) checks their digests and both generated blobs.
- The supplied loopback-only PostgreSQL helper patch was confined to disposable exports. Blob comparison covered 2,395 files on base and 2,401 on the correction. Only the helper differed. No supplied fixture, historical assertion, original queue file, production grant or shipping test harness changed. The two new stored patch files retain the single space required on a blank context line. Whitespace verification excludes those two files and checks them separately by byte comparison and reconstructed trees.
- The baseline logs were hashed before service edits. The first 026O implementation was tested separately. The execution notes below and `development/README.md` in the ZIP distinguish each intermediate failure and fixture adjustment.

## Limits and containment

The parser recognizes supported first-party decisions and explicit dependents. An unresolvable speaker or site is insufficient. The test suite cannot establish coverage of every wording. The pending-action protocol relies on cooperating writers taking database transaction locks under READ COMMITTED. It does not enforce uniqueness against unrelated direct SQL bypassing the protocol. It checks pending rows of the tenant and action type. Production row counts, latency, historical captures and exact historical losses remain unverified. No schema migration was made.

No production access, writes, deployment, merge, reactivation, live provider calls, outbound operations, expanded targeting or increased ceilings. Revocation, historical evidence and receipts, suppression, quarantine, holds and the reported $0.2405 in reservations were untouched. No live balance was queried. Scout #1072 remains open.

## Development history and fixture disclosures

The input archive, queue test, historical suites, independent patches, runner and verifier stayed unchanged. Development patches in the evidence ZIP start at the test-only commit and apply in the order listed in `development/phases`. Their Git tree IDs are recorded alongside them. Counts below include enclosing Node results unless described as scenarios.

| Stage | Result and action |
|---|---|
| Before service edits | 2,048 prior results passed. Each supplied repeat reproduced 12 intake failures and five writer failures. The frozen manifest covers all 44 baseline files. |
| New tests against base | 69 of 144 purchasing results and nine of 32 writer results passed. The writer had 22 failed cases and a failed parent. An extra teardown failure closed the server before the pool. |
| First parsing change | The supplied source check passed. The focused set passed 1,259 of 1,272. Eight failures concerned a restriction with an intervening exclusivity modifier. Five concerned a restriction with a copula being read as another business. |
| Restriction parsing | All 1,272 focused checks and the source check passed after resolving the target before attribution. |
| First writer change | All 31 writer cases passed, but the enclosing test still failed during cleanup with a connection termination. The new fixture now closes the runtime pool before stopping its disposable server. With that correction base still passed nine of 32, with the same child outcomes. The writer change passed 32 of 32, 24 of 24 supplied writer results and 34 of 34 prior ordering results. |
| Reference controls | Five added checks brought the writer count to 37. Base passed nine. The first change passed 32. Four failed cases concerned a direct candidate key, a discovery Place digest, conflicting Place observations and multiple queue references. The parent also failed. Retaining stable references and refusing contradictory inputs brought this set to 37 of 37. |
| Intermediate commit `c5415d9e` | Source checks passed. Intake passed 29 of 30, with one eligible miss at the preliminary queue gate. The unchanged runner exited on that first corrected-mode failure. Its next three suites and the subsequent 026N supplemental command in the same group did not execute in this intermediate run. Other groups passed 2,557 historical executions and the initial 181 added results. The partial run is kept outside the acceptance totals. |
| Queue controls | Eight new checks raised the purchase count to 152. Base passed 73. The intermediate code passed 148, missing four unbound destination controls. After the correction the targeted case passed both Node results and the focused set passed 1,280 of 1,280. |
| Complete rerun | All selections were executed again from the revised implementation export. No intermediate result was substituted for the final runs. |

The new writer fixture's cleanup order and the additions above were the only changes to newly authored cases. The reviewer patch instruments its own temporary queue copy, including the action table, aliases and concurrency observations. Both the original and generated files are in the ZIP. The pre-existing wired-in test providers use deterministic synthetic data. No diagnostic bypass is compiled into the product.

A preliminary grants inspection assumed an array for a non-array JSON entry and raised a TypeError. The inspection was repeated with an array guard. It did not change grants, fixtures or execution. A command helper for two replay groups was initially unavailable before the generating task returned. No process launched in that attempt. The groups were started with the same command list after restoring the helper.

An informal status check tried to count a TAP group before its closing totals had been written and raised a missing-field error. The acceptance verifier reads only complete runs. An isolated check of the export file list initially omitted the HEAD variable. It succeeded with the revision specified.

The separate `replay-development.sh` check reconstructed all eight intermediate trees from patches. It matched the test names and outcomes of all 16 development TAP files, including intentional failures, and both source JSON files byte for byte. See `logs/reconstruction`. Neither this replay nor the partial intermediate run contributes to the final count.

## Before and after by scenario

### Scheduled intake

Numbers in parentheses give attempts, website reads, Hunter operations and Bouncer operations. Bold marks failed base scenarios. Each result occurred twice.

| Case | First-party statement | Base | Corrected |
|---|---|---|---|
| local-base | We purchase cleaning services for our Manchester facility. | Maple Works (1/2/1/1) | Maple Works (1/2/1/1) |
| client-base | We purchase cleaning services for our customers. | Held (1/1/0/0) | Held (1/1/0/0) |
| client-follow | We purchase cleaning services. We do so only for our customers. | **Maple Works (1/2/1/1)** | Held (1/1/0/0) |
| client-joined | We purchase cleaning services, but we do so only for our customers. | **Maple Works (1/2/1/1)** | Held (1/1/0/0) |
| remote-follow | We purchase cleaning services. We do so only for our Dover facility. | **Maple Works (1/2/1/1)** | Held (1/1/0/0) |
| local-follow | We purchase cleaning services. We do so only for our Manchester facility. | Maple Works (1/2/1/1) | Maple Works (1/2/1/1) |
| contract-client | We hire janitorial contractors. All of these contracts are for our clients. | **Maple Works (1/2/1/1)** | Held (1/1/0/0) |
| scope-previous | We purchase cleaning services. This is solely for our tenants. | Held (1/1/0/0) | Held (1/1/0/0) |
| contract-site | We hire janitorial contractors. All of these contracts are for our Manchester facility. | Maple Works (1/2/1/1) | Maple Works (1/2/1/1) |
| product-base | We purchase cleaning equipment and supplies. | Held (1/1/0/0) | Held (1/1/0/0) |
| product-bundle | We purchase equipment and cleaning services software. | Held (1/1/0/0) | Held (1/1/0/0) |
| product-supplier | We purchase supplies from a company that sells equipment and cleaning services. | Held (1/1/0/0) | Held (1/1/0/0) |
| supplier-mixed | We purchase office supplies and sell cleaning services. | Held (1/1/0/0) | Held (1/1/0/0) |
| separate-provider | We buy office supplies and our landlord purchases janitorial services. | Held (1/1/0/0) | Held (1/1/0/0) |
| mixed-base | We purchase cleaning supplies and janitorial services. | Maple Works (1/2/1/1) | Maple Works (1/2/1/1) |
| mixed-service | We purchase both janitorial services and cleaning supplies. | **Held (1/1/0/0)** | Maple Works (1/2/1/1) |
| mixed-goods | We purchase both cleaning supplies and janitorial services. | Maple Works (1/2/1/1) | Maple Works (1/2/1/1) |
| single-vendor | We hire a local contractor to clean our facility. | Maple Works (1/2/1/1) | Maple Works (1/2/1/1) |
| hired-company | We hire a local cleaning company to clean our facility. | **Held (1/1/0/0)** | Maple Works (1/2/1/1) |
| hired-client | We hire a local cleaning company to clean our clients’ facilities. | Held (1/1/0/0) | Held (1/1/0/0) |
| term-base | We renew our janitorial contract every year. | Maple Works (1/2/1/1) | Maple Works (1/2/1/1) |
| term-numeric | We renew our janitorial contract every two years. | **Held (1/1/0/0)** | Maple Works (1/2/1/1) |
| term-period | We purchase commercial cleaning services every three months. | **Held (1/1/0/0)** | Maple Works (1/2/1/1) |
| term-annual | We purchase commercial cleaning services once a year. | Maple Works (1/2/1/1) | Maple Works (1/2/1/1) |
| term-equipment | We purchase cleaning equipment every three months. | Held (1/1/0/0) | Held (1/1/0/0) |
| term-negative | We do not purchase commercial cleaning services. | Held (1/1/0/0) | Held (1/1/0/0) |
| batch-term | We purchase commercial cleaning services every three months. | **Scan limit (5/5/0/0)** | Maple Works (1/2/1/1) |
| batch-mixed | We purchase both janitorial services and cleaning supplies. | **Scan limit (5/5/0/0)** | Maple Works (1/2/1/1) |
| pair-client | We purchase cleaning services. We do so only for our customers. | **Maple Works (1/2/1/1)** | Cedar Works (2/3/1/1) |
| pair-remote | We purchase cleaning services, but we do so only for our Dover facility. | **Maple Works (1/2/1/1)** | Cedar Works (2/3/1/1) |

### Pending actions during verification

A is the reviewed business. B is another business on the same domain. C is A at a different numbered site. D has another domain. Each cell lists pending requests, protected identities and committed handoffs, in that order. Both runs agree.

| Case | Request order | Base | Corrected |
|---|---|---|---|
| one-matching | A | A / A / 0 | A / A / 0 |
| other-business-only | B | B / B / 1 | B / B / 1 |
| other-site-only | C | C / C / 1 | C / C / 1 |
| repeat-exact | A, A | A / A / 0 | A / A / 0 |
| new-business | B, A | **B / B / 1** | A, B / A, B / 0 |
| new-site | C, A | **C / C / 1** | A, C / A, C / 0 |
| reverse-business | A, B | **A / A / 0** | A, B / A, B / 0 |
| reverse-site | A, C | **A / A / 0** | A, C / A, C / 0 |
| different-domains | D, A | A, D / A, D / 0 | A, D / A, D / 0 |
| ticket-serial | SERIAL | A / A / 0 | A / A / 0 |
| ticket-parallel | RACE | **A, A / A / 0** | A / A / 0 |
| ticket-rollback | ROLLBACK | A / A / 0 | A / A / 0 |

### Additional concurrent writers

PostgreSQL observed the blocking backend before the test released it. Each row reports pending actions after completion. The two creation flags are those returned by the ticket writer. A dash indicates a facility call, which reports its hold after confirming the action ID. A rolled-back creation is provisional. Independent cases use a separate tenant, business or site.

| Case | Waiting PID | Blocking PID | First created | Second created | Pending |
|---|---:|---:|---|---|---:|
| ticket ticket commit | 521162 | 521228 | true | false | 1 |
| ticket ticket rollback | 521162 | 521228 | true | true | 1 |
| facility alias commit | 521162 | 521228 | – | – | 1 |
| facility alias rollback | 521162 | 521228 | – | – | 1 |
| facility ticket commit | 521162 | 521228 | – | false | 1 |
| facility ticket rollback | 521162 | 521228 | – | true | 1 |
| ticket facility commit | 521162 | 521228 | true | – | 1 |
| ticket facility rollback | 521162 | 521228 | true | – | 1 |
| independent tenant | – | – | true | true | 2 |
| independent site | – | – | – | – | 2 |
| independent other | – | – | – | – | 2 |

## Reproduction

Run the following from the extracted evidence directory with Bash on a clean, unprivileged Linux x86-64 machine. The ZIP includes this script as `reproduce.sh`. Git and npm access are for setup only. Use no application credentials. The original run used parallel groups of the same published selections from independent exports, with the unmodified reviewer runner in both modes. The serial replay below uses the aggregate 026N command. The file `execution.json` preserves the parallel commands.

For offline review alone, run the verification commands through `python3 -B verify026o.py` in the extracted directory. To check the incremental bundle and reconstruct the four commit trees and development trees, run `./verify-git.sh /path/to/clone` in that directory with a clone containing the published review commits.

```bash
#!/usr/bin/env bash
# Linux x64 with Git, patch, tar, Python 3, npm and Node 24. No application credentials.
set -euo pipefail
evidence=$PWD
sha256sum -c SHA256SUMS
sha256sum -c before.SHA256SUMS
echo '84f5e02e09691629c5d987b3afe5020ec802e7fe0bfddad46f8fddc9fdded0cc  SCOUT-P0-026N-independent-review.zip' |sha256sum -c -
(cd review; sha256sum -c SHA256SUMS; python3 -B verify.py)
python3 -B verify026o.py
base=3e073a9e89c8033af943ab98ed60acce1afb65a4
impl=$(python3 -B -c 'import json;print(json.load(open("commits.json"))["implementation"])')
work=$(mktemp -d)
echo "Disposable work and logs at $work"
git clone --branch review/scout-p0-026o-3e073a9e https://github.com/pulseforgeatmns-ops/pulseforge-leadgen.git "$work/repo"
./verify-git.sh "$work/repo"
cd "$work/repo"
git switch --detach "$base"
test "$(git rev-parse HEAD)" = "$base"
test ! -e .env
queue=test/scoutReplenishmentReliabilityQueuePostgres.test.js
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
stage() {
  mkdir "$work/$2"
  git -C "$work/repo" archive "$1" | tar x -C "$work/$2"
  cd "$work/$2"
  ln -s "$work/repo/node_modules" node_modules
  git apply --check "$evidence/review/loopback-only.patch"
  git apply "$evidence/review/loopback-only.patch"
  test "$(git hash-object "$queue")" = 5c151eb513504f077186102a35442812dea20573
}
stage "$base" baseline
bash test/helpers/runScout026N.sh all > "$out/published.tap" 2>&1
bash "$evidence/review/run-review.sh" baseline "$out/independent" > "$out/baseline.log" 2>&1
PYTHONPATH="$evidence" python3 -B -c 'import sys;from verify026o import *;print(before(Path(sys.argv[1]))["published"]["distinct"])' "$out"
stage "$impl" corrected
(cd "$work/repo" && python3 -B "$evidence/check-source-trees.py" "$work/baseline" "$work/corrected" "$impl")
bash test/helpers/runScout026N.sh all > "$out/final/published.tap" 2>&1
bash "$evidence/review/run-review.sh" corrected "$out/final/independent" > "$out/final/corrected.log" 2>&1
bash test/helpers/runScout026O.sh supplemental > "$out/final/026o-extra.tap" 2>&1
PYTHONPATH="$evidence" python3 -B -c 'import sys;from verify026o import *;print("Distinct passing results",calculate(Path(sys.argv[1]))["finalDistinct"])' "$out"
```
