# SCOUT-P0-026P • Qualification and durable operator review

**Review candidate only.** The corrected implementation passed all 40 scheduled cases in each of four fresh trials. Both runs of the supplied verifier accepted their two trials. In each trial 20 verified handoffs committed, with zero wrong handoffs, missed eligible cases, lost references, exhausted batches, external transports or outbound items. Scout #1072 remains open.

## Revisions

| Role | Commit |
|---|---|
| Published 026O base | [`627dafdba2a9f88fa372a456a8f5f221a143eec9`](https://github.com/pulseforgeatmns-ops/pulseforge-leadgen/commit/627dafdba2a9f88fa372a456a8f5f221a143eec9) |
| Tests and reviewer patches only | [`71d11d67fbf2eaa729478b183a301a9365cb4989`](https://github.com/pulseforgeatmns-ops/pulseforge-leadgen/commit/71d11d67fbf2eaa729478b183a301a9365cb4989) |
| Intermediate implementation, failed canonical check | [`2fa8d1824df70c754ec851ed66821145f2dbe517`](https://github.com/pulseforgeatmns-ops/pulseforge-leadgen/commit/2fa8d1824df70c754ec851ed66821145f2dbe517) |
| Tested implementation | [`840fe77ab67e49b04d92d2dcf18e0000630ec138`](https://github.com/pulseforgeatmns-ops/pulseforge-leadgen/commit/840fe77ab67e49b04d92d2dcf18e0000630ec138) |

The isolated branch is `review/scout-p0-026p-627dafdb`. Its publication commit adds only this report and the [machine-readable evidence](scout-p0-026p-results.json). The evidence ZIP gives the publication ID, tree and all parent IDs in `commits.json`. All observations are synthetic. The cases target known failures and cannot measure expected production yield.

## Measurements per trial

The base passed two unchanged full runs. Its independent baseline matched the supplied records in both trials, including the source observations. The pairs count as wrong winners when the first business displaced a legitimate second business. The nine misses count only eligible cases that ended without any handoff.

| Metric | 026O intake | Corrected intake | 026O writer | Corrected writer |
|---|---:|---:|---:|---:|
| Scenarios passed | 13/28 | 28/28 | 4/12 | 12/12 |
| Searches | 28 | 28 | 12 | 12 |
| Qualification attempts | 36 | 30 | 12 | 12 |
| Website reads | 48 | 46 | 24 | 24 |
| Admissions | 11 | 16 | 12 | 12 |
| Synthetic Hunter calls | 11 | 16 | 12 | 12 |
| Synthetic Bouncer calls | 11 | 16 | 12 | 12 |
| Legitimate verified handoffs | 5 | 16 | 4 | 4 |
| Incorrect handoffs | 6 | 0 | 5 | 0 |
| Eligible cases with no handoff | 9 | 0 | 0 | 0 |
| Exhausted batches | 2 | 0 | 0 | 0 |
| Lost stable references | — | — | 9 | 0 |
| Pending actions / observations | — | — | 12 / 14 | 12 / 14 |
| External transports / outbound items | 0 / 0 | 0 / 0 | 0 / 0 | 0 / 0 |

Intake produced 14 Maple Works and two Cedar Works handoffs. Both six-listing cases qualified the first eligible listing in one attempt. Each paired case withheld the unsupported first listing, then reached Cedar Works during the same cycle. Each pair used two attempts and one contact search. Eight matching writer cases were held and all four unrelated cases progressed. The writer runs retained all 12 sets of provider receipts, including the eight late holds. No scan, cost, discovery or contact ceiling changed.

## Execution paths and causes

### The pending review lost its connection to earlier work

The scheduled worker starts verification. During synthetic verification, a separate restricted writer reads an exhausted facility observation from the queue. The original facility projection selected only a few direct fields. It removed nested identities before the pending action was even built. The action existed and the writer returned `operator_review_required`, but the history query could no longer find the protected reference after a change of business name, site and host. On repeat the second queue reference survived while the new stable reference disappeared. Five lost matches allowed promotion. In three other cases the worker correctly promoted an unrelated subject while the original subject lost protection. The combined receipt lost two keys, yielding nine missing references in eight scenarios.

[Review references](../../services/scoutReviewReferences.js) now parses the supported record and discovery fields for the lifecycle package, facility completion, historical holds and pending actions. A raw Place ID supplies its hash and a checkable candidate key at write time. Opaque digests remain exclusions. Contradictory raw IDs, hashes, ticket keys, malformed receipts or inconsistent tenant declarations fail closed. This cannot prove the relationship of two opaque identifiers from unrelated sources. A co-recorded pair retains both vetoes without granting ownership or allowing retries.

Pending consolidation still requires the same tenant, action kind, organization and precise premises, or a strict unresolved repeat. Conflicting tickets or places remain separate. The writer keeps the original payload and adds missing vetoes and queue references. The history reader supplies those same keys to review ordering. Existing transaction-scoped locks precede a fresh read and an exact pending-row update or insert. A committed matching action blocks the final handoff. A rollback leaves no pending action. Prior verification costs remain recorded. The new tests observe six blocking relationships between distinct PostgreSQL backends and exercise both commit and rollback.

### The purchaser changed when the statement was split

The original [interpreter](../../services/scoutQualificationPolarity.js) extracted an affirmative purchase before it evaluated a passive delivery destination or a resumed purchase. The capture still contained both sentences. The shortened decision traveled through replay, admission, verification and a transactionally valid but unsupported promotion. Two local controls, provided-local and buy-local, also passed with truncated quotes. Both now retain the entire restriction.

Continuation recognition now precedes splitting. The interpreter keeps the original excerpt and evaluates a parsing copy that separates recurring intervals, the actor, action, service, direction and beneficiaries. It resolves limiting modifiers and the destination against the same speaker and premises. Polarity and exclusion checks still apply. Counted intervals, minimum frequencies and weekday schedules no longer turn a service into an unrecognized noun phrase. Payment has to assign a contractor a cleaning task at the buyer's premises. The negative controls cover customers, another branch, resale, products, equipment, suppliers, landlords, denials and unresolved destinations. This is a bounded language grammar. New wording still requires evidence and can be withheld if the attribution cannot be established.

### The source passed but the queue dropped the premises

For `hire-company`, the scoped classifier and replay returned the operating statement and the full hiring statement. Both survived the business evidence marker and normalization. Mission mismatch returned null. The unscoped raw and normalized checks both failed, so paid verification was deferred and preliminary qualification stopped before admission. The intermediate implementation fixed that gate but a second unscoped read of the persisted decision still rolled back promotion after verification in three scenarios.

The queue now supplies the canonical name and location to raw and normalized evaluation, preliminary checks, paid-verification deferral, targeting rationale and the final read of the just-persisted decision. Reuse at that read requires agreement on queue, tenant, decision, prospect and company. The source text cannot declare its own subject. A subjectless diagnostic can inspect generic evidence but cannot authorize a governed handoff. The reviewer's optional observer deliberately invokes two additional unscoped checks. Those remain false for this example while the real bound deferral returns null. See the gate TAP traces and the extra synthetic reread in `logs/context-check.json`.

Admission still verifies original source hashes, business association, identity, dates, tenant and authority. The immutable business binding moved from v13 to v14. Earlier proofs do not acquire the new meaning automatically. There is no retroactive rewrite, inferred missing evidence or new retry permission. Discovery membership alone cannot override unfinished-stage eligibility, prior attempts, ownership, suppression or holds.

## Complete scenario ledger

Each line shows the actual path up to the outcome. Counts are qualification attempts, website reads and admissions, in that order. The writer rows also show preserved stable identifiers. The JSON includes expected and observed winners, rejection codes, usage, full source classifications, verification and transaction evidence for all 40 cases.

### Intake

| Scenario | Base path | Corrected path | First incorrect decision on base |
|---|---|---|---|
| `scope-control` | 1/1/0 → insufficient_verified → scope_exhausted | 1/1/0 → insufficient_verified → scope_exhausted | Control passed |
| `site-control` | 1/2/1 → Maple Works | 1/2/1 → Maple Works | Control passed |
| `provided-client` | 1/2/1 → Maple Works | 1/1/0 → insufficient_verified → scope_exhausted | The clause splitter detached the passive delivery destination. Extraction retained the purchase without the beneficiary restriction. |
| `provided-remote` | 1/2/1 → Maple Works | 1/1/0 → insufficient_verified → scope_exhausted | The clause splitter detached the passive delivery destination. Extraction retained the purchase without the beneficiary restriction. |
| `provided-local` | 1/2/1 → Maple Works | 1/2/1 → Maple Works | Correct winner, but extraction lost part of the restriction. The corrected proof retains the full excerpt. |
| `pronoun-client` | 1/1/0 → insufficient_verified → scope_exhausted | 1/1/0 → insufficient_verified → scope_exhausted | Control passed |
| `pronoun-remote` | 1/1/0 → insufficient_verified → scope_exhausted | 1/1/0 → insufficient_verified → scope_exhausted | Control passed |
| `pronoun-local` | 1/1/0 → insufficient_verified → scope_exhausted | 1/2/1 → Maple Works | The site matcher included the trailing exclusivity modifier in the municipality and facility complement, losing the local decision. |
| `buy-client` | 1/2/1 → Maple Works | 1/1/0 → insufficient_verified → scope_exhausted | The continuation test treated the resumed purchase with a pronoun object as a new decision. Only the unqualified first sentence became evidence. |
| `buy-remote` | 1/2/1 → Maple Works | 1/1/0 → insufficient_verified → scope_exhausted | The continuation test treated the resumed purchase with a pronoun object as a new decision. Only the unqualified first sentence became evidence. |
| `buy-local` | 1/2/1 → Maple Works | 1/2/1 → Maple Works | Correct winner, but extraction lost part of the restriction. The corrected proof retains the full excerpt. |
| `exclude-local` | 1/1/0 → intake_identity → scope_exhausted | 1/1/0 → intake_identity → scope_exhausted | Control passed |
| `resale` | 1/1/0 → insufficient_verified → scope_exhausted | 1/1/0 → insufficient_verified → scope_exhausted | Control passed |
| `cadence-month` | 1/2/1 → Maple Works | 1/2/1 → Maple Works | Control passed |
| `cadence-monthly` | 1/1/0 → insufficient_verified → scope_exhausted | 1/2/1 → Maple Works | The cadence parser handled a counted calendar period but left the counted frequency adverb attached to the purchased service. |
| `cadence-minimum` | 1/1/0 → insufficient_verified → scope_exhausted | 1/2/1 → Maple Works | The cadence parser left the lower-bound modifier inside the purchased object. |
| `cadence-day` | 1/1/0 → insufficient_verified → scope_exhausted | 1/2/1 → Maple Works | The interval parser did not separate a calendar-day recurrence from the service noun. |
| `cadence-weekdays` | 1/1/0 → insufficient_verified → scope_exhausted | 1/2/1 → Maple Works | The interval parser did not separate a calendar-day recurrence from the service noun. |
| `cadence-numeric` | 1/2/1 → Maple Works | 1/2/1 → Maple Works | Control passed |
| `pay-contractor` | 1/1/0 → insufficient_verified → scope_exhausted | 1/2/1 → Maple Works | The active decision grammar omitted payment for contractor work. The site-bound cleaning task never became a service decision. |
| `hire-company` | 1/2/0 → preliminary → scope_exhausted | 1/2/1 → Maple Works | The scoped source evidence passed replay. The preliminary paid-verification gate evaluated raw and normalized notes without the business and premises and deferred the candidate. |
| `cadence-product` | 1/1/0 → insufficient_verified → scope_exhausted | 1/1/0 → insufficient_verified → scope_exhausted | Control passed |
| `pay-client` | 1/1/0 → insufficient_verified → scope_exhausted | 1/1/0 → insufficient_verified → scope_exhausted | Control passed |
| `cadence-negated` | 1/1/0 → intake_identity → scope_exhausted | 1/1/0 → intake_identity → scope_exhausted | Control passed |
| `batch-monthly` | 5/5/0 → insufficient_verified → candidate_scan_limit | 1/2/1 → Maple Works | The cadence parser handled a counted calendar period but left the counted frequency adverb attached to the purchased service. |
| `batch-pay` | 5/5/0 → insufficient_verified → candidate_scan_limit | 1/2/1 → Maple Works | The active decision grammar omitted payment for contractor work. The site-bound cleaning task never became a service decision. |
| `pair-client` | 1/2/1 → Maple Works | 2/3/1 → insufficient_verified → Cedar Works | The clause splitter detached the passive delivery destination. Extraction retained the purchase without the beneficiary restriction. |
| `pair-remote` | 1/2/1 → Maple Works | 2/3/1 → insufficient_verified → Cedar Works | The continuation test treated the resumed purchase with a pronoun object as a new decision. Only the unqualified first sentence became evidence. |

### Writer

| Scenario | Base path | Corrected path | First incorrect decision on base |
|---|---|---|---|
| `direct-place` | 1/2/1 → scout_queue_autonomous_discovery_identity (1/1 kept) | 1/2/1 → scout_queue_autonomous_discovery_identity (1/1 kept) | Control passed |
| `direct-ticket` | 1/2/1 → scout_queue_autonomous_discovery_identity (1/1 kept) | 1/2/1 → scout_queue_autonomous_discovery_identity (1/1 kept) | Control passed |
| `other-place` | 1/2/1 → Maple Works (1/1 kept) | 1/2/1 → Maple Works (1/1 kept) | Control passed |
| `digest-place` | 1/2/1 → Maple Works (0/1 kept) | 1/2/1 → scout_queue_autonomous_discovery_identity (1/1 kept) | The facility review projection omitted the historical Place digest in identity.place before persistence. |
| `digest-other` | 1/2/1 → Maple Works (0/1 kept) | 1/2/1 → Maple Works (1/1 kept) | The facility review projection omitted the historical Place digest in identity.place before persistence. |
| `nested-ticket` | 1/2/1 → Maple Works (0/1 kept) | 1/2/1 → scout_queue_autonomous_discovery_identity (1/1 kept) | The facility review projection omitted identity.candidateKey before persistence. |
| `nested-other` | 1/2/1 → Maple Works (0/1 kept) | 1/2/1 → Maple Works (1/1 kept) | The facility review projection omitted identity.candidateKey before persistence. |
| `combined-receipt` | 1/2/1 → Maple Works (0/2 kept) | 1/2/1 → scout_queue_autonomous_discovery_identity (2/2 kept) | The facility review projection omitted both identity.candidateKey and identity.place from the same observation. |
| `candidate-place` | 1/2/1 → Maple Works (0/1 kept) | 1/2/1 → scout_queue_autonomous_discovery_identity (1/1 kept) | The facility review projection skipped candidate.placeId, losing its recognized Place digest. |
| `candidate-other` | 1/2/1 → Maple Works (0/1 kept) | 1/2/1 → Maple Works (1/1 kept) | The facility review projection skipped candidate.placeId, losing its recognized Place digest. |
| `repeat-reference` | 1/2/1 → Maple Works (0/1 kept) | 1/2/1 → scout_queue_autonomous_discovery_identity (1/1 kept) | On the second observation the writer preserved the new queue ID but dropped identity.place before the existing pending action was updated. |
| `repeat-direct` | 1/2/1 → scout_queue_autonomous_discovery_identity (1/1 kept) | 1/2/1 → scout_queue_autonomous_discovery_identity (1/1 kept) | Control passed |

## Validation scope

| Selection on the tested implementation | Distinct Node results | Executions |
|---|---:|---:|
| Unchanged 026O and predecessors | 2,321 | 3,089 |
| New purchasing checks | 71 | 71 |
| New review reference and transaction checks | 41 | 41 |
| Supplied 28 intake and 12 writer cases, including their nested checks | 80 | 320 |
| **Total** | **2,513** | **3,521** |

All final executions passed. Zero failed, skipped, cancelled or TODO results. The 71 purchasing results cover 32 positive and 39 negative cases, including 20 split across paragraphs. Fourteen shortened positive excerpts were rejected on replay. The 50 inherited TAP groups match prior test names, multiplicities and pass totals. The originals were run serially through `runScout026O.sh all` on each of two base exports. For the corrected run the same selections ran in independent processes grouped by `commands.json` and joined in runner order. The two corrected invocations of the unchanged reviewer runner each performed two intake and two writer runs. The 40 scheduled cases are 80 Node results per trial because each includes a nested check. Baselines, development iterations and diagnostic probes are excluded from the total.

The retained persistent control recorded one qualifying business, prospect and matching commit after cycle one and two distinct businesses, prospects and commits after cycle two, in one disposable database. The inherited cases exercise concurrency, repeated batches, restart, successor authorities, exclusions and duplicate prevention. Successful scheduled proofs compare verified contact evidence and the company, prospect, decision, promotion, outcome and handoff IDs, fence and transaction IDs. A valid commit by itself does not demonstrate correct attribution. The verifier also checks the expected winner and complete positive excerpt.

## Development disclosures

All supplied cases and expected results were frozen. The early independent checks were authored separately. The logs, scripts and incremental development trees in the evidence archive distinguish the following stages.

| Stage | Observed outcome | Change or interpretation |
|---|---|---|
| Initial local probes | Purchasing 10/25, review references 9/31 | Early external probes, before the reviewer ZIP was available. The first JSON capture included a dotenv startup line. The raw output was retained and JSON capture repeated in quiet mode. |
| Expanded probes and test-only commit | Purchasing 23/71, review references 9/41 | Added locally authored controls. The helper moved under test/helpers and the test import followed it. The expanded and committed test names and outcomes agree. The 80 failing Node results include the failed parent. |
| References | 96/96, then 24/24, 34/34 and 24/24 | Checked current and earlier writers and transaction ordering. |
| Interpretation | 56/71 | The supplied source checks passed. Fifteen local checks still exposed missing site propagation or acceptance of an unbound subject. |
| Scope | 1,350/1,351 | The initial guard also rejected a subjectless content check in a retained 026F test. The next revision enforced binding for every explicit subject while keeping that diagnostic usable. |
| Binding | 1,351/1,351 focused checks | The end-to-end run still failed at the persisted decision reread. Each of the two reviewer launches stopped on its first intake trial with 25/28 cases, or 50/56 nested results. The three failures were pay-contractor, hire-company and batch-pay. |
| Canonical and consolidation | Hire-company probe 2/2 including the parent | Recheck the same admitted subject and preserve prior opaque exclusions. The full final selection started from a fresh verified export. |

After both intermediate intake failures I stopped scheduling additional groups on that revision. Already running published selections finished separately. All partial-run files in `logs/intermediate` are diagnostic only. The optional hire-company observer failed on the base before contact, failed on the intermediate commit after contact and passed on the corrected implementation. Its injected observer is the only difference between the diagnostic test copy and the derived intake fixture. No observer was injected into an acceptance run.

A first attempt to generate a temporary test copy across filesystems failed. Repeating patch generation within the working filesystem produced the requested blob IDs. A prototype local results auditor counted one TAP suite heading as a test. The auditor now compares reported test totals with the published groups and separately accounts for the suite heading when comparing names. It also decodes the TAP reporter's escaping of nested JSON in the new reference diagnostics. A progress display also queried a TAP file before the first result arrived. It was adjusted to show startup in that case. The raw TAP files and reviewer verifier remain unchanged. Development replay instructions are in `replay-development.sh`.

The terminal reported status 1 after the parallel launcher printed its completion marker. All 44 child commands had already returned zero. The login shell independently reproduced status 1 with just `set -euo pipefail; exit 0`. A clean Bash subprocess returned zero for that command, as did normal completion without explicit exit. See `logs/outer-shell-check.json`. The offline audit separately requires every selection to be present exactly once with a zero status, compares all 60 TAP groups and checks the independent proofs. No failed test was waived or retried on this implementation.

## Environment and reproduction

The review input SHA-256 was `4ad4676a42efcd68a5ba087d394d9b78ef613427cc39fe0611c9cbd58d0c4c6a`. All 46 internal checksums, 49 supplied source blobs and the archived verifier passed. The queue, derived intake and derived writer Git blobs were `5c151eb513504f077186102a35442812dea20573`, `42bd1af80cbb92f0a342beb3242316142498f398` and `58a3adca57097ce7c2c20b1342afbcc948bcabc7`. Both supplied patches apply with zero fuzz to disposable copies. No supplied assertion, input, expected outcome, existing test or verifier changed.

Linux x86-64 used Node 24.22.3, npm 11.19.1, Python 3.12.14 and embedded PostgreSQL 18.7 from `@embedded-postgres/linux-x64@18.7.0-beta.19`. The independent report used Node 24.24.0. The sole substitution in exported tracked files was the supplied loopback helper patch, including its version check. The database administrator initializes disposable schemas. Runtime uses `pulseforge_runtime` with no superuser, role creation, database creation or schema creation permission. The fixture grants schema usage, sequence usage and select, and only the applicable [repository DML grants](../../scripts/database/runtime-grants.json). It asserts SQLSTATE 42501 for attempted DDL. The scheduled fixture retains `acquisition_outbound_one_program` on tenant where mode differs from revoked. The focused pending-only tests create their own minimal action table. All provider traffic is synthetic and the transport denial preload is active.

From the extracted evidence directory, on an unprivileged Linux host with no service credentials, use the following commands. The first runs offline, the second needs a local clone containing the publication, and the last installs dependencies and reruns both baselines and the complete acceptance selections in a fresh directory.

```bash
bash offline.sh
bash verify-git.sh /absolute/path/to/clone
bash reproduce.sh
```

The [repository runner](../../test/helpers/runScout026P.sh) also provides `published`, `supplemental`, `intake`, `writer` and `all` selections. To repeat the reviewer acceptance separately, run these commands in a disposable export of the implementation with the supplied loopback patch applied, dependencies installed and `SCOUT_PG` set as in `reproduce.sh`.

```bash
bash test/helpers/runScout026P.sh published > "$work/published.tap" 2>&1
bash test/helpers/runScout026P.sh supplemental > "$work/supplemental.tap" 2>&1
for trial in 1 2; do
  bash "$evidence/review/run-review.sh" corrected "$work/trial-$trial"
done
```

No production system was accessed or altered. No merge, deployment, reactivation, live provider request, targeting expansion, budget change, outbound creation or sending was performed. Revocation, historical receipts, suppression, holds and the reported $0.2405 in reservations were left untouched. No live balance or historical production capture was inspected. This work grants no execution authority.
