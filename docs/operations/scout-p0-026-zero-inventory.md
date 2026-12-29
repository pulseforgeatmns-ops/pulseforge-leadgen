# SCOUT-P0-026 — zero-inventory ingestion

Engineering baseline: `f9e7f60e49af84bdca15f56e2f9cd450ebe9da48`.
This change has not been deployed or executed against production. The revoked
program `outbound_0b8d80ce7487fc0e2a1bdbbf`, retirement receipt
`a7c450849d5bd053c8e180420c8498e796ae89b7ccaaa81e81e56244b1bf9051`,
and the reported 240500 micros in reservations were not accessed or changed.
No scheduler certification, production reactivation, paid calls, budget or
targeting changes, outbound creation, or sending were performed.

## Diagnosis and evidence boundary

The supplied handoff reports 19 rejections, four autonomous claims/outcomes,
four Places requests and no admissions, promotions, clean inventory additions,
or handoffs. It does not supply original rejection events, original failed-page
HTML, capture hashes, candidate receipt IDs, claim fences, or network errors.
The scorecard's `enrichmentQueue` section returned `08P01`; that is a query
failure, not proof that the queue was empty.

The exact original per-row predicate cannot be reconstructed from substring
counts. The following table records every supplied identity, the observed error,
and what is and is not established. Counts are raw queue / research candidates /
discovery memberships, using the handoff's case-insensitive substring method.
They are not canonical matches, completed-intake findings, or current eligibility.

| Identity / domain | Observed code suffix | Counts | Failing gate and unresolved detail |
|---|---|---|---|
| Summit Packaging Systems / summitpackagingsystems.com | ownership | not supplied | `checkHistory` rejected a non-CLEAR ownership classification. Owner, disposition and matching record are unavailable. |
| Envision Technology, LLC. / envision-tek.com | intake_history | 0 / 0 / 5 | Membership is the only supplied queue/research/discovery hit. The baseline treats membership as disqualifying history. Exact matching row/predicate and other history are unavailable. |
| General Cable / na.prysmian.com | intake_history | 1 / 0 / 10 | Queue and membership hits; exact matching predicate, attempts, decisions and stage are unavailable. |
| ARMI / BioFabUSA / armiusa.org | intake_history | 1 / 0 / 5 | Queue and membership hits; exact matching predicate, attempts, decisions and stage are unavailable. |
| Wiley Road Foods / wileyroadfoods.com | intake_history | 0 / 0 / 5 | Membership-only supplied hits; completion is not established. |
| Miraco Inc. / miracoinc.com | intake_history | 0 / 0 / 5 | Membership-only supplied hits; completion is not established. |
| Benchmark, Nashua / bench.com | intake_identity | not supplied | Identity validation failed; original capture and failing subcondition are unavailable. New evidence below corroborates the address. |
| Worthen Industries / worthenind.com | intake_history | 1 / 0 / 0 | Raw queue hit; eligibility, attempt state and prior decisions remain unknown. |
| Granite State Manufacturing / granitestatemfg.com | intake_history | 1 / 1 / 23 | Queue, research and discovery hits. Research reconciliation and exact canonical identity require adjudication; zero prospect substring hits do not release them. |
| Critical Process Filtration, Inc. / criticalprocess.com | intake_identity | not supplied | Original identity subcondition unknown; new captures do not establish premises. |
| FJM Manufacturing LLC / fjmmanufacturing.com | source_unavailable | not supplied | Baseline collapses unsuccessful HTTP/body validation to this code. Original HTTP/network reason unavailable. |
| Alpha Additive Manufacturing Technologies / alphaamt.com | intake_identity | not supplied | Original identity subcondition unknown; new captures identify the brand but do not establish the supplied suite. |
| Nashua Foundries Inc / nashuafoundries.com | source_unavailable | not supplied | Original source stage/status/network reason unavailable. |
| UNFI Londonderry / unfi.com | intake_identity | not supplied | Original identity subcondition unknown; new captures do not establish the supplied premises. |
| FedEx Ground / fedex.com | intake_history | 0 / 0 / 16 | Membership-only supplied hits; completion is not established. Shared corporate domain also requires premises-specific review. |
| Coca-Cola Beverages Northeast — Londonderry Production Center / cokenortheast.com | intake_history | 0 / 0 / 4 | Membership-only supplied hits; completion is not established. |
| American Tire Distributors / atd.com | intake_identity | not supplied | Original identity subcondition unknown; new captures do not establish the supplied local premises. |
| NFI / nfiindustries.com | source_unavailable | not supplied | Original source stage/status/network reason unavailable. |
| Merrimack Commerce Center / merrimackcommercecenter.com | intake_history | 0 / 0 / 1 | Membership-only supplied hit; completion is not established. |

All observed error codes in this table have the `scout_queue_` prefix.
All ten history domains had zero prospect matches by the supplied substring
method. That does not establish absence of aliases, ownership or suppression.

In the baseline, `checkHistory` first tests raw queue, retained research and
discovery rows using normalized name, domain/subdomain or exact tokenized
location. Its second query also searches decisions, memberships, trigger
records, executions and ordinary/fixed-queue events. Either history gate raises
the same `intake_history` error. `prepareDiscoveredPacket` and `replay` separately
check first-party identity; a name/address formatting explanation for all five
failures is not supported by the available evidence.

## Corrected governed path

The autonomous path now requests the explicit `first_party_qualification`
unfinished stage. The ordinary manager intake path retains its existing history
exclusion. This is not a general history bypass or a historical retry policy.

* Discovery references include search fingerprint, plan/ticket versions and the
  existing canonical candidate key. Every matching work record must be pending,
  due, unclaimed, never attempted, and without a prior completion or outcome.
  Missing state, blocked work, completed work and any historical attempt fail
  closed. Membership alone is not interpreted as completed qualification.
* An existing queue row can be reused only when it is the single canonical
  company/domain/premises match, has a supported vertical, comes from the
  governed queue source, and has zero attempts, no last attempt, no terminal
  marker, no prior intake marker and no decision/contact-resolution history.
  Its ID and attempt columns are preserved. Its prior snapshot is retained in
  the admission receipt when fresh evidence advances its qualification.
* Retained research candidates require their separate reconciliation path.
  Decisions, executions, provider reservations (including uncertain reservations)
  and prior autonomous attempts remain exclusions across authorities. Ownership,
  queue quarantine, contact suppression and contact uniqueness are rechecked.
* Fresh captures and an exact full-snapshot replay precede admission. Admission
  binds the queue ID, evidence hash and decision. Matched pending discovery work
  is marked handled with the completed qualification stage and admission
  references in that same transaction; no candidate or membership is reinserted.
* Existing contact verification and promotion gates remain mandatory. Prospect,
  company, promotion decision, handoff and outcome retain the existing atomic
  transaction. A completed qualification is not counted as a completed prospect.

The durable `scout_autonomous_candidate` receipt remains an **attempt** claim.
It is deliberately still an exclusion even without promotion. Existing failed
or retired claims cannot be retried by installing this code or changing the
authority. Re-evaluation of the reported 19 attempts needs a separately reviewed
policy and retained evidence; this change grants neither.

The existing search attribution/fingerprints and provider ledgers are retained.
Exhausted batches proceed only to an already authorized unsearched sector or
stop with `scope_exhausted` / `scope_incomplete`. No wider search is inferred.

## First-party identity and source failures

Supported spelling equivalences include terminal legal suffixes, punctuation,
`St`/`Street`, `Rd`/`Road`, `Ste`/`Suite`, NH/New Hampshire and an explicit
listing city qualifier. Street numbers, postal codes and supplied suite numbers
must still match; no fuzzy company aliases or inferred premises are accepted.
Company identity and premises must occur on the same captured official page.

The bounded capture path can follow observed same-domain location/contact links
and stops when a complete qualifying packet is available, with at most four
captures. It does not guess location URLs, follow transport redirects, use
third-party directories or purchase location details. An official location page
can supply a replayable identity observation even if substantive buyer evidence
comes from another captured official page. The observation is an original
visible-text excerpt bound to the page hash, not a synthesized address claim.
Insufficient business evidence remains blocked.

New rejection receipts retain safe structured failure details: capture/replay or
DNS stage, HTTP status, network code, and enumerated transport reasons such as
`request_timeout` or `response_too_large`. Proxy HTTP failures retain their own
status. Transport messages, response bodies and SQL details are not logged.
The scorecard now distinguishes attempted from completed identities and exposes
candidate rejection histories/failures. Historical missing details stay unknown.

## New observations, not historical captures

Read-only website observations were made on December 27, 2026 around 17:14 UTC.
Their URLs, observation times, HTTP results, SHA-256 hashes and saved capture
paths are in `/workspace/scout-evidence/new-observations/index.json`.

| Identity | New first-party observation | Disposition supported by this evidence |
|---|---|---|
| Benchmark | `https://www.bench.com/worldwide-locations` visibly lists Nashua, `100 Innovative Way`, `Nashua, NH 03062`. The non-www root redirects 301 to www. | Address is corroborated now. This does not establish the historical failure, complete qualification, or release its historical attempt. |
| Critical Process Filtration | Root returns 302 to `/404.html`; that URL returns a generic hosting error page with HTTP 200. | Insufficient identity/premises evidence. Do not qualify a soft-404. |
| Alpha Additive Manufacturing Technologies | Root and `/contact-us/` show the Alpha AMT brand, 3D-printer reseller descriptions and the full company name in the footer. No visible `300 Innovative Way Ste 2221` was found in those captures. | Brand is supported; premises and facility-buyer qualification remain unproven. Selling manufacturing equipment alone is not proof of operating the listed facility. |
| UNFI Londonderry | Root redirects 301 to www; the www response is 212 bytes without visible business/location text. | Insufficient evidence for `6 Rockingham Rd`. |
| American Tire Distributors | Root redirects 308 to www. Home and `/contactus/` do not visibly establish `29 Jacks Bridge Rd, Londonderry, NH 03053`. | Local premises remain unconfirmed. |

These are new observations only, not retroactive corrections to the production
receipts. The bounded review is not an exhaustive assertion that no official
evidence exists elsewhere. No paid providers were used.

## Restricted-database regression

Validation uses disposable loopback PostgreSQL **18.7**, synthetic records,
denied external provider transports, and `pulseforge_runtime` with repository DML
grants. The role is NOSUPERUSER/NOCREATEDB/NOCREATEROLE; `CREATE TABLE` fails with
SQLSTATE `42501`. The fixture now retains
`acquisition_outbound_one_program`, uses the production discovery checkpoint,
work and membership migrations, and leaves their keys/foreign keys/checks intact.

Restoring the program index exposed an additional bug: autonomous retirement
wrote its receipt but left the program in `shadow`. The governed revocation now
updates the program to `revoked` atomically with its retirement receipt. This
does not run a retirement against production or modify any existing receipt.

The regression proves:

* An untouched queue row keeps its ID; pending discovery refers to its canonical
  key and advances through qualification, fresh verification, prospect creation
  and internal handoff. Discovery work is completed with durable references.
* Prior attempts, handled/blocked work, terminal/exhausted queues, duplicate raw
  rows, prior decisions, uncertain reservations, ownership and quarantine stay
  blocked. Wrong companies, wrong streets/suites, cross-domain evidence,
  identities split across pages, and insufficient evidence stay blocked.
* Replaying the same batch across consecutive cycles, concurrent invocations,
  a worker restart and a separately reviewed synthetic successor creates no
  duplicate candidates/memberships, no repeated completed-stage work, no extra
  provider calls, no duplicate prospects and no duplicate handoffs. The exhausted
  successor stops accurately and the prior provider ledger is byte-for-byte
  unchanged. Existing atomic rollback and suppression regressions are retained.
* Attempted identities and completed identities have separate scorecard counts.

Commands (PostgreSQL binaries must be on PATH):

```sh
MAX_P005_EXPECT_PG_MAJOR=18 MAX_P005_REQUIRE_EXPECTED_PG=1 node --test \
  test/scoutReplenishmentReliabilityQueuePostgres.test.js \
  test/scoutZeroInventoryIdentity.test.js \
  test/scoutReplenishmentReliabilityReviewedSnapshot.test.js \
  test/scoutReplenishmentDecisionDiagnostic.test.js
```

Observed result: **76 passed, 0 failed, 0 skipped**, PostgreSQL server version
**18.7**. The focused replay regression was also rerun with five durable
memberships referencing one canonical work record: **16 passed, 0 failed,
0 skipped**. The five memberships and the one work record remain distinct from
the single qualification completion. Logs are saved at
`/workspace/scout-validation.log` and `/workspace/scout-replay-validation.log`.

## Remaining historical diagnosis

Closing the original per-candidate diagnosis requires the retained rejection and
page events with fences, canonical membership/work rows, raw queue and research
rows, decisions, ownership/suppression records, and original source captures or
transport diagnostics. None can be inferred from the handoff's aggregate counts.
No production execution or re-evaluation is authorized by this report. Any later
execution needs independently reviewed authority; the December 28 slot remains
disabled.
