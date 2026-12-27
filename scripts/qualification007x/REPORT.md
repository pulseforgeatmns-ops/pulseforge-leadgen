# 007X restricted Workspace acceptance

**Local result for the requested spatial journey on frozen 007W — PASS.**
Production activation remains **NO-GO**. The restricted shell still has
unavailable optional briefing data in the S fixture. See the SQL observations
below before using these results to assess any broader scope.

[Reproduction guide](README.md) · [Recorded exits and summaries](evidence.json) ·
[Frozen hierarchical inventory](expected-007w.json)

## Required checks

The tested application was `7ed192125a6c878a4f9fd431b6c53229bf823ee0`,
tree `5ced7772efefacf0a865f2b87e4794c26f69cc55`. Qualification tooling
`ae50881bf321c3c2ad8739e800fc9c4400f83604` descends directly from it. The
follow-up report commit changes only documentation and redacted evidence.
The runner checked both detached application commits, trees and clean
statuses before and after each lane. The package manifests and lockfiles
match between R and W.

The final invocation used Node 22.24.0, disposable PostgreSQL 18.7 and
Chromium 156.0.8078.79. Counts below describe distinct selections. The
legacy selection overlaps with the earlier browser tests.

| Lane | Exit | Required result | Elapsed |
| --- | ---: | --- | ---: |
| Frozen R with unchanged S restricted runner | 0 | 4/4, three viewports and parent, 1,473 SQL calls, zero DDL | 21.00 s |
| W desktop 1440 × 900 | 0 | Both tenants, restart, 12 confirmed renders | 22.92 s |
| W tablet 900 × 700 | 0 | Both tenants, restart, 12 confirmed renders | 23.53 s |
| Original W affected selection | 0 | 226/226, 8 suites, zero skips, cancellations, failures or TODOs | 96.16 s |
| Saved-evidence checks | 0 | Exact hierarchical path multiset including 234 case and suite paths | — |

Each W browser ran on an independently initialized cluster and database,
with a distinct owner preparation receipt, 74 completed preparation components,
the four protected migrations, role transfer and unchanged S installers.
No test used a shared live target. The two starts on each database passed
all six phases and the complete event. Health returned HTTP 200.

- The unchanged preflight ran at startup. The same policy ran again on
  the application singleton and separate runtime connection before the
  journey, before stop, after restart and after the journey. Both session
  and current role were `pulseforge_runtime`. Public and other non-system
  schema CREATE checks were false. Each checkpoint denied SELECT with
  `42501` on each of the ten protected tables. That is 40 denials per
  database, 80 total, separately issued by the restricted test connection.
- The normal browser login and `/api/me` identified an admin and a client.
  The operator used the tenant selector for tenants 1 and 10. Selecting
  and pinning made no Max call. Actual `/open` and `/ask` used the
  application Max owner, canonical retrieval and deterministic presentation.
  Each tenant's objective, missing execution information and comparison
  cited the correct objective and prospect IDs and sources.
- Each database returned 28 HTTP 200, four expected 403 and two expected
  409 answers from `/ask`. Same-name pins and an unavailable relationship
  produced clarifications. The foreign and client-restricted prospects
  were forbidden. The missing prospect was unavailable. No wrong subject
  was substituted.
- Each tenant had six matched render events. Four revealed pinned Details
  in Explore, one revealed the selection in Focus and one displayed its
  company in Focus. The DOM, record or company text, canonical selection,
  prospect anchor, mode, actor, tenant, conversation and generations had
  to agree. The two pinned panels stayed distinct during navigation.
- Real delayed answers and held render receipts after newer manual
  navigation did not change the current selection or append a completion.
  The delayed tenant 1 answer and tenant 10 receipt could not cross tenant
  changes. Reload and application restart preserved authenticated cookies,
  tenant-specific Details pin, selection, mode, saved geometry and Layout
  Lock. Investigation starts unpinned on remount per the existing field
  owner. Cross-restart Max history persistence was outside this check.
- Both API processes per database exited on controlled SIGTERM. Chromium
  closed, tracked fixture pools drained, postmasters stopped and cluster
  directories and port locks were removed. The runner found no residual
  postmaster PID files or lock files in its lane directories.

## SQL and authority evidence

Each W trace contains 1,615 submitted calls from startup through application
stop, including 180 calls from the four extra policy probes on the app
pool. Every submission was matched to a PostgreSQL command tag or SQLSTATE.
**Zero DDL** appeared in either runtime trace. The owner installation and
separate privilege probes are outside the application trace.

| Phase per database | Affected rows | Attribution |
| --- | ---: | --- |
| First startup | 1 client | Existing Mira retirement condition in `utils/miraClientState.js`, zero on restart |
| Login | 2 users | One last-login update per identity at `server.js` |
| Command Deck first loads | 8 discovery profiles | `packages/capabilities/discovery/PostgresDiscoveryProfileStore.js` |
| Command Deck first loads | 8 priorities | Four per tenant through `services/commandDeckPriority.js` |
| Session persistence | 221 row effects | Existing authenticated session store, excluded from the business fingerprint |
| Investigation and navigation | 0 business rows | No non-session DML from either Max route |

Priority upserts with unchanged values and acquisition knowledge backfill
statements still execute on deck loads. The repeated priority checks and
the backfills affected zero rows here. This exercise does not establish
the absence of DML statements or what a database with incomplete knowledge
rows would do.

For each database 32 snapshots from the both-loaded checkpoint
through application stop matched across 220 public non-session tables,
including their row contents and xmin. Nine outbound, provider, email and
touchpoint tables remained empty throughout. The provider guard recorded
zero attempts. Six remote stylesheet loads per database were intercepted
and failed locally. No external HTTP response was accepted. The existing
independently scheduled Levi clock was unarmed and its timer deliberately
disabled through the test seam described in the guide.

## Observations and remaining limitations

There were **94 caught optional read errors per W database**. These are
real failed reads. The originals and their multiplicities are preserved in
the private traces and summarized in the redacted evidence. No SQL error
occurred during startup, runtime policy checks or the 34 `/ask` requests.
No unexpected runtime privilege denial occurred. Required canonical data,
visible answers and receipt checks passed independently.

| Request | SQLSTATE and missing prerequisite | Count per database | Source |
| --- | --- | ---: | --- |
| GET `/api/v1/command-deck` | 42P01 for content_recommendations and sketch_sites | 14 each | `routes/commandDeck.js`, spatial recommendations and optional Sketch bindings |
| Same deck request | 42703 for pending_comments.status | 14 | `services/livingCommandBrief.js` pending count |
| POST `/api/clients/active` and `/api/v1/max/workspace/open` | 42P01 for content_outcomes, campaigns and cie_business_blueprints | 10, 10 and 20 | `services/tenantWorkspace.js` optional counts |
| Same tenant and opening requests | 42703 for knowledge_nodes.client_id | 10 | `services/tenantWorkspace.js` knowledge count |
| POST `/api/v1/max/workspace/open` | 42P01 for operator_contexts | 2 | `services/operatorContext.js` context lookup |

The S fixture does not establish these relations or columns. Some optional
counts fall back to zero on a missing object. A zero from that path is
not evidence of an empty source. The qualification makes no claim about
those panels or complete briefing availability. No corrective DDL or
additional privileges were applied. Any new error type, route or source
outside the bounded observations fails the restricted test.

W's unchanged legacy browser fixture separately logged 78, 216 and 26
DDL trace records on active tenant, deck and Max opening requests,
respectively. Pool/client traces may count a statement twice. The historical
legacy observation stands. The restricted results use the actual validated
prepared entrypoint and a separate trace.

## Attempts and blockers

| Attempt | Raw exit | Result and cleanup |
| --- | ---: | --- |
| Independent R control | 0 | 4/4. Application and pools closed, PostgreSQL stopped |
| Independent W affected | 0 | 226/226, original names matched, subreaper returned |
| First desktop fixture | 1 | Browser assertion counted six aborted font stylesheet requests as external traffic. Both app processes, pools and cluster closed |
| Tablet development | 0 | Required explicit local network failure for each known stylesheet and zero external responses. Cleanup passed |
| Desktop development | 0 | Added per-query command tags, continuous two-tenant fingerprint and scoped SQL diagnostics. Cleanup passed |
| First combined run | 1 | S control exited 1 on missing local liburing.so.2 before creating a cluster. W desktop, tablet and affected lanes each exited 0. Validator exited 1. Both W databases cleaned up |
| External setting refusal | 2 expected | Synthetic PGHOST refused before creating an evidence directory or cluster |
| Final combined run | 0 | Control, both W journeys, affected selection and validator all exited 0. Cleanup passed |

The local executor needed a PATH wrapper to resolve the library for
PostgreSQL's version check in the empty environment. The binary version
and S source were unchanged. Private temporary storage on a memory-backed
volume accommodated the disposable copies. No failure baseline or timeout
was changed. The redacted attempt ledger records exit codes, TAP digests
and available cleanup evidence. Raw logs remain outside Git.

## Unverified gates

No required spatial check is blocked on this fixture. Complete schema
coverage of the optional reads above is open. This exercise did not run
full-platform policy, hosted CI, populated cutover, historical replay or
representative restoration. Their earlier results stay with their own
revisions. Production access, deployment, merge, demo updates, operational
activation and a PR are outside scope. P0 controls, 004G, review-only
authority, `sendAuthority=false` and retention remain unchanged.
