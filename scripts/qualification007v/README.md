# 007V — grounded spatial investigations

Base: frozen 007U `9981c78f51e068ac58778cf03976bec991af562c`, tree
`e73ad1c62c38415f97db2ee9546698337a039e5e`.

This is an isolated repository implementation. Its qualification is independent
of 007U, 007P's release CI, and other earlier milestones. No PR, release merge,
production activation or infrastructure change is part of this milestone.

## Behavior and implementation boundary

Use the existing Max conversation, for example:

- `Summarize the selected record.`
- `Explain missing information for the selected record.`
- `Summarize pinned Details.`
- `Compare the selected record with pinned Investigation.`
- `Compare selected record with pinned <canonical name or ID>.`

`SpatialInvestigation` is a narrow read handler in the existing WorkspaceEngine,
not another conversation, model, dispatcher, store or authorization service.
The HTTP owner continues to freshly hydrate 007U's authorized canonical
projection on every explicit question. The handler reads that request envelope,
never the prior session selection, briefing, browser labels or conversation
history. The same conversation session is retained. Missing fresh context yields
no evidence and does not echo earlier selected records in response context.

Each factual paragraph identifies its record and canonical source. Evidence uses
the existing structured response and evidence renderer. Presentation preserves
these answers verbatim without a model call. Comparisons use only fields
available for both records and retain different lifecycle meanings. Unsupported
verification, missing stages and unprojected information remain unavailable;
completion or a verification marker never establishes operational readiness,
recipient eligibility, approval, execution or delivery.

Selection, pinned anchors and linked-company views remain distinct. An unknown
pin name cannot fall back to the sole pin. Ambiguous pins, pronouns and linked
company requests ask for clarification. The limited company view is **not**
expanded into an unsupported company lifecycle investigation. No missing fact is
filled from a briefing, a related record or a prior answer.

Read intent is deliberately bounded. Operational, review, compound and mixed
requests are left with their existing owners. Review navigation retains its
precedence. No conversational text creates approval or execution authority.
Existing Max, tenant, CRM, AMO, outbound and human-review gates are unchanged.
No frontend geometry, visual styling, routes, migrations, grants or dependencies
were changed.

## Required checks

Use Node **22.24.0**, disposable PostgreSQL **18.7**, installed offline dependencies
matching `package-lock.json`, and an explicitly selected Chromium executable.
Do not supply a repository `.env`, production database target, provider credential
or Scout authority key. Use a private temporary HOME/TMPDIR. Run serially with
workers and both Scout schedulers disabled. Real browser traffic is loopback only;
external requests are blocked. Do not run these commands against a live service.

The unchanged 007U affected selection **plus both new 007V files** is:

```sh
NODE_ENV=test PF_DISABLE_BACKGROUND_WORKERS=1 \
SCOUT_P0_QUEUE_ENABLED=false SCOUT_P0_AUTONOMOUS_ENABLED=false \
MAX_P005_EXPECT_PG_MAJOR=18 MAX_P005_REQUIRE_EXPECTED_PG=1 \
CHROMIUM_PATH=/absolute/path/to/chromium \
node --test --test-reporter=tap --test-concurrency=1 \
  test/livingWorkspace*.test.js \
  test/workspaceFieldModel007r.test.js \
  test/workspaceSpatial007rBrowser.test.js \
  test/tenantSelectorSync.test.js \
  test/clarityReviewUiSafety.test.js \
  packages/max/workspace/tests/workspace.test.js \
  test/maxWorkspaceDependencyInjection.test.js \
  test/maxSpatialOwner007u.test.js
```

Require **208/208**, no failures, skips, cancellations or TODOs. Compare full
hierarchical TAP names and multiplicities: all 195 frozen U cases must remain,
with thirteen new V cases (six real-owner checks and seven browser cases,
including the browser parent). Keep unsuccessful attempts and raw exits.

For an executor denying Unix-domain sockets, use the unchanged external 007S
TCP adapter at `9be2ad0af52a5531dde5f1a9736fb9a16d55d89b`:

```sh
# Resolve this frozen object before offline execution. Do not change test helpers.
git show 9be2ad0af52a5531dde5f1a9736fb9a16d55d89b:scripts/qualification007s/tcp-postgres.cjs \
  > /private/temporary/directory/tcp-postgres.cjs
# Add PF_007S_TCP_ADAPTER=1 and
# node --require /private/temporary/directory/tcp-postgres.cjs to the command above.
```

On non-reaping containers, wrap the Node command with the existing
`python3 scripts/qualification006o/reap.py`. This is test cleanup, not a worker
or runtime activation. Keep any environment adaptations outside product files.
Do not globally pass dedicated-test settings into unrelated CI/Scout jobs.

## Evidence each new test must establish

| Check | Evidence required |
|---|---|
| Real owner | Public Max runtime, SessionStore, structured response and actual PresentationEngine; no mocked answer adapter |
| Selected facts | Exact canonical identity/source, stored lifecycle and explicit missing information |
| Freshness | Owner-side state/name change appears on the next question in the same session |
| Comparison | Both identities and source citations; omit fields unavailable on either side |
| Ambiguity | Unknown pin, multiple pins, pronouns and linked-company view cannot silently select another subject |
| Authority | Missing, foreign, inactive, role-restricted or unavailable sources refuse; operational/review requests are not captured |
| Browser | Actual login, Express handlers, canonical PostgreSQL projection and real Max owner; no response-adapter mock |
| Isolation | Tenant switch rejects a late actual answer and clears the old local conversation |
| No business mutation | Stable business-row fingerprints including xmin across read-only investigations |
| Continuity | Same conversation, changed selection, retained pins; no Max call from selection or pinning |

The browser uses the established disposable legacy fixture. Synthetic fixture
setup and owner-side updates are explicit test operations, not product writes.
The real Max runtime has hermetic in-memory dependencies and deterministic
presentation. No live model/provider is used. The fixture's revenue schema
stand-ins are not authoritative historical DDL or a production restore.

## Observations and unsuccessful attempts

A fresh execution of the unchanged frozen U selection in this environment passed
195/195, with zero skips/cancellations, in 95.64 seconds. This is a baseline
control, not qualification inherited from U's report. Initial focused V checks
passed 6/6 real-owner and 7/7 browser cases. Subsequent coverage tightened unknown
pin-name refusal and added a real restricted-client login.

The first broader V attempt reported 206 passes and two failures (one browser
subtest and its parent). Both arose from one new test-fixture import:
`Cannot find module 'bcrypt'`. The repository uses `bcryptjs`; only that test
import was corrected. Raw unsuccessful output is retained privately. No
assertion, existing deadline, failure baseline, migration or dependency was
changed to obtain a pass. Final exact-commit results and inventory comparison are
reported with the published branch and private evidence, not inferred here.

Final defensive review also reproduced a lower-level invalid-envelope case:
an unknown type and absent source system could both compare as undefined. The
HTTP resolver already refused that shape. The real-owner control failed 5/6
with the new assertion; the handler now explicitly requires a supported type.
The assertion is retained and the final affected selection is requalified.

The executed Chromium version is recorded with each qualification attempt. The
available executor used Chromium 156.0.8078.79; frozen U's previously reported
147 browser is not silently reattributed to this run.

## Unverified gates

This milestone does not qualify arbitrary phrasing or live-model reasoning,
company facts beyond the limited linked view, CRM mutations, governed email,
approval/execution flows, external providers, restricted-runtime cutovers,
full-platform/hosted CI, historical replay or representative restoration.
Earlier passing and failing results retain their original revision attribution.
004G, `content_review_only`, `sendAuthority=false`, interim retention, Scout P0
and all existing release gates remain unchanged. Production remains **NO-GO**.
