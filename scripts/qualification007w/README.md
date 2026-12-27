# 007W — conversational spatial navigation

Base: frozen 007V `ce5533f264b0cf702156c97f4505f0f714cfb65d`, tree
`632c1957caac13b211f08eac0aff9f7b41e3dedb`. This is an isolated branch;
no PR, release merge, deployment, production access or activation is authorized.

## Required behavior

Use the existing Max conversation:

- `Reveal the selected record in Focus.`
- `Reveal pinned Details in Explore.`
- `Reveal pinned Investigation.`
- `Reveal pinned <exact canonical name or ID>.`
- `Follow related company in Focus.`
- `Follow related <unique canonical relationship type, name or ID>.`
- `Switch to Explore mode.`, `Switch to Focus mode.`, `Switch to Spatial mode.`

Requests are bounded and whole-request parsed. Negated/unsupported commands
cannot become affirmative navigation. Mixed operational requests retain their
complete text and established owners. Ordinary investigation questions,
including questions mentioning Focus, stay with 007V. Review navigation retains
precedence. Arbitrary natural-language phrasing is not qualified.

The existing authenticated context loader refreshes canonical records on every
question. It overwrites the projection used by navigation and supplies scope
from the authenticated actor. Browser counters are presentation correlation,
not authorization. Browser names/history never become target authority.

The language adapter invokes the existing structured navigation validator;
its tenant, role, source and generation checks remain. Modes retain that
contract's selection prerequisite: choose an available canonical selection
before switching compositions through Max. No record is invented or selected
as an implicit fallback.

Panel IDs are explicit addresses. A canonical title equal to another panel's
name cannot replace that panel's identity. Duplicate canonical names require a
panel ID or exact record ID. Available relationships are limited to stored,
authorized relationships; an unrelated similarly named record is not a fallback.
The existing linked-company view has a separately validated company target and
its prospect anchor. Company records are not added to the canonical selection
store. The action and receipt carry both target and anchor IDs.

## Rendering and completion

Backend answers only request navigation. They do not say rendering completed.
The frontend reuses SpatialDeck's canonical consumer, selections, modes and
render receipts. It closes the existing modal to expose the canvas while
retaining the conversation. It does not unpin, move, resize or unminimize panels
for apparent success. Pin anchors, geometry and Layout Lock remain unchanged.

A selected record hidden behind differently pinned Details in Focus produces
no successful reveal acknowledgement. An available visible Investigation panel
can establish a matching record render. Mode-only receipts acknowledge the mode,
not a hidden record. The linked-company view cannot count as a bare prospect
render. No business state or operational outcome is inferred from any receipt.
CSS-hidden or transparent canvases cannot acknowledge a mode render either.

Receipt confirmation checks the current actor, tenant, conversation, request and
session generations, exact target/anchor/mode, the returned receipt object,
current visible rendering and presentation snapshot. A receipt is acknowledged
once. A newer conversation-aware binding cannot be replaced by an older epoch.
Manual navigation, new requests, close/reopen, refreshed projections and tenant
changes invalidate stale completion as applicable. Legacy dormant structured
consumer replay semantics remain compatible; conversational completion has the
stricter one-acknowledgement boundary.

No second navigation framework, conversation owner, persistence model, HTTP
route, business mutation, approval authority, migration, grant, dependency,
workflow or operational activation was added. Render receipts remain local UI
evidence and confer no AMO, governed-review or outbound authority.

## Required verification command

Use Node **22.24.0**, disposable PostgreSQL **18.7**, offline dependencies matching
`package-lock.json`, an explicitly selected Chromium executable and private
HOME/TMPDIR. Refuse `.env`, live database targets, provider credentials and Scout
authority keys. Use loopback-only traffic and disabled workers/schedulers.

Run the unchanged 007V affected selection plus new tests serially:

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

Require **226/226** with zero failures, skipped/cancelled cases or TODOs. Preserve
all 208 frozen-V named cases and multiplicities; the addition is eight real-owner
cases and ten browser cases including the browser parent. Compare hierarchical
TAP names, not only totals. Keep every attempt and raw exit.

For an executor denying Unix-domain sockets, materialize the unchanged external
007S TCP adapter from `9be2ad0af52a5531dde5f1a9736fb9a16d55d89b`:

```sh
git show 9be2ad0af52a5531dde5f1a9736fb9a16d55d89b:scripts/qualification007s/tcp-postgres.cjs \
  > /private/temporary/directory/tcp-postgres.cjs
# Add PF_007S_TCP_ADAPTER=1 and
# node --require /private/temporary/directory/tcp-postgres.cjs to the command.
```

On a non-reaping container use existing `python3 scripts/qualification006o/reap.py`
around the Node command. These transport/cleanup adaptations stay outside product
files. Do not leak dedicated-test settings into unrelated Scout/CI jobs.

## Required evidence

- Real public Max runtime and actual PresentationEngine, not a response-adapter
  mock. Enabled presentation with a counting provider stub proves no model call.
- Actual login, Express handlers, canonical PostgreSQL and real Max owner in the
  browser. Test dependencies are hermetic/in-memory; no live provider runs.
- Exact selection, visible target, requested mode and matching local receipt.
- Differently pinned panels, duplicate names, unknown references, missing sources,
  restricted-client login and foreign tenants fail closed or clarify.
- Delayed actual responses after manual navigation and tenant changes cannot act.
- Delayed actual receipts after newer authenticated HTTP navigation and tenant
  changes cannot acknowledge; mismatched receipts, old bindings and replays refuse.
- Business-row fingerprints (including xmin) remain unchanged across read asks.
- Request-attributed SQL proves `/api/v1/max/workspace/ask` performs no runtime DDL
  or business writes. Only existing authenticated session persistence may write.
- Pin/geometry/preference snapshots and Layout Lock survive navigation.
- No selection/pinning-triggered Max call, outbound creation or provider action.

## Observations, attempts and limitations

A fresh frozen-V control passed 208/208 in 91.93 seconds. Initial new real-owner
coverage passed 8/8. These are separate controls, not inherited W qualification.

The first new browser run passed four cases and failed six including the parent.
An owner-side relationship removal correctly caused U's HTTP 409 refusal. The new
fixture incorrectly assumed a session ID on that error and failed to restore the
record, cascading later failures. Restoration now uses finally and asserts the
actual refusal status. A broad SQL assertion also captured unrelated requests;
queries are now attributed by AsyncLocalStorage to their real HTTP request.
This does not exempt navigation DDL or business writes from failure.

The next browser run passed nine cases but failed its parent cleanup hook because
it closed the browser before its private client context. The test now owns those
resources in order without suppressing errors. The following browser run passed
10/10. The complete working selection subsequently passed 226/226. A final
parser/epoch review retained investigation ownership and added stale-binding
refusal. Final exact-commit results are reported separately with the published
branch; raw unsuccessful attempts remain private. No original assertion,
deadline or failure baseline was weakened.

A subsequent hidden-canvas control reproduced one product receipt defect: a
mode-only request could be acknowledged while the canonical canvas had zero
opacity. The control reported eight passes and two failures (the assertion and
parent). Visibility now includes the canvas and its ancestors, nonzero rendered
area, opacity and CSS visibility. The assertion remains. Superseded receipts
also cannot append completion messages after newer navigation.

The browser is Chromium **156.0.8078.79** in this executor. This does not inherit
V's prior browser qualification or any other platform's browser result.

### Explicit legacy-fixture DDL observation

The established synthetic legacy application fixture emits DDL on surrounding
routes such as `/api/clients/active`, `/api/v1/command-deck` and Max `/open`.
The request-attributed probe found zero DDL and zero business writes for navigation
`/ask`, but a **whole-app or whole-journey no-runtime-DDL claim is not established**.
Pool/client SQL logging can duplicate statements; reported route counts are
trace records, not distinct DDL commands. No unrelated runtime-DDL implementation
was changed under this navigation milestone. This remains a separate release
qualification limitation, not waived by navigation tests.

## Unverified gates

The browser uses the existing disposable legacy fixture and actual HTTP/auth/
canonical SQL, with the real Max runtime's hermetic dependencies. Production
knowledge/runtime boot, prepared/restricted-runtime whole-app behavior, full
local policy/hosted CI, populated cutover, historical replay and representative
restore were not qualified here. No claim is inherited from 007U or 007V.

Production activation remains **NO-GO**. 004G, review-only authority,
`content_review_only`, `sendAuthority=false`, interim retention, Scout P0 and all
existing release gates remain unchanged.
