# LIVING-WORKSPACE-007U — Max's spatial context

The existing Max conversation now receives the current spatial selection and
working-panel references. The server resolves those references against the
authenticated canonical projection before passing context to Max.

Base: frozen 007R `14647b93246c087cde707082ebe0621ed077a1f2`, tree
`650bbd35258bac9bc163e876012dd6321ca4d3de`. 007S remains external qualification
tooling. Neither source branch nor the authoritative release was modified.

## Product behavior

- Selecting a record or pinning a panel makes no Max request. The orb and
  composer use the existing conversation owner and existing open/ask endpoints.
- Each explicit opening or question carries only bounded record references and
  presentation hints. The server freshly loads the existing role-filtered,
  tenant-scoped canonical projection. It does not trust browser names, record
  contents, actor identity, verification or a submitted server-context object.
- Current selection, pinned Details and pinned Investigation remain separate.
  A linked-company detail view is represented separately from its prospect
  anchor. Its company is resolved from the authorized CRM relationship.
- Max's deterministic opening names the selected stored record, its recorded
  state, source and explicit evidence limits. It identifies differently pinned
  panels and a linked company view. Existing onboarding and non-spatial page
  owners remain in place.
- Closing and reopening the spatial conversation in the same page resumes its
  existing session. The next question refreshes source context without creating
  another conversation. Browser reload durability remains the existing owner's
  behavior; this change introduces no new persistence model.
- The integrated orb has one trigger owner. A duplicate-open guard prevents
  concurrent openings. A pending question remains fenced across close/reopen
  until it settles; closing does not admit another concurrent turn.
- Tenant or known actor/role-state changes invalidate the local conversation
  context. Late openings, answers and presentation callbacks cannot restore
  old context. Incomplete visual reveals are removed on close.
- There are no layout commands, action approvals, mission bindings, execution
  privileges or automatic model calls inferred from selection or pinning.

## Required verification

The final affected selection passed **195/195** in **114.93 seconds**, with zero
failures, skips, cancellations or TODOs. The commands below include all tracked
Living Workspace tests, the published
spatial browser acceptance, tenant synchronization, Clarity's safety checks,
the existing Max Workspace suite and runtime-dependency contracts.

The dedicated continuity selection passed **18/18** after the pending-turn
guard was added. The complete **195/195** selection was then repeated against
the final product and test files. Both results are kept in the private evidence.

| Required behavior | Evidence |
| --- | --- |
| Actual canonical handoff | Real login, Express auth/router and PostgreSQL projection supply selection and pinned records to Max |
| Server owns business truth | Forged browser labels are replaced by stored names; an owner-side source update is observed on the next request |
| Reference refusal | Foreign tenant, unsupported presentation fields, unavailable records and restricted-role records fail closed |
| Related company | A company detail remains separate from selected prospect identity and uses the verified stored relationship |
| One conversation | One initial orb request; reopening and a changed selection retain the same session ID |
| Pending-turn fencing | Closing/reopening while a real response is held cannot admit another question |
| Stale opening | An authentic old-tenant opening is delivered after tenant return and cannot restore the session or drawer |
| Stale answer | An authentic old-tenant answer is delivered after switching and cannot restore thread content or session state |
| Presentation continuity | Opening preserves selection, pins, mode and saved geometry |
| Actual Max owner | A separate hermetic test uses the real public Max runtime and SessionStore, retaining one session while refreshing selection and pinned context |

The real-shell test uses a construction-time test dependency for Max responses
so no live model/provider runs. Authentication, projection SQL, context
validation, normalizers, opening builder and HTTP handlers remain the actual
application components. The separate public-runtime test uses the existing
hermetic runtime with `disableLlm:true`; it is not the browser fixture adapter.

These tests establish the context handoff and deterministic opening. They do
not qualify arbitrary live-model business reasoning, autonomous actions,
attachments, approval execution or production P0 behavior.

## Observations and corrected development failures

- The first browser attempt found two requests from one orb interaction. A
  second control confirmed that the duplicate existed on the initial opening,
  not only on reopen. Both the briefing layer and SpatialDeck had registered
  orb handlers. SpatialDeck now owns the integrated trigger; the briefing-only
  fallback remains available when SpatialDeck is absent.
- The first broader selection finished **191 passed, 2 failed**. Clarity's
  extracted-function VM fixture did not define the new conversation-generation
  state or its close callback. Its fixture was updated; every existing
  tenant-isolation assertion remains unchanged. The complete affected repeat
  subsequently passed **195/195** before the final pending-turn check.
- An initial real-owner test had an undefined local import alias. The alias was
  corrected; the actual runtime test passed. This was a test fixture error.
- All raw unsuccessful results remain outside Git. No deadline, existing
  assertion, failure baseline, migration, dependency or runtime grant changed.

## Reproduction

Use Node **22.24.0**, PostgreSQL **18.7**, installed dependencies and an explicit
Chromium executable. The executed browser was Chrome Headless Shell
**147.0.7727.57**. The executor denies Unix-domain sockets, so the full
PostgreSQL selection uses the published 007S loopback-TCP adapter without
editing the original PostgreSQL helper.

```bash
export NODE_ENV=test
export PATH=/absolute/node-22.24.0/bin:/absolute/postgresql-18.7/bin:$PATH
export CHROMIUM_PATH=/absolute/chrome-headless-shell
export PF_007S_TCP_ADAPTER=1
export MAX_P005_EXPECT_PG_MAJOR=18
export MAX_P005_REQUIRE_EXPECTED_PG=1

node --require /absolute/007S/scripts/qualification007s/tcp-postgres.cjs \
  --test --test-reporter=tap --test-concurrency=1 \
  test/livingWorkspace*.test.js \
  test/workspaceFieldModel007r.test.js \
  test/workspaceSpatial007rBrowser.test.js \
  test/tenantSelectorSync.test.js \
  test/clarityReviewUiSafety.test.js \
  packages/max/workspace/tests/workspace.test.js \
  test/maxWorkspaceDependencyInjection.test.js \
  test/maxSpatialOwner007u.test.js
```

Run with no repository `.env`, database targets, provider credentials or Scout
authority keys configured. The application browser fixture creates its own
loopback PostgreSQL database and constructs a synthetic child environment with
workers and providers disabled. It uses the existing legacy fixture startup;
this task does not rerun the restricted/combined-mode or populated cutover lanes.
007S's restricted-role results remain attributed to frozen 007R.

## Scope and release disposition

The isolated implementation contains product context wiring, tests and this
guide. No new database schema, route family, dependency, grant, workflow,
approval mechanism or operational dispatcher was added. Existing API endpoints
remain the owners.

Full nine-job policy, hosted CI, restricted-runtime cutover, historical replay
and representative restoration were not performed for 007U. Prior results are
not reattributed to this branch. Existing P0 and production gates remain in
force. **007U was not deployed or activated.** Demo work was outside this build.
