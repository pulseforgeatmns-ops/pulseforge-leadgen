# LIVING-WORKSPACE-007R — Spatial interface restoration

The authenticated Command Deck now uses the original V1.2 business field and
working-panel composition with the existing canonical server projection.
This is a scoped interface candidate, not full release or production acceptance.

## Pinned inputs

| Input | Commit | Tree |
| --- | --- | --- |
| 007Q implementation base | `a2e870c2096e2881dce51c7a2c81ba5b3b696dd8` | `6cdae2dd025af2cabfbdd6e5cadb15393e350db3` |
| Original V1.2 foundation | `aed8ad1256b8642d246918a4f63f021198c4ecb3` | `46dda51aad9b909b949e1e2c909b348e0a366de4` |
| Authoritative release | `c460eee7fb4f4bef8dbbe599ddbc00bf268b37ab` | `e8e29f13a29bb332eaa113e4caf49e96306cb08c` |

The new branch starts at Q. The source branches are unchanged. No changes to
server routes, canonical projection services, tenant coordination, the response
guard, session handling, migrations, grants, dependencies, workflows or failure
baselines are included.

## Implementation boundary

- `workspace-model.js` adapts authenticated canonical records into the field.
  It excludes foreign, duplicate and unsupported identities. Missing progress,
  verification and evidence stay unavailable; no prototype business records or
  scores are supplied.
- `business-field.js` and `workspace-geometry.js` adapt the original foundation's
  `spatial-field.mjs` and `layout.mjs`. The stylesheet scopes its V1.2 composition
  to the new root. The prototype store, fixture, simulated Max and operational
  dispatcher are not loaded.
- `workspace-field.js` implements domain navigation, the Operations, Entities
  and Objectives lenses, the following Details and Investigation panels, pinning,
  layout locking, docking, floating, resizing, minimizing and field navigation.
  Preferences contain only validated presentation values under the existing
  operator/tenant scope. Canonical business records are not copied into them.
- `spatial-deck.js` retains canonical selection, company detail, existing mode
  preferences and navigation identity validation. A navigation receipt requires
  the selected field card or matching Details record actually to be visible.
  Pinned Details cannot falsely acknowledge another hidden selection.
- The HTML loads the field in the actual authenticated page. Refresh delegates
  to the existing request owner; Daily brief exposes the existing briefing.
  Existing Max conversation ownership and operational authority are unchanged.

## Required checks

The final affected selection passed **32/32**, with zero failures, skips,
cancellations or TODOs. Its duration was 39.62 seconds under Node 22.24.0.

The browser test uses the actual login, shell, tenant selector, Express server,
six-phase startup and canonical HTTP responses. It does not strip application
scripts, inject a projection or call a renderer directly.

| Acceptance | Evidence |
| --- | --- |
| Actual authenticated startup | Spatial field present at 1440×900, 1180×820 and 900×700 |
| Canonical shared identity | Domain → stored prospect; Details and Investigation bind to that record |
| Following and pins | Details can remain pinned while Investigation follows the selected objective; Investigation can pin independently |
| Presentation controls | Lock prevents movement; keyboard movement and resize work; floating layout survives a real page reload |
| Mode continuity | Explore, Spatial and Focus preserve selection and pins without new requests |
| Existing company navigation | Stored company opens and return restores focus to View company |
| Receipt accuracy | A hidden target behind differently pinned Details receives no rendered receipt; a visible matching target does |
| Tenant isolation | Actual selector clears old field and panels; a real delayed A success delivered after B renders cannot replace B |
| Stale failure | A real held B response failed after switching to A cannot disturb A |
| Write footprint | Field, panel, company and mode interactions issue no new requests and preserve all observed ordinary table contents and physical row versions |
| Preference boundary | Scoped saved envelope contains geometry/lens values and no business record contents |
| Related regressions | Existing presentation, Max navigation contract, projection and selector checks pass |

The new PostgreSQL helper uses the established corrected 004Z fixture contract
with synthetic tenants, users and CRM records. It starts a new local PostgreSQL
cluster and refuses an inherited repository `.env`. Its application environment
is explicitly constructed with synthetic credentials and workers disabled.
Transport is loopback-only. `pending_comments` is a fixture stand-in and supplies
no historical schema provenance.

**This new real-shell fixture uses a disposable PostgreSQL owner login and the
legacy startup configuration. It is not a restricted-role or combined-mode
qualification.** No restricted database grants were expanded or changed.
Session persistence is excluded from the navigation fingerprint comparison;
the comparison begins after initial model loading and before field interactions.
It does not claim startup is globally write-free.

## Reproduction

Requirements: Node 22, PostgreSQL 18 binaries on PATH, an unprivileged Linux
account, installed project dependencies, and a Puppeteer-compatible Chromium
executable. The executed toolchain was Node 22 and PostgreSQL **18.7**, with
Chrome Headless Shell **147.0.7727.57**. Chrome differs from earlier qualification
environments; no earlier hosted/browser results are reattributed to this branch.

```bash
npm ci --ignore-scripts

export NODE_ENV=test
export CHROMIUM_PATH=/absolute/path/to/chrome-headless-shell
export PATH=/absolute/path/to/postgresql-18.7/bin:$PATH

node --test --test-reporter=tap --test-concurrency=1 \
  test/workspaceFieldModel007r.test.js \
  test/workspaceSpatial007rBrowser.test.js \
  test/livingWorkspacePresentationBrowser.test.js \
  test/livingWorkspaceMaxNavigation.test.js \
  test/livingWorkspaceProjection.test.js \
  test/tenantSelectorSync.test.js
```

`WORKSPACE_SCREENSHOTS=/absolute/output/directory` optionally captures the real
authenticated field and selected record at each viewport. Screenshots and raw
TAP stay outside Git.

## Observations and limitations

- The environment's `/usr/bin/chromium` launcher pointed to a missing executable.
  That first browser attempt failed before any application assertion. The
  compatible headless-shell binary was then supplied explicitly.
- The original shared PostgreSQL harness requires Unix-domain sockets, which
  this executor denies. The new disposable helper uses PostgreSQL's supported
  TCP-only loopback transport. Existing tests and harnesses were not weakened.
- An initial integrated attempt exposed a floating-panel stacking problem.
  The focused panel now has the higher stacking order. Browser-context cleanup
  was also moved to each subtest. The final selection passed after correction.
- Earlier in development the affected selection passed 32/32. The stricter
  reload, stale-failure and pinned-receipt selection passed 32/32 under the
  executor's default Node 24.24.0 (42.08 seconds), then passed 32/32 under the
  prescribed Node 22.24.0 (39.62 seconds). Test counts alone do not describe
  those additional assertions.
- The source projection currently supplies prospects, objectives and missions.
  This restoration does not create richer CRM evidence or missing object types.
- This task does not qualify live Max context handoff, operational actions,
  content-review activation, mobile phone layouts, all 140 Living Workspace
  tests, full policy jobs, cutover, hosted CI or a deployed demonstration.
- Existing P0, historical replay, representative restoration and production
  gates retain their prior dispositions. No production activation is authorized.

## Changed paths

```text
public/command-deck.html
public/command-deck/spatial-deck.js
public/command-deck/business-field.js
public/command-deck/workspace-field.css
public/command-deck/workspace-field.js
public/command-deck/workspace-geometry.js
public/command-deck/workspace-model.js
test/helpers/workspaceSpatial007r.cjs
test/workspaceFieldModel007r.test.js
test/workspaceSpatial007rBrowser.test.js
scripts/qualification007r/README.md
```
