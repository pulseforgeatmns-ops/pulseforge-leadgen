# LIVING-WORKSPACE-007S — Frozen spatial interface qualification

**Scoped local qualification: GO. Production activation: NO-GO.**

007S contains qualification tooling only. The tested application is frozen
007R, not a new product implementation. The demo was not deployed or updated.

## Verified inputs

| Input | Commit | Tree |
| --- | --- | --- |
| Frozen 007R target | `14647b93246c087cde707082ebe0621ed077a1f2` | `650bbd35258bac9bc163e876012dd6321ca4d3de` |
| Frozen 007Q control | `a2e870c2096e2881dce51c7a2c81ba5b3b696dd8` | `6cdae2dd025af2cabfbdd6e5cadb15393e350db3` |
| Authoritative release | `c460eee7fb4f4bef8dbbe599ddbc00bf268b37ab` | `e8e29f13a29bb332eaa113e4caf49e96306cb08c` |

The source remote heads matched their pins. R and Q remained clean. All 20
tracked `test/livingWorkspace*.test.js` files are byte-identical between Q and R.
Qualification preserves existing assertions, timeouts and failure baselines.

## Required checks

The final launcher completed all three lanes with exit 0. Counts overlap and
are reported independently, not added into a unique-test total.

| Required selection | Final result | Duration |
| --- | --- | --- |
| All 20 tracked Living Workspace files | **140/140** | 54.50 s |
| Published 007R affected selection | **32/32** | 38.95 s |
| Published browser assertions against restricted/prepared startup | **4/4**: three viewport subtests and their parent | 34.99 s |
| Independent saved-evidence validator, optimized Python | PASS | — |
| Inherited external database target refusal | Exit 2 before fixture creation | — |

Every completed lane had zero failures, skips, cancellations and TODOs.
The required real-shell browser cases used 1440×900, 1180×820 and 900×700.
They logged in normally, loaded the actual Command Deck scripts, selected
canonical records through the spatial field, pinned working panels, exercised
layout controls and reload, opened a linked company and returned focus. Real
delayed successes and failed responses from the previous tenant could not
replace the current tenant's field, selection or panels.

The dedicated 140-test suite includes its original authenticated gateway,
privilege, immutable-history and production-shaped rehearsal checks. Those
independent fixtures do not establish real-shell spatial behavior; the new
restricted lane supplies that evidence separately.

### Restricted/prepared application evidence

- The actual `scripts/database/start-runtime.cjs` entrypoint executed with
  `PF_DB_RUNTIME_ROLE=pulseforge_runtime` and `PF_PREPARED_RUNTIME_SCHEMA=1`.
- Actual `current_user` and `session_user` were both `pulseforge_runtime`.
  Effective schema CREATE was false. Unchanged runtime policy verification
  passed before and after the browser journey.
- All six startup phases and the final completion event succeeded. Health
  returned 200 before the browser began.
- The owner applied the four existing protected migrations in dependency order
  with the established ownership transfer. Ordinary runtime SELECT was denied
  with `42501` on all ten protected tables before and after the journey.
- The existing runtime grant manifest and operation installers were used
  unchanged, including the owner-installed Emmett marker. No runtime privilege
  was widened to make the interface pass.
- An observer recorded **1,473 runtime SQL calls and zero DDL statements**.
  It logged statement digests and DDL classifications, not SQL values.
- The original 007R assertions verified no new requests or changes to ordinary
  data and physical row versions during navigation, panel, company and mode
  interactions. Session persistence is outside that fingerprint comparison.
- The application stopped, both tracked pools drained their physical clients,
  and the disposable PostgreSQL postmaster was confirmed inactive.

The three viewport cases share one freshly created synthetic database and use
separate browser contexts. This is not three independent database rehearsals.
Startup and the first model load are outside the navigation fingerprint
window; the result does not claim globally write-free startup.

## Fixture provenance

`restricted-fixture.cjs` exports the existing fixture declarations from the
prefix of `test/databaseRuntimePostgres.test.js` before its first test
registration. The original test file is not edited. The same seed, compatibility
prerequisites, initialization entrypoint and owner preparation CLI are used.
The owner CLI completed **74 ordered preparation components**. This is a fresh
fixture-preparation result, not a rerun of the historical 57-phase recovery
matrix or the 70-case recovery selection.

Additional synthetic prerequisite columns follow that runtime test's existing
populated setup. The empty `email_events` prerequisite follows the published
005T recovery fixture. Synthetic tenants, credentials, CRM records, objectives
and missions are then inserted for the unchanged 007R browser assertions.
The four protected migrations use the role separation established by 004Y.
No fixture schema is presented as authoritative deployment provenance.

The runtime base fixture's quarantine placeholders are not recovery decisions
or evidence of the complete operational quarantine contract. The restricted
interface rehearsal does not requalify Scout recovery authorization, permanent
quarantine behavior, provider terminals or production data prerequisites.
The protected tables in this particular browser fixture start empty. Populated
protected-history evidence belongs to the separate unchanged dedicated suites.

## Executor transport adapter

This executor denies Unix-domain sockets. `tcp-postgres.cjs` changes only two
specific calls in the existing disposable harness:

1. A `pg_ctl start` with an initialized, private temporary data directory,
   loopback bind and private socket directory uses `-k ''` instead.
2. The exact running-server version probe connects to `127.0.0.1` at the same
   fixture port instead of that private socket directory.

The SQL, roles, ports, startup retries, version assertions, teardown commands
and test source remain unchanged. The adapter verifies temporary directory
ownership and permissions and requires an explicit test flag. It is inactive
in isolated forked children whose explicit environments omit that flag.
All observed server versions were PostgreSQL **18.7**.

The runtime application retains the existing loopback-only provider denial
preload. Both Scout scheduling flags were false; provider credentials were
absent. No live provider traffic, sending, production access or activation was
part of this task.

## Observations and unsuccessful attempts

| Attempt | Recorded result | Attribution |
| --- | --- | --- |
| Initial complete Living Workspace run | 139/140, exit 1; 004Y child exited | Launcher defect: `fork()` inherited the adapter preload while deliberately omitting its flag |
| Independent issuer-child control | Exact adapter refusal and child exit 1 reproduced | Confirms that launcher cause; no product correction |
| Corrected complete Living Workspace run | 140/140 | Unchanged tests |
| Final complete launcher | Living 140/140, affected 32/32, restricted 4/4 | All exits 0 |
| Frozen Q production-shaped control | 1/1, exit 0 | Same corrected adapter, unchanged Q |
| Restricted fixture attempt 1 | Owner preparation stopped at `api_routes`, `42703` | The runtime base's minimal `agent_log` lacked `status` |
| Restricted fixture attempt 2 | Owner preparation stopped at `linkedin_scout`, `42703` | Missing fixture `prospects.linkedin_url` |
| Restricted fixture attempt 3 | Owner preparation stopped at `open_signal`, `42P01` | Missing fixture `email_events` prerequisite |
| Restricted fixture attempt 4 | Synthetic client insertion refused with `23502` | Fixture omitted the prepared schema's required slug |
| Restricted fixture attempt 5 | 4/4, exit 0 | All three real-shell viewport cases; 1,473 SQL calls, zero DDL |
| Final restricted lane | 4/4, exit 0 | Adds final privilege, DDL and physical-client cleanup assertions |

Raw unsuccessful exits are retained separately. They were not waived or turned
into passing application assertions. The successful final evidence does not
erase those development attempts.

## Reproduction

Use a clean checkout of frozen R and a checkout containing these S tools.
Provide Node **22.24.0**, PostgreSQL **18.7**, installed project dependencies
and Chrome Headless Shell **147.0.7727.57** (the executed browser version).
The Chrome version differs from earlier hosted qualification environments.
Do not configure database targets, Scout authority keys or a repository `.env`.

```bash
export PATH=/absolute/node-22.24.0/bin:/absolute/postgresql-18.7/bin:$PATH
export CHROMIUM_PATH=/absolute/chrome-headless-shell

bash /absolute/007S/scripts/qualification007s/run.sh \
  /absolute/frozen-007R /absolute/new-evidence-directory all

python3 -B -O /absolute/007S/scripts/qualification007s/validate.py \
  /absolute/new-evidence-directory
```

Individual modes are `living`, `affected` and `restricted`. Every invocation
requires a new evidence directory. The runner validates the exact R commit and
tree before and after execution, constructs a clean child environment and
preserves every child exit. Saved TAP inventories include full subtest paths
and multiplicities. The validator checks original exits, exact totals,
restricted identity, SQL observation and cleanup without rerunning tests.

## Remaining gates

The exact R hosted lookup returned no matching push, pull-request or manual
dispatch runs. **Hosted CI remains unverified; no workflow was dispatched.**
Full nine-job regression policy, managed cutover/fallback, representative
restoration and historical migration replay were not rerun here. Prior results
remain attributed to their original revisions. P0, Scout #1072, credential
custody, retention and production-clearance requirements remain separate.

No product files, migrations, grants, dependencies, workflows or failure
baselines changed. Only the isolated qualification tooling branch was published.
There was no PR, release merge, demo deployment or production activation.

## Tooling inventory

```text
scripts/qualification007s/README.md
scripts/qualification007s/tcp-postgres.cjs
scripts/qualification007s/restricted-fixture.cjs
scripts/qualification007s/restricted-browser.test.cjs
scripts/qualification007s/observe-runtime.cjs
scripts/qualification007s/run.sh
scripts/qualification007s/validate.py
```
