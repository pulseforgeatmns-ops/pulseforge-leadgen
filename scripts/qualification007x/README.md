# 007X restricted Workspace acceptance

This is test tooling only. [REPORT.md](REPORT.md) records the runs and limits.
The launcher tests two clean, detached application trees. It loads the
reference toolbox directly from Git. The application never runs from X.

| Input | Commit | Tree |
| --- | --- | --- |
| W under test | `7ed192125a6c878a4f9fd431b6c53229bf823ee0` | `5ced7772efefacf0a865f2b87e4794c26f69cc55` |
| S toolbox | `9be2ad0af52a5531dde5f1a9736fb9a16d55d89b` | `5ffa05d286355ff85afd028d2739a3c8344dea84` |
| R control, parent of S | `14647b93246c087cde707082ebe0621ed077a1f2` | `650bbd35258bac9bc163e876012dd6321ca4d3de` |

## Reproduce on an isolated Linux host

Use a non-root account, Bash, Git, Python 3, Node 22.24.0, PostgreSQL 18.7
client and server tools, and Chromium 156.0.8078.79. Use absolute paths
without spaces. Provide loopback networking only for testing. Keep the
browser sandbox exception in these Puppeteer fixtures confined to a
disposable host. Start with a full clone containing X and S. In a single
branch clone fetch S before disconnecting from GitHub.

```bash
git switch feat/living-workspace-restricted-acceptance-007x
git fetch origin refs/heads/feat/living-workspace-spatial-qualification-007s
git cat-file -e 9be2ad0af52a5531dde5f1a9736fb9a16d55d89b^{commit}
```

Supply installed offline dependencies matching the shared R/W lockfile.
If using a prepopulated npm cache, the following is one way to prepare them.
No previous rehearsal directories, live credentials, private artifacts or
pre-existing databases are inputs.

```bash
export PATH=/opt/node-22.24.0/bin:/opt/postgresql-18.7/bin:$PATH
export CHROMIUM_PATH=/usr/bin/chromium
PUPPETEER_SKIP_DOWNLOAD=true PLAYWRIGHT_SKIP_BROWSER_DOWNLOAD=1 npm ci --offline --no-audit --no-fund
```

The tools must run in a clean environment with only PATH and HOME supplied.
On a host with locally unpacked PostgreSQL libraries, make the matching
libraries available to its executables even after `env -i`. Provide a private
writable temporary volume and enough space for local clones and clusters.
No repository .env or inherited database or Scout authority settings are
permitted. Do not supply any provider keys.

```bash
umask 077
private=$(mktemp -d)
bash scripts/qualification007x/run.sh "$private/evidence"
# Inspect only after the launcher finishes. Its exit is authoritative.
cat "$private/evidence/report.json"
python3 -B -O scripts/qualification007x/validate.py "$private/evidence"
```

Use a fresh evidence path for each attempt. Every lane retains its invocation,
raw exit, output, before/after identities and residual lock check. Failed
lanes propagate to the overall exit. The validator compares all hierarchical
paths including suites against the frozen W TAP inventory stored here.
A raw exit of 2 on a deliberately inherited PGHOST is a pre-setup refusal.
Keep private logs local. Do not commit logs, database copies or credentials.

## What runs

1. The unchanged S `run.sh ... restricted` and S validator exercise R.
   S uses its own flags and its original disabled research gate. Its weekly
   clock can still register a disabled timer. No research authority is supplied.
2. W runs once at 1440 × 900 and once at 900 × 700, sequentially. Each
   invocation creates a private PostgreSQL cluster, database and browser,
   tests both tenants, stops and restarts the API against the same database,
   then drains the fixture pools and stops PostgreSQL. Compare the two
   independent preparation receipt IDs. The TCP adapter from S only changes
   the disposable transport and version probe.
3. The unchanged W affected selection runs serially with the S transport
   adapter and an offline loopback guard. The synthetic private-gateway DNS
   fixture must resolve to loopback. The selection runs in W's original
   fixture modes. The legacy DDL trace stays separate.
4. `validate.py` verifies the private evidence, including SQL completion
   coverage, startup phases, read-only policy probes, render totals, physical
   fingerprints and teardown. It writes the observed ordered W names beside
   the raw TAP. It compares multiplicities independently of ordering.

## Fixture and instrumentation boundaries

`fixture.cjs` checks the original S fixture SHA-256 and extracts its helper
declarations and contiguous owner/setup block up to the server spawn.
The sole substitution inside that block identifies W as the source of
owner preparation receipts. The harness supplies its own restart and resource
lifecycle. It retains S's seed, prerequisites, 74-component preparation,
four protected migrations, owner transfer, runtime manifest, operation
installers, Emmett marker and preflight. Additional synthetic data consists
of a client login and one extra same-name prospect per tenant. The original
quarantine placeholders establish no operational eligibility.

`observe.cjs` loads before the actual `scripts/database/start-runtime.cjs`.
The application boots Max normally, with no Gemini key, answer adapter,
memory-runtime injection or preflight substitution. S's provider denial and
loopback binding preload stays in place. All worker and queue flags are off.
For W the existing weekly clock receives its own null timer argument because
the ordinary worker flag alone still registers that disabled timer. The
clock's normal gate must report unarmed and no catch-up run. The server's
generic scheduled-clock log alone does not prove a timer was registered.

The observer attributes client SQL to the Express request or startup.
It records statement digests, DDL classification, server command tags,
affected-row counts and SQLSTATEs. It correlates by physical pg Query,
including concurrent identical statements. Private child IPC runs the
unchanged read-only runtime policy on the already validated app pool and
reads the actual role and effective schema CREATE. A separate restricted
pool issues the ten expected denied reads. These probes have no public route.
The observer depends on the pinned pg implementation and fails on an
unrecognized query. No SQL parameters are logged.

Both tenant shells load before the continuous snapshot. The W fingerprint
helper covers all public tables except session, combining complete row
content with xmin. The test also checks DML command counts and nine
outbound-related fingerprints from before startup through stop. Reopening
Max in one page must keep its conversation. Tenant changes must clear it.
The reload contract covers authenticated cookies, selected identity, mode,
Details pin, geometry and lock. The Investigation pin is transient per field
mount. No durable cross-restart Max conversation is assumed.

`journey.test.cjs` holds a real completed HTTP answer through the Chromium
debugging protocol and a real consumed render receipt through a browser
promise. Neither delayed result is invented. It checks both newer manual
navigation and actual tenant switches. The two HTML documents reference a
remote font stylesheet. Browser interception must abort it before transport.
Any external HTTP response or other external HTTP request fails the test.
