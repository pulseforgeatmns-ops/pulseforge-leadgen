# 006K local qualification

Use a clean full Git checkout containing the pinned commits in run.sh, a non-root
Linux account with Bash, Git, OpenSSL, Node 22, PostgreSQL 18.7 binaries on PATH,
and cached lockfile dependencies. Use a disposable environment with loopback
only and no inherited service credentials, database URLs or PG settings.

```bash
npm ci --offline --ignore-scripts
git rev-parse HEAD 'HEAD^{tree}'
bash scripts/qualification006k/run.sh
git status --porcelain
```

The runner checks the R7-first merge and the seven unchanged release paths.
It reuses E's two rounds, X, the two F blobs and the 006G and 006J fixtures.
Each round builds a disposable R7 fallback without publishing a ref. That
fallback retains the release zero-row refresh limitation. The runner compares
round results before running the strict release contracts. **A nonzero exit
is required while any contract fails**, even after matching cutovers.

## Interpretation

The new callback fixture uses real Express JSON byte capture, webhook auth,
send correlation, PostgreSQL transactions and receipt lookup. The fixture
owner creates isolated tables. A restricted login serves the routes. The
test installs the pool in the module cache and marks the prepared schema
managed. Only the recovery script's live database identity SELECT is answered
by the test adapter. All other recovery queries execute on the restricted
connection. This does not verify the production role, grants or startup.

The two webhook paths receive loopback HTTP only. History GETs return
in-memory records. No operator CLI is invoked. Secrets are ephemeral. Mira
bootstrap and downstream mission observation, Max signal, learning and ICP
rescoring are stubbed. The test awaits deferred handlers, counts consumer
calls, and checks actual CRM opt-out writes. The test never sends an email.
A controlled COMMIT barrier and a trigger fault exercise visibility and
rollback. The public exact-copy commitment is used only to address a synthetic
receipt. Execution and approval rows are seeded and checked for changes.

The callback test mounts the candidate, fallback and candidate Express routers
on fresh loopback listeners with the same populated callback database. The
independent verification and exact consumption scenarios still use the 006J
process restart tests and their own databases. The general startup matrix uses
E's populated fixture. None of these is a production restore or live webhook.

## Focused commands

Run each independently to retain failures. Leave PF_006K_ROUND unset outside
the runner.

```bash
export NODE_ENV=test PF_DISABLE_BACKGROUND_WORKERS=1
node --test --test-reporter=tap --test-concurrency=1 test/anchorDailyOutboundBrevoWebhook*.test.js
node --test --test-reporter=tap --test-concurrency=1 test/qualification006k*.test.js
node --test --test-concurrency=1 test/runtime*005*.test.js
```

For the release control, archive R7 into an empty temporary directory and
copy only test/helpers/brevo006k.cjs and test/qualification006k*.test.js
from the candidate into that archive. Use the same cached dependencies and
run the second command. Use unmodified clean checkouts for policy jobs.

The strict checks expose three release findings on R7. A delivery that commits
during the history GET is posted again because recovery consults the original
receipt. Constraints prevent a second effect. Both routes attribute a valid
email even when the recipient field conflicts. The timestamp selector accepts
February 30 through Date.parse normalization. Keep these failures outside
the allowed baselines. Future corrections need a separate authorization.

Use the unchanged workflow commands, timeout and AMO ratchet from
.github/workflows/full-regression.yml on each pinned build, substituting the
same local Chromium binary for Chrome. Follow scripts/qualification006j/README.md
for raw AMO, Scout, gateway and legacy capacity comparisons and
test/qualification006h.md for Signal repetitions and the cleanup probe.
Inventory retries separately. A green policy run cannot clear the strict
receipt failures or any P0 gate.
