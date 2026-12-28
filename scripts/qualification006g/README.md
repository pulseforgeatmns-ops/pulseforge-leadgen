# 006G local qualification

Use an unprivileged, offline Linux test environment with a clean full Git
checkout including the commits named in run.sh and their parents. Install
Bash 4+, Git 2.31+, tar, OpenSSL, Node 22 and PostgreSQL 18.7 (server and
client tools on PATH). Use a process reaper, temporary disk space, a local
Chrome/Chromium and loopback-only network access. Clear inherited database
settings and application secrets. Install dependencies from a populated
npm cache. Do not point any of these commands at a running database.

```bash
npm ci --offline --ignore-scripts
export NODE_ENV=test PF_DISABLE_BACKGROUND_WORKERS=1
git rev-parse HEAD 'HEAD^{tree}'
bash scripts/qualification006g/run.sh
node --test --test-reporter=tap --test-concurrency=1 test/{qualification006gPostgres,livingWorkspaceAuthenticatedGatewayPg18}.test.js
```

The runner checks merge 092abbd10bda958fb90212da3d2e68eccf0b00bc with R3
first and 006F second. It runs the E harness from its own Git object against
R3, X, a temporary two-blob fallback on R3 and this clean HEAD. No fallback
ref is created. Each round repeats the normal and fault scenarios, checks
all target trees and compares redacted results. One primary 12-cell matrix
per round counts toward the required 24. Additional fault cells are controls.

The temporary scenario adds a separate synthetic schema and SELECT-only
reader on the same disposable database after migration. Both C and F must
read the same three events as one send and treat a 30-day-old verification
as stale one millisecond later despite a recent check. The reader has no
public runtime grants. The separate mapper test isolates bootstrap and
correlation as in the release fixture and sends the real event persistence
SQL to a restricted role. Only the verifier is stubbed for the CRM write
test. Draft evidence changes are made by the fixture owner and never by
the review interface. The one-row check on refresh is candidate-only.
The disposable fallback retains R3's zero-row response defect.

## Matched regressions

Run the following from each detached R3 and candidate checkout, with
the same tools and egress restrictions. Use a fresh temporary directory
for each workflow job. Follow scripts/qualification006f/README.md for
the full nine local jobs, raw AMO and Scout, queue tests and the E phase
map. Substitute R3 and 006G for the job targets only. Do not run the
older cutover profile against these revisions. Use the workflow timeouts
and include the native Anchor tablet step. Record skips and raw failures
even if the ratchet accepts them.

```bash
node --test --test-reporter=tap --test-concurrency=1 test/{anchorDailyOutboundEmmettSnapshotPostgres,anchorAcquisitionVerificationTimestamps,anchorScopedResumeCrmPreparationPostgres}.test.js
git status --porcelain
git rev-parse HEAD 'HEAD^{tree}'
```

For the candidate also run the serial 70-test recovery selection.

```bash
node --test --test-reporter=tap --test-concurrency=1 test/runtime*005*.test.js
```

Local success provides no historical replay, restore, hosted CI or production clearance.
