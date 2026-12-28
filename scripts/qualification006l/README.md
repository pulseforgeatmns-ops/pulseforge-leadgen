# 006L receipt qualification

Use the isolated four-commit candidate on top of 006K in a clean full checkout.
Require the pinned objects listed in run.sh, Linux non-root, Bash, Git, OpenSSL,
Node 22, PostgreSQL 18.7 binaries on PATH and cached lockfile packages.
Use a disposable loopback-only environment without service credentials, PG
settings or database URLs. Do not run the operator CLI.

    npm ci --offline --ignore-scripts --no-audit --no-fund
    bash scripts/qualification006l/run.sh

The driver verifies the K tree and exact seven-path delta to HEAD. It sources
the unmodified K runner from its temporary lab setup onward in a subshell.
The two rounds use R7, X, the two-file temporary fallback and this HEAD.
The fallback still has R7's zero-row refresh reporting issue and all three
receipt defects. Its replay only demonstrates continuity for valid events.
The strict K assertions must pass before the added alias, receipt race and
calendar tests. A callback after the last read may still race the transport.
Count committed effects separately. All history and transport are injected.

For a failing baseline, run node --test test/qualification006kContracts.test.js
on K, then on a disposable R7 archive with test/helpers/brevo006k.cjs and
test/qualification006k*.test.js copied from K and the same dependencies.
Expect three failed subtests plus the aggregate parent on each.
Run the independent full-regression workflow jobs separately. This exercise
does not authorize deployment, recovery traffic or production database use.
