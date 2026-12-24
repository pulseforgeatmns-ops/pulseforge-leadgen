# 006P qualification

Use a non-root Linux host restricted to loopback. Use full Git objects,
Node 22, PostgreSQL 18.7 binaries, OpenSSL, Bash, Python 3 with PyYAML,
Chromium at /usr/bin/chromium and the offline lockfile cache. Supply no
service URLs, credentials or provider settings. Start from the 006P tip.

    lab=$(mktemp -d)
    git worktree add --detach "$lab/R" 2740b1aec00b7711606569304e54d5501c2c8a97
    git worktree add --detach "$lab/N" d6099b0d6103ed92f232dc97f3770c7918b97ec1
    git worktree add --detach "$lab/P" HEAD
    cd "$lab"
    for d in R N P; do
      (cd "$d" && npm ci --offline --ignore-scripts --no-audit --no-fund)
    done
    for d in R N; do
      (cd "$d" && NODE_ENV=test node --test test/maxReliabilityOutboundAdapterPostgres.test.js)
      (cd "$d" && bash ../P/scripts/qualification006o/run.sh max)
    done
    cd P
    p=scripts/qualification006p/run.sh
    bash "$p" focused
    bash "$p" trials
    bash "$p" faults
    bash "$p" cutover
    bash "$p" cutover
    python3 scripts/qualification006o/coverage.py
    NODE_ENV=test node --test --test-concurrency=1 test/runtime*005*.test.js

Run each lane independently, save each status and preserve both complete
cutover invocations. The output directory is printed at the start. Keep
logs private and outside Git. A failed observer or trace returns nonzero
even for the baseline. Do not rerun trials to select a passing sample.

The regression test on HEAD~2 injects only the indicated SQL exception.
Use a disposable checkout of that commit and run
`node --test test/maxClaimCollision006pPostgres.test.js` before the
same command on HEAD. The winner states and audit writes use real SQL.

The paired trials run the original 006O observer unchanged in both
detached trees. Five connections meet at barriers for each of two
recipients. The revised-key conflict on caller B is intentional and
must remain blocked. Other subject collisions can occur for identical
keys. The observer's final errors.length assertion counts raw SQL
exceptions even when the ledger correctly returns in-progress. trace.py
checks caller decisions, attempts, audit states, distinct calls and exact
replay independently. Never infer correctness from an exception count
or expand the allowed response codes.

The cutover uses O's lifecycle adaptation in a throwaway directory.
The earlier N ancestry and delta checks still inspect N. The actual
matrix candidate is the separately checked detached P HEAD. Compare the
printed commit and tree with both round C entries. Preserve the R9
two-file fallback limits (mailbox-only succession, zero-row refresh,
pre-006L Brevo and the original Max subject classification). Never
transfer schedules or activate a provider.

Run the existing full-regression.yml matrix shell commands on P and
Max and Anchor on R and N. Apply each job's env and original timeout,
including the native tablet step before Anchor. Use system Chromium in
place of google-chrome. Run the unchanged AMO ratchet separately. The
006O policy.py CLI only accepts R and N. For P extract the same YAML
commands directly without changing that CLI. No hosted dispatch.
