# 006T Scout window reconciliation

Use a detached clean 006T checkout with full Git history including R13, 006R
and the earlier qualification objects. Use an unprivileged Linux account
with Node 22.24.0, offline lockfile dependencies, PostgreSQL 18.7 binaries,
OpenSSL, Bash, Git, GNU utilities and Python 3. Restrict network traffic to
loopback. Supply no PG, provider or deployment environment. Use a private
empty parent directory for the checkout. The HTTP test exclusively creates
a synthetic admission.json there. Keep it outside Git and use a fresh
parent directory for each new Scout invocation.

```bash
set -e
for mode in scout focused recovery cutover cutover; do
  bash scripts/qualification006t/run.sh "$mode"
done
```

The inventory columns are the number of TAP successes under the complete
test path on detached 006R ordinary, R13 ordinary, 006R HTTP, R13 HTTP,
then the path. Generate controls separately per pin and mode using
PF_006J_ROUND set to 0 or 1 with the isolated test environment and

```bash
node --test --test-reporter=tap --test-concurrency=1 test/scoutReplenishmentReliabilityQueuePostgres.test.js
```

Use the maximum multiplicity of each path for each mode. Require 36 and
37 respectively, including nested intake tests. The inherited N tail
requires 43 passes including the seven ordered promotion checks. Only
temporary drivers use the updated counts. The O lifecycle check requires
12 drained clusters per two-round invocation. The temporary R13 fallback
contains just the established lock contract and restricted caller changes.
It lacks T's canary binding, pinned promotion and inherited refresh and
Brevo corrections. It is never a standalone release candidate.

Run all jobs defined in .github/workflows/full-regression.yml separately,
with the Anchor tablet step and the reviewed AMO ratchet. Run Max alone
under one 1,800-second deadline. Compare all 24 R1K summaries, 1,370
boundaries, fencing and the existing TODO with 006S. Do not dispatch CI.
No live activation or operational permissions follow from this profile.
