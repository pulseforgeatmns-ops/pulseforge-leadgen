# 006U reviewed snapshot and cross-release intake

Use a detached clean 006U checkout with full Git history including R14, 006T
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
  bash scripts/qualification006u/run.sh "$mode"
done
```

The inventory columns are the number of TAP successes under the complete
test path on detached 006T ordinary, R14 ordinary, 006T HTTP, R14 HTTP,
then the path. Generate controls separately per pin and mode using
PF_006J_ROUND set to 0 or 1 with the isolated test environment and

```bash
node --test --test-reporter=tap --test-concurrency=1 test/scoutReplenishmentReliabilityQueuePostgres.test.js
```

Use the maximum multiplicity of each path for each mode. Require 36 and
37 respectively, including nested intake tests. The inherited N tail
requires 43 passes including the seven ordered promotion checks. Only
temporary drivers use the updated counts. The O lifecycle check requires
12 drained clusters per two-round invocation. The temporary R14 fallback
contains just the established lock contract and restricted caller changes.
It lacks U's canary binding, pinned promotion and inherited refresh and
Brevo corrections. It is never a standalone release candidate.

Run all jobs defined in .github/workflows/full-regression.yml separately,
with the Anchor tablet step and the reviewed AMO ratchet. Run Max alone
under one 1,800-second deadline. Compare all 24 R1K summaries, 1,370
boundaries, fencing and the existing TODO with 006S. Do not dispatch CI.
No live activation or operational permissions follow from this profile.

The scout step first requires the T archive with only the queue fixture
overlaid to reject the B receipt at C planning. The original T same-release
and R14 unchanged controls pass separately. No control writes to a Git
source. Detached controls yield 36/37 for T and 35/35 for R14. The U union
adds assertions within the existing closure case. Run the two release
snapshot tests plus three U tests separately from the queue inventory.
The 124432-byte offline fixture is synthetic. Identity gate coverage does
not establish replay of the original Felton document. Use only local
transport doubles. Never fetch the reviewed website.

Each invocation prints its private temporary directory. Retain logs outside
Git. The HTTP admission artifact belongs to the private checkout parent.
The three spend assertions cover independent scenarios, not a shared bill.
