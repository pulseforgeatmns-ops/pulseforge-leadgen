# 006R isolated qualification

Use a clean detached checkout with full Git objects including E, F, X, N,
P and R10. Use a non-root disposable Linux host with Node 22, PostgreSQL
18.7 server and client on PATH, Bash, Git, GNU utilities, Python 3 and
offline lockfile dependencies. Restrict networking to loopback. Supply no
database or provider environment. Keep temp logs private.

```bash
set -e
for mode in scout focused recovery cutover cutover; do
  bash scripts/qualification006r/run.sh "$mode"
done
```

Scout compares named TAP successes against the union of both parents
(28 ordinary, 29 with HTTP), then checks role selection and promotion.
The unmodified P promotion test at the merge stops at email resolution.
The fixture commit uses named addresses for successful contacts and
checks the shared director mailbox in the refusal table.

Focused runs P's four Max suites. Q's traced trials and nonzero observer
exits belong only to P. Recovery maps the 57 original phases and checks
70 cases. Each cutover runs the two populated E rounds with O's lifecycle
instrumentation. The temporary driver retains historical checks, changes
the release input for the matrix and two-file fallback, and requires 29
HTTP and 35 queue plus promotion passes. The disposable fallback retains
R10's limitations including successor delivery proof, refresh row-count
and Brevo receipt handling. Keep the committed lock and history.

Run the eight matrix entries and AMO ratchet separately as defined in
.github/workflows/full-regression.yml, including the native Anchor tablet
step, using an offline browser installation. No live operations or release
authorization are provided by this profile.
