# 006Z Command Deck write qualification

This directory runs qualification against clean detached 006Y
`79f37d891ed7c32f38cc23c8c6d9ab491355b624`, tree
`33da6df96c296d7a09faebc2c789daad3374a3f0`. Dependencies are offline
Node 22.24.0, PostgreSQL 18.7, Chromium, Git, Python 3 and Y's installed
node_modules. Use an environment that limits all network traffic to loopback.
Supply no database URL or service credentials. The fixture creates its own
disposable cluster and disables workers. The original private archive is an
input and stays outside Git.

```bash
bash scripts/qualification006z/run.sh "$DETACHED_Y" "$PRIVATE_006Y_ZIP" "$NEW_RESULTS" all
bash scripts/qualification006z/run.sh "$DETACHED_Y" "$PRIVATE_006Y_ZIP" "$NEW_BOOT_RESULTS" boot
PF_006Z_TARGET="$DETACHED_Y" python3 "$DETACHED_Y/scripts/qualification006o/reap.py" \
  node --test scripts/qualification006z/{probes,validator}.test.cjs
PF_006Z_TARGET="$DETACHED_Y" node scripts/qualification006z/verify.cjs \
  "$NEW_RESULTS/forward" "$NEW_RESULTS/reverse"
```

Each run records the child exit in a separate .rc file and propagates a failure
after completing the selected cases. The replay kits retain every original
assertion. The supplemental browser regression owns its own completion event.
The seven original journey markers remain absent from that supplemental driver.

The staged probe uses the real restricted entry point, owner-prepared
181-table fixture and combined prepared mode. Independent catalog reads
observe each stage. The request series uses a single authenticated cookie
through restart and performs the actual tenant-select POST. Separate databases
exercise each visit order. Snapshot fingerprints cover all public tables.
Session identifiers and unlisted field values are hashed. Client row versions
record physical updates even when the final data digest matches. Driver traces
record statement digests, caller, connection, phase, outcome and row count.
Priority traces also record the synthetic tenant and domain. Session values
and arbitrary SQL parameters stay out of that trace. A readonly pinned
PostgreSQL transaction exercises the projection before app startup.

The boot probe starts two independent verified runtime processes with a
barrier after both count an empty discovery library. This isolates mission
engine initialization from the deck request. The component tests use a
different disposable cluster with separate fresh databases and only the
two relevant relation grants drawn from the frozen manifest. They exercise
Y's real composer, persistence and store through the prepared-mode checks.
Exit 86 is an intentional process exit after PostgreSQL acknowledges the
selected insert. Readback occurs from the separate owner connection after
process exit. These cases cover durable prefixes, concurrent initializers
and custom library preservation.

A passing defect-reproduction test means it observed the named defect.
The verifier refuses unexpected writes, sequence movement, incomplete
correlation and unclassified changes. Fixture or instrumentation problems
do not count as product failures. The original integrated runs, isolated
observations and release verdict retain their own results.
