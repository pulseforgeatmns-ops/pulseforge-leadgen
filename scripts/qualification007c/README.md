# 007C Mira retirement qualification

Use clean detached B, C and Z checkouts, offline Node 22.24.0 dependencies,
Chromium and disposable PostgreSQL 18.7. Limit traffic to loopback. Supply
no live credentials. Use the private 006Y runner archive and verify the
007B evidence archive against the milestone digest before comparison.

```bash
PF_007C_TARGET="$DETACHED_B" node --test scripts/qualification007c/retirement.test.cjs
PF_007C_TARGET="$DETACHED_C" node --test scripts/qualification007c/retirement.test.cjs
bash "$DETACHED_B/scripts/qualification007b/run-probe.sh" \
  "$DETACHED_B" "$Y_ARCHIVE" "$BASE_PROBE" acceptance
bash scripts/qualification007c/run-probe.sh \
  "$DETACHED_C" "$Y_ARCHIVE" "$C_PROBE" acceptance "$DETACHED_B"
for mode in boot replay stages; do
  bash "$FROZEN_A/scripts/qualification007a/run.sh" \
    "$DETACHED_C" "$FROZEN_Z" "$Y_ARCHIVE" "$C_RESULT/$mode" "$mode"
done
PF_006Z_TARGET="$DETACHED_C" node "$FROZEN_Z/scripts/qualification006z/verify.cjs" \
  "$C_RESULT/stages/forward" "$C_RESULT/stages/reverse"
```

Run the same unmodified A runner and Z verifier on B. Keep each replay and
verifier exit independently. The C-only probe takes the B fixture helper and
readiness observer from the supplied B checkout. It adds a Mira SQL trace
and asserts stable physical state for compliant startups. Its deliberate
drift, managed-only and legacy checks run after the compliant phase. The
legacy subprocess uses the fixture owner's isolated connection and records
the state after client backfill and retirement separately.

The component fixtures use independent databases and two restricted
processes for contention. One holds a PostgreSQL row lock. The other starts
before release and the owner observes `pg_blocking_pids`. The test covers
both commit and rollback of the first writer. An isolated check constraint
injects a real SQL failure into a multirow retirement. Readback verifies
atomic rollback. The existing startup driver records the sanitized phase
error and stops later phases before an explicit retry.

Zero affected rows means the retirement statement made no physical change.
The SQL trace still records an attempted UPDATE. The missing-constraint
probe independently records the six-phase result, listener and HTTP health.
Original fingerprint checks and missing browser markers retain their
original verdicts. Run the stock A suite runner, both milestones' atomic
and startup tests, managed-only runtime, and the independent prepared fixture
with identical offline dependencies.
