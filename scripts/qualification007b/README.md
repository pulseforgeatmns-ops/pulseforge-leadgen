# 007B combined client startup qualification

Use offline Node 22.24.0, PostgreSQL 18.7, Chromium and the loopback
test environment. Work from clean detached A and B checkouts with the
pinned Z tooling. Use the 006Y private archive and retain 007A evidence
separately. The expected archive digests are recorded in the milestone
specification. The probe runner also checks the 006Y archive internally.

```bash
PF_007B_TARGET="$DETACHED_A" node --test scripts/qualification007b/clientContext.test.cjs
PF_007B_TARGET="$DETACHED_B" node --test scripts/qualification007b/clientContext.test.cjs
bash scripts/qualification007b/run-probe.sh "$DETACHED_A" "$Y_ARCHIVE" "$A_PROBE" control
bash scripts/qualification007b/run-probe.sh "$DETACHED_B" "$Y_ARCHIVE" "$B_PROBE" acceptance
for mode in boot replay stages; do
  bash "$DETACHED_A/scripts/qualification007a/run.sh" \
    "$DETACHED_B" "$FROZEN_Z" "$Y_ARCHIVE" "$RESULTS/$mode" "$mode"
done
PF_006Z_TARGET="$DETACHED_B" node "$FROZEN_Z/scripts/qualification006z/verify.cjs" \
  "$RESULTS/stages/forward" "$RESULTS/stages/reverse"
```

Repeat the same stock runner and frozen verifier for A. Run 007A's
`suites.sh` for the existing Command Deck, mission, recovery and 005G
selections. Use `test/databaseRuntimePostgres.test.js` for the original
managed-only assertions and `scripts/qualification007a/probes.test.cjs`
with `PF_006Z_TARGET` for the independent atomic-initialization checks.

The supplemental startup probe extends the 181-table fixture in a
disposable copy. It installs the same owner-controlled marker operation
using the existing explicit installer. The untouched replay separately
runs its full marker and fallback matrix. The startup probe observes
statement digests and affected counts in the client phase. Independent
queries capture row versions, field digests and sequence state. An
independent helper process uses a verified pool and a pinned PostgreSQL
read-only transaction. Fixture-only changes include synthetic operator
edits and a temporarily omitted prerequisite.

The regular fixture runtime helper waits for all six client startup
phases before signaling success. The negative process observer separately
reports the actual phase result and any loopback listener or health
response. A health response alone is insufficient evidence that the
client prerequisite phase passed.

The client-context fix has its own verdict. The frozen staged verifier
also counts writes from phase three. In this fixture, the existing
`enforceMiraClientState` operation rewrites client 2 with the same field
values, so the verifier reports startup and restart outside the phase
contract. Retain the original fingerprint and marker failures as well.
