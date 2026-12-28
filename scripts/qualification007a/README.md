# 007A priority and discovery qualification

Use clean detached 006Y and A checkouts and the unchanged 006Z tooling at
`3c81ca5d95a833cd7a542997d35d43404885d565`. Start from Node 22.24.0,
disposable PostgreSQL 18.7, Chromium and offline dependencies. Use a
loopback-only environment with no provider credentials, supplied database
URLs or enabled workers. The original release and private archives remain
outside the test worktree.

```bash
sha256sum "$Y_ARCHIVE" "$Z_ARCHIVE"
PF_006Z_TARGET="$DETACHED_Y" node --test "$FROZEN_Z"/scripts/qualification006z/{probes,validator}.test.cjs
PF_006Z_TARGET="$DETACHED_Y" node --test scripts/qualification007a/probes.test.cjs
PF_006Z_TARGET="$DETACHED_A" node --test scripts/qualification007a/probes.test.cjs
bash "$FROZEN_Z/scripts/qualification006z/run.sh" "$DETACHED_Y" "$Y_ARCHIVE" "$Y_BOOT_OUTPUT" boot
bash scripts/qualification007a/run.sh "$DETACHED_A" "$FROZEN_Z" "$Y_ARCHIVE" "$A_BOOT_OUTPUT" boot
bash scripts/qualification007a/run.sh "$DETACHED_A" "$FROZEN_Z" "$Y_ARCHIVE" "$A_REPLAY_OUTPUT" replay
bash scripts/qualification007a/run.sh "$DETACHED_A" "$FROZEN_Z" "$Y_ARCHIVE" "$A_STAGE_OUTPUT" stages
bash scripts/qualification007a/suites.sh "$DETACHED_A" "$A_SUITE_OUTPUT" "$LOOPBACK_PRELOAD"
bash scripts/qualification007a/suites.sh "$DETACHED_Y" "$Y_SUITE_OUTPUT" "$LOOPBACK_PRELOAD"
PF_006Z_TARGET="$DETACHED_A" node "$FROZEN_Z/scripts/qualification006z/verify.cjs" \
  "$A_STAGE_OUTPUT/forward" "$A_STAGE_OUTPUT/reverse"
```

The replay runner changes only the archived commit and tree pins in temporary
copies. The staged runner reuses Z's projection and 181-table snapshots.
The isolated boot uses the same verified restricted pool and owner-installed
Emmett marker. The original integrated assertions and each child exit remain
visible. The original seven completion markers belong to the original browser
driver. The supplemental hydration driver records its own completion event.

The independent component fixtures use disposable databases and the two
applicable relation grants from the pinned manifest. The tests intercept real
PostgreSQL query acknowledgements at the driver boundary. A first priority
writer uses a pinned test transaction so the second connection must visibly
wait before the test releases it. Discovery initializers synchronize before
the advisory lock. The tests check `pg_blocking_pids` through an independent
connection. The worker exits before COMMIT at each of the eight discovery
insert boundaries. The lost-acknowledgement probe forwards the real COMMIT
before reporting its simulated transport error.

Keep the original fingerprint verdict, the clientContext row rewrites,
clients_id_seq movement and same-value session writes visible. The test suite
does not change these paths. A nonempty discovery library, including a legacy
partial library, retains its existing contents.
