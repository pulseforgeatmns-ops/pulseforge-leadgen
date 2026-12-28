# 007D client startup readiness qualification

Use clean detached C and D checkouts, offline Node 22.24.0 dependencies,
Chromium and disposable PostgreSQL 18.7. Limit every transport to
loopback. Preserve the private 006Y and 007C archives and verify their
supplied SHA-256 values. The runner verifies the Y archive before use.

```bash
PF_007D_TARGET="$DETACHED_C" node --test scripts/qualification007d/readiness.test.cjs
PF_007D_TARGET="$DETACHED_D" node --test scripts/qualification007d/readiness.test.cjs
bash "$DETACHED_C/scripts/qualification007c/run-probe.sh" \
  "$DETACHED_C" "$Y_ARCHIVE" "$C_PROBE" acceptance "$FROZEN_B"
bash scripts/qualification007d/run-probe.sh "$DETACHED_D" "$Y_ARCHIVE" "$D_PROBE" "$FROZEN_B"
for mode in boot replay stages; do
  bash "$FROZEN_A/scripts/qualification007a/run.sh" \
    "$DETACHED_D" "$FROZEN_Z" "$Y_ARCHIVE" "$D_RESULT/$mode" "$mode"
done
PF_006Z_TARGET="$DETACHED_D" node "$FROZEN_Z/scripts/qualification006z/verify.cjs" \
  "$D_RESULT/stages/forward" "$D_RESULT/stages/reverse"
```

Repeat the stock A runner and frozen Z verifier for C. Preserve the original
replay exits, fingerprint assertions and the seven original-journey markers.
The supplemental browser records its separate completion event.

The HTTP child fixture evaluates the server's unmodified pre-session
registration against a real Express listener with synthetic dependencies.
It invokes the actual six-phase driver, holds phase one or six through
IPC and drives HTTP probes through loopback. Failure cases cover each
phase and injected failure and non-Boolean results. Separate processes
demonstrate that readiness is independent. Their stubbed transport
injects SQLSTATE 08006 and restores successful connection behavior
without another startup invocation.

The full process probe uses the 181-table owner-prepared fixture,
both trusted operations and the pinned B listener observer. It demonstrates
binding refusal, missing-constraint failure, persistent 503 after owner
repair and a fresh successful process. It runs the healthy and failed
processes concurrently. For the healthy process it injects one real
PostgreSQL statement error into the health check and restores the
existing query, yielding 200, 503 and 200 on the same listener. Independent
observations check session and protected history. Managed-only and legacy
startup are exercised separately. The 005G prepared fixture covers
standalone prepared startup.

Run the stock 007A suite runner for Command Deck, tenant, mission and
recovery checks. Also run global smoke, governed outbound startup,
restricted runtime, portal startup and standalone browser checks.
The governed outbound startup tests use virtual timers and a stubbed
server. Unset the worker-disable environment in that test process only
for its existing virtual scheduling assertions. All real app fixtures
keep workers and sending disabled. Use B's client checks, A's
initialization checks and C's retirement checks in the detached D tree.

The readiness decision is scoped to the six client phases and current
database connectivity. Other routes and listeners retain their existing
behavior.

## Qualification results

The inherited 004Z Express test uses a JSONB `clients.enabled_agents`
column in its fixture. The phase-one initializer expects an array and
PostgreSQL returns SQLSTATE 42883. The unchanged test passed on C and
timed out waiting for HTTP 200 on D. The 140-test selection is 139/140 on
D. The repository-wide qualification remains NO-GO while this failure
and the original 10/11 integration controls remain open.

The actual legacy server can repopulate the inactive Mira client's agent
array during the later AO phases, which re-enter client architecture.
That final readback is also present on C. The probe measures the distinct
phase-three retirement update and the final state. Managed-only remains
an empty list after startup. The first probe's assertion that both modes
finish with an empty list is retained in private evidence with its raw
exit. The test-only correction records the existing behavior of each
mode and checks the retirement update's affected-row count.

Frozen Z passed both tenant visit orders on C and D. The independent
browser checks recorded nine automatic renders and both stale-response
refusals on each pin, with matching audit and receipt evidence. No
hosted run or isolated test clears the separate production gates.
