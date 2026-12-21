# 006O isolated qualification

Run on Linux as an unprivileged user with loopback-only networking, no secrets
or PG environment, Bash, Git with full pinned history, Python 3 with PyYAML,
Node 22, PostgreSQL 18.7 binaries, OpenSSL and /usr/bin/chromium. Use a
prepopulated npm cache. The runner is external to both target checkouts.
Keep logs in a private temporary directory. Never run against a service.
No step retries. Record each exit even if a different lane passes.

From the 006O checkout, in Bash

    O=$PWD/scripts/qualification006o
    lab=$(mktemp -d)
    git worktree add --detach "$lab/R" 2740b1aec00b7711606569304e54d5501c2c8a97
    git worktree add --detach "$lab/C" d6099b0d6103ed92f232dc97f3770c7918b97ec1
    cd "$lab"
    for d in R C; do
      (cd "$d" && npm ci --offline --ignore-scripts --no-audit --no-fund)
    done

Predeclared lanes, each command independent. A block or failure must be
reported even if later checks pass. Store stderr with stdout. Run the
original adapter on R and C, then the original profile on C.

    (cd R && NODE_ENV=test node --test test/maxReliabilityOutboundAdapterPostgres.test.js)
    (cd C && NODE_ENV=test node --test test/maxReliabilityOutboundAdapterPostgres.test.js)
    (cd C && bash "$O/run.sh" control)

For the isolated experiments use one invocation per sample. For a fixed
ten-pair sample, alternate R then C ten times and retain all exit codes.
Do not sample until green. The Max command fails on a wrong response even
when no stub call was duplicated. The trace-only A run may fail.

    (cd R && bash "$O/run.sh" max)
    (cd C && bash "$O/run.sh" max)
    (cd R && bash "$O/observe.sh")
    (cd C && bash "$O/run.sh" faults)

The repeatability gate consists of exactly two consecutive invocations of
the adapted populated profile. Both must exit zero. Each invocation compares
two rounds with 12 startup cells per round and checks 12 fixture shutdowns.
The independent Max diagnostic is outside this gate and remains blocking
on any classification failure.

    (cd C && bash "$O/run.sh" cutover)
    (cd C && bash "$O/run.sh" cutover)

In the separate policy lane run Max and Anchor on R then C, followed by
the other seven jobs on C. Each job has its own workflow deadline. The
runner includes the Anchor tablet step, substitutes Chromium and runs the
reviewed AMO ratchet. It never dispatches a workflow.

    for d in R C; do
      for job in max anchor-outbound; do
        (cd "$d" && python3 "$O/policy.py" "$job") >"$d.$job" 2>&1
        echo "$d $job $?"
      done
    done
    for job in global revenue-postgres decision-shadow paige-social signal-v1 studio-substral amo; do
      (cd C && python3 "$O/policy.py" "$job") >"C.$job" 2>&1
      echo "C $job $?"
    done
    (cd C && python3 "$O/coverage.py" && NODE_ENV=test node --test --test-concurrency=1 test/runtime*005*.test.js)

Check the supervisor on each pin with node --test test/anchorDailyOutboundSupervisedWorker.test.js.
For supplemental browser samples set PUPPETEER_EXECUTABLE_PATH=/usr/bin/chromium
and run node --test test/signalDashboardBrowser.test.js ten times per pin.
Keep timeout and cleanup observations separate. R9 lacks zoneJourney.cjs.

## Max diagnosis

max.cjs borrows the original synthetic bundle factory, migration and hooks
in memory, with a counting stub and five independent backend sessions.
The lookup and claim gates rendezvous per recipient. The winning dispatch
waits for all claim responses. A separate revised request pauses after
lookup until the original dispatch marker is durable and holds the first
acknowledgement until the losing insert returns. Logging numbers order
observations at the caller. Audit IDs order database transitions.
No instrumentation changes SQL or fabricates a database error.

A real identical-key race can hit the secondary unique subject index.
The barrier fixes the overlap, not PostgreSQL's scheduling of speculative
insertion. Minimal observed trace on R9, paired trial 8, second recipient

    41 caller 1 23505 max_external_action_claims_one_outbound_per_subject
    42 caller 1 cd9291b3e997c295 blocked outreach_intent_already_dispatched
    46 caller 4 cd9291b3e997c295 claimed
    48 caller 4 dispatch_attempted
    49 synthetic-2
    51 provider_acknowledged

006N also returned this result on the same digest in the first valid
development probe. Both claims ended acknowledged, attempt one, with exact
provider IDs on fresh-pool replay. The ledger's r7Block maps this constraint
to SUBJECT_ALREADY_DISPATCHED without distinguishing identical keys. The
ON CONFLICT arbiter is the tenant/key pair. Revised requests can legitimately
hit the same subject constraint, a positive findBlockingForSubject lookup,
or a prior execution record before lookup. The latter two are traced with
and without ledger calls. Do not broaden accepted blocked results.

## Shutdown boundary

006N sources the pinned 006M scenario body which extracts 006E from
b3215df3a6c36cff47366090f9f8422504552afe. Its fixture compiles the prefix
of R9 databaseRuntimePostgres.test.js and adds a synthetic probe. adapt.py
redirects only the temporary scenario and prepends lifecycle observation to
that throwaway E fixture. It preserves the original assertions and controls.
The unchanged run has no preload. observe.sh instruments A without draining.

The parent owns the disposable cluster. It opens bootstrap, owner, restricted
runtime, Max verification reader, application db.js singleton and catalog
probe pools. The missing-evidence and ceremony cases open further pools.
The latter include the protected gateway, runtime, challenge, second
instance and temporary key administration connections. SQL checkouts
belong to their respective pools. Trace lines include pool origins,
physical clients created before use, evictions, end events and outstanding
sets. Synchronous version and role probes are bounded by child return.
Runtime server instances are bounded by their process exit, including
their process-local connections. The trace does not instrument child
JavaScript internals. A Linux subreaper collects daemon descendants.

Pool.end can resolve before the last physical end event. Synchronous
pg_ctl then races the remaining connections. The adapted fixture registers
each unopened pool with closePostgresPool and drains before pg_ctl,
including idle-evicted clients. A separate end-event barrier preserves the
same 10-second bound if a pool shutdown rejects. The fault command requires
nonzero child exits for setup interruption and combined failure, and prints
both causes. It also holds an idle eviction at client.end until the pool
has resolved. No sleeps or retries.

The unpublished fallback changes only runtime-operations.cjs and
scoutResearchOnlyGrant.js. It inherits R9 mailbox-only succession,
zero-row refresh and pre-006L Brevo defects. Never transfer an active
schedule. This qualification grants no authority or production clearance.

## 006O observations on the pinned builds

* Original adapter files passed 10/10 each. During harness development a
  malformed fingerprint failed the SQL shape check (23514). After supplying
  a valid distinct SHA-256 shape, the first five-caller probe passed R9
  and failed 006N on the identical-key response. 006N callers 4 and 3
  received 23505 for cd9291b3e997c295 at observations 43 and 45. Caller 2
  acknowledged synthetic-2 at 52. The independent ten-pair sample had
  failures on R9 trials 8, 9 and 10, and none on 006N. A separate CLI
  smoke passed on both. All these valid tests kept the strict assertions.
* Unchanged 006N stopped on a connection termination after fixture A.
  In an observation-only run, owner, two restricted clients and a catalog
  client remained at pg_ctl stop (112), ending at 116, 118, 120 and 122.
  A clean TAP result there does not establish orderly shutdown.
* In early diagnostic instrumentation a defunct postmaster under PID 1
  tripped a PID-existence check. The final harness verifies disappearance
  after its subreaper exits. An early injected pool rejection also exposed
  a premature stop and masked the setup exception. The separate physical
  drain now keeps both exceptions observable on that fault path.
* Each of the two consecutive cutovers had 98 pools, 386 physical ends,
  118 asynchronous child exits and 12 drained cluster stops. Per round,
  A/B/B199 used six pools each, missing used seven and C/fault used twelve
  each. Added resources include the candidate db.js singleton and five
  ceremony pools (admin, runtime, gateway, challenge, key administration).
  Direct clients were continuity.cjs for C–fallback–C in C and fault, and
  the steps.cjs interruption connection in fault. Neither a zero TAP exit
  nor pool.end alone is used as proof of physical closure.
