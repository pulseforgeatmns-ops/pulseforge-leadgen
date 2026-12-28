# 007Z · SPEC-104 operator context integrity

Regression commits `c82dd3890bfec1cb0a45395e651f1a618e4648fd` and
`85b6713c5bebb5c9a1aefb8bb20a6d7ffbf94065` precede the product change
`d609c32aad7e4a74aa698899cb8b708d9ac5deda`. Only
`services/operatorContext.js` changes application behavior.

## Persistence and recovery

The PostgreSQL writer reserves the tenant/client key for one READ COMMITTED
transaction, then rereads and locks the current row. A second initializer
reuses the winner. Explicit rebuilds assemble after serialization and advance
the current version. The context and matching event must commit together.
On a lost COMMIT acknowledgement, the writer connection is discarded.
An independent read must identify this attempt's unique event and matching
current context. An unconfirmed outcome stays unknown without automatic replay.

Ordinary readers check the current version's exact event, predecessor,
trigger and timestamp. If that evidence is missing, duplicated or contradictory,
the normal spatial opening remains available without a reviewed brief. An
explicit rebuild refuses to overwrite inconsistent history. Preserve the
original rows for separate review. This change does not repair historical data
or certify earlier versions.

## Recorded evidence and limitations

Both baseline tests failed on frozen Y with the signatures below. The
baseline verifier passed before the correction. The corrected product tree
`9210e9811aea9693a58d63d35f37ab4e6c79838f` passed all ten expanded
databases. Each browser produced twelve render receipts and forty protected
read denials. After the initial builds, both history and business row versions
remained stable. The timed cancellation test in the separate Y profile once
counted eight cancellation requests but only seven PostgreSQL 57014 results.
Keep that failed attempt separate from successful runs.

Initial environment attempts included a PostgreSQL version banner without
the package suffix required by the Y launcher and a desktop Chromium
process-singleton socket refusal. The packaged profile uses PostgreSQL 18.7
(Debian 18.7-1.pgdg13+2) and Chromium Headless Shell 156.0.8078.79.
Both are external test tools. Leave the original test assertions intact.

This profile covers isolated repository behavior. It does not authorize
deployment, operational traffic or production activation.

## Inputs and isolation

Use a full clean clone, Linux as a non-root user, Node 22.24.0, Python 3,
Git, and PostgreSQL 18.7 with initdb, postgres and pg_ctl on PATH.
Keep private temporary paths free of spaces. Supply no .env, database
configuration, worker authority, or provider keys. Obtain the Git objects
before disconnecting the test host from all networks except loopback.
Use matching offline dependencies. Keep all evidence outside the checkout.

```bash
git switch feat/living-workspace-operator-context-integrity-007z
git fetch origin refs/heads/feat/living-workspace-restricted-acceptance-007x
git fetch origin refs/heads/feat/living-workspace-spatial-qualification-007s
git log -1 --format='%H %T %P'
# Switch to loopback only before running the rest.
set -eu
umask 077
PUPPETEER_SKIP_DOWNLOAD=true npm ci --offline --no-audit --no-fund
q=scripts/qualification007z
out=$(mktemp -d)
echo "$out"
raw=0
node "$q/run.cjs" baseline "$out/frozen-y" || raw=$?
echo "$raw" > "$out/baseline.exit"
test "$raw" = 1
node "$q/verify-baseline.cjs" "$out/frozen-y"
```

The baseline target must be 318e25a36b976b384d4d8bb3d1a75e03ae9b166f
with tree b959976a813ef50249513287f65505b907d4a5c4. The runner reads X
(7f2a6c9936819085b079abb9dc518fcefc361bd5) and S
(9be2ad0af52a5531dde5f1a9736fb9a16d55d89b) directly from Git. It checks
their tree IDs and uses a detached application checkout. It leaves the
original restricted suite untouched.

## What counts as a reproduction

* Z-01 uses two authenticated sessions with the same spatial selection.
  An independent owner connection takes a SHARE table lock. This admits
  readers and delays the first writes. Two separate restricted PostgreSQL
  backends must be observed waiting to insert before the lock is released.
  The baseline expects one v1 context and two distinct initial_build events
  at v1 with no predecessor. The final invariant requires one event in
  the context transaction. A serialized candidate may instead show a
  writer and a waiter blocked by that writer.
* Z-02 adds a temporary check on the event table only in a second disposable
  database. The first Max open must return HTTP 200 without attached review
  and record SQLSTATE 23514 on the event insertion. The owner removes that
  fault before the next open. The baseline expects the orphaned v1 row to
  be reused unchanged by the next request and again after app restart.
  The invariant requires no committed row after failure and one complete
  initialization after a subsequent authorized request.

The two TAP processes must each fail the specified invariant. An exit of
1 alone is insufficient. The verifier also requires exact defect markers,
matching input and output identity, recorded contention, zero skipped or
cancelled tests, child termination, closed pools and removed clusters.
Keep every attempt, including setup and cleanup failures, in a new directory.
Review the route, command tags, affected counts, errors, physical versions
and independent committed-state observations in each private test directory.

## Fixture and boundaries

The expanded recipe omits the text-key interview placeholder from the
in-memory test seed before any creation. It uses the UUID schema from
SPEC-083. The original seed includes the operator objectives migration.
The disposable owner adds the repository mission, Client Intelligence,
content outcome and SPEC-104 migrations before runtime preparation.
The ordinary app still goes through start-runtime.cjs and the existing
pulseforge_runtime policy. All protected migrations, operation installers,
login, tenant selection, Max loading, evidence observation and cleanup
use the established restricted harness. The runtime gets no new grants.

Fingerprints cover public business tables including xmin. The session
table is recorded through SQL command tags separately. Discovery setup
during initial Command Deck loading precedes the comparison baseline.
Only the two SPEC-104 tables may change afterward. Keep optional errors
for pending_comments.status, content_recommendations, sketch_sites,
content_outcomes, cie_business_blueprints and campaigns separate by fixture.
The content_business_outcomes migration does not supply content_outcomes.

## Candidate checks

After preserving both reproductions, use the corrected clean commit for
the expanded checks and the original Y profile. Set CHROMIUM_PATH to the
absolute path of the installed Chromium 156.0.8078.79 executable.

```bash
export CHROMIUM_PATH=/usr/bin/chromium-headless-shell
"$CHROMIUM_PATH" --version
node "$q/run.cjs" candidate "$out/candidate"
y=scripts/qualification007y
red=0
bash "$y/run.sh" reproduce "$out/w-knowledge" || red=$?
test "$red" = 1
bash "$y/run.sh" control "$out/w"
bash "$y/run.sh" qualify "$out/restricted"
python3 -B "$y/compare.py" "$out/w" "$out/w-knowledge" "$out/restricted"
guard="$out/loopback.cjs"
git show 7f2a6c9936819085b079abb9dc518fcefc361bd5:scripts/qualification007x/affected-loopback.cjs > "$guard"
env -i PATH="$PATH" HOME="$out" NODE_ENV=test PF_DISABLE_BACKGROUND_WORKERS=1 \
  node --require "$guard" --test --test-reporter=tap --test-concurrency=1 \
  packages/max/workspace/tests/operatorContext.test.js test/operatorObjectiveContextInjection.test.js \
  > "$out/operator-context.log" 2>&1
cat "$out/operator-context.log"
```

The W knowledge reproduction is independent of Z-01 and Z-02. Preserve
the full Y controls and named inventories. Compare
the operator-context TAP paths with a detached Y control using the same
loopback guard. No production operation, migration, dispatch or activation
is authorized by this profile.

## Expanded candidate checks

The candidate command runs ten independent databases. Each lane must
return one passing TAP test with zero skips, cancellations or TODOs.
The baseline command still runs only the first two lanes.

| Lane | Required evidence |
| --- | --- |
| race, interrupted | One committed pair per authorization, including retry and restart |
| rebuild | Two restricted manual requests blocked by a row lock on tenant 10 while tenant 1 initializes independently. Versions 2 and 3 then the actual mission-completed hook at 4. Client role denied. |
| recovery | Initial insert refusal, application stop with event insertion waiting, writer disappearance, successful fresh open, refused v2 update and explicit retry |
| ack | One real COMMIT followed by lost acknowledgement, a distinct backend inspecting history, one durable update, no blind replay |
| history-missing, history-duplicate, history-contradictory | Individually seeded legacy states, no verified brief, no repair or rewrite through open, explicit rebuild or restart |
| expanded-1440, expanded-900 | Desktop and tablet at 1440×900 and 900×700. Two login identities, two businesses, six startup phases, restart, twelve matching receipts and forty denials per viewport. |

The original profile keeps its own 220-table fixture and write budget.
The expanded browsers reuse pinned X helper declarations and the full
per-tenant journey before X registers its test. They initialize both
contexts through authenticated HTTP, with two real synthetic graph rows
on tenant 10 and none on tenant 1. Only this expanded fixture expects
two additional context inserts and two history inserts per database.
The initialization snapshot then stays fixed, including xmin. Count
runtime initialization, sessions and authorized rebuilds separately.
The recovery and legacy controls deliberately run owner-only setup SQL
in their own disposable databases outside ordinary runtime traffic.
Review raw SQLSTATE observations and compare optional inputs separately.
An unexpected privilege refusal, missing prerequisite or failed cleanup
blocks qualification. Do not change grants or skip the corresponding test.
