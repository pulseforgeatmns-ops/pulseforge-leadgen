#!/usr/bin/env bash
# Run from a disposable export of the integrated candidate.
set -euo pipefail
test ! -e .env
test -z "${DATABASE_URL:-}"
export PATH="${SCOUT_PG:?set the embedded PG package}/native/bin:$PATH"
export LD_LIBRARY_PATH="$SCOUT_PG/native/lib"
export SCOUT_CANDIDATE_REQUIRE_POSTGRES=true MAX_P005_EXPECT_PG_MAJOR=18 MAX_P005_REQUIRE_EXPECTED_PG=1
postgres --version | grep -E 'PostgreSQL\) 18\.7($| )'
queue=test/scoutReplenishmentReliabilityQueuePostgres.test.js
conv=test/helpers/scoutInventoryConversion.cjs
runtime=test/databaseRuntimePostgres.test.js
test "$(git hash-object "$queue")" = 1818ab953032461a7b64737a9ac2810276b4166b
test "$(git hash-object "$conv")" = c2fc7c6ff18b76a00ec3086a75d4efc6ce0cd3a1
test "$(git hash-object "$runtime")" = ad40cfb8ac4afe20443ab5ea77c223259f33d123
copy=$(mktemp test/integration-XXXXXXXX.cjs)
helper=$(mktemp test/helpers/conversion-XXXXXXXX.cjs)
trap 'rm -f -- "$copy" "$helper"' EXIT
run() {
  node --require ./test/helpers/denyExternalProviders.cjs --test --test-reporter=tap "$@"
}
case "${1:-}" in
  schema)
    sed -e "/const db = await owner.connect();/i\  await require('./helpers/scoutReleaseSchema.cjs').prepare(owner,F.MIG('2026-09-18-anchor-daily-outbound.sql'));" \
      -e "/await checks.providers(t, owner, runtime);/a\  await t.test('026S prepared runtime and Scout receipts',sub=>require('./helpers/scoutReleaseSchema.cjs').verify(sub,owner,runtime,config));" "$runtime" > "$copy"
    test "$(grep -c 'scoutReleaseSchema' "$copy")" = 2
    run "$copy"
    ;;
  fixed|autonomous)
    sed -e "s@helpers/scoutInventoryConversion.cjs@helpers/$(basename "$helper")@" \
      -e "/await proof.exerciseWriter(/a\      await require('./helpers/scoutTerminalReceipts.cjs')(local,sub,'scout_queue');" "$queue" > "$copy"
    sed "/sub.diagnostic(JSON.stringify({day,proof,calls:counts()}));/a\    if(day===1) await require('./scoutTerminalReceipts.cjs')(local,sub,'scout_autonomous');" "$conv" > "$helper"
    grep -q scoutTerminalReceipts "$copy"
    grep -q scoutTerminalReceipts "$helper"
    pattern='SCOUT-P0-026C two consecutive'
    if [[ "$1" == fixed ]]; then pattern='Ordinary intake through restricted runtime'; fi
    run --test-name-pattern="$pattern" "$copy"
    ;;
  *) echo 'Choose schema, fixed or autonomous' >&2; exit 2 ;;
esac
