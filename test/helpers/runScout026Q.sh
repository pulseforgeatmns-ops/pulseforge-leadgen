#!/usr/bin/env bash
# Run on a clean disposable export, with the reviewer's loopback patch.
set -euo pipefail
test ! -e .env
test -z "${DATABASE_URL:-}"
export PATH="${SCOUT_PG:?Set SCOUT_PG}/native/bin:$PATH"
export LD_LIBRARY_PATH="$SCOUT_PG/native/lib"
export SCOUT_CANDIDATE_REQUIRE_POSTGRES=true MAX_P005_EXPECT_PG_MAJOR=18 MAX_P005_REQUIRE_EXPECTED_PG=1
postgres --version | grep -E 'PostgreSQL\) 18\.7($| )'
queue=test/scoutReplenishmentReliabilityQueuePostgres.test.js
conversion=test/helpers/scoutInventoryConversion.cjs
test "$(git hash-object "$queue")" = 5c151eb513504f077186102a35442812dea20573
test "$(git hash-object "$conversion")" = c2fc7c6ff18b76a00ec3086a75d4efc6ce0cd3a1
copy=$(mktemp test/readback-XXXXXXXX.cjs)
helper=$(mktemp test/helpers/readback-XXXXXXXX.cjs)
trap 'rm -f -- "$copy" "$helper"' EXIT
# Extend temporary copies after the unchanged transaction assertions.
sed -e "s@helpers/scoutInventoryConversion.cjs@helpers/$(basename "$helper")@" \
    -e "/await proof.exerciseWriter(/a\    await require('./helpers/scoutQualificationControls.cjs').fixed(db,sub);" "$queue" > "$copy"
sed "/sub.diagnostic(JSON.stringify({day,proof,calls:counts()}));/a\    await require('./scoutQualificationControls.cjs').concurrent({local,sub,day,n});" "$conversion" > "$helper"
grep -q 'fixed(db,sub)' "$copy"
grep -q 'concurrent({local,sub,day,n})' "$helper"
node --require ./test/helpers/denyExternalProviders.cjs --test --test-reporter=tap \
  --test-name-pattern='SCOUT-P0-026C two consecutive|Ordinary intake through restricted runtime' \
  "$copy"
node --require ./test/helpers/denyExternalProviders.cjs --test --test-reporter=tap test/anchorGovernedQualificationContinuity.test.js
