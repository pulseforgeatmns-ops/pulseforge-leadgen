#!/bin/bash
set -euo pipefail
test ! -e .env
test -z "${DATABASE_URL:-}"
export PATH="$SCOUT_PG/native/bin:$PATH" LD_LIBRARY_PATH="$SCOUT_PG/native/lib"
export SCOUT_CANDIDATE_REQUIRE_POSTGRES=true MAX_P005_EXPECT_PG_MAJOR=18 MAX_P005_REQUIRE_EXPECTED_PG=1
evidence=$(cd "$(dirname "$0")" && pwd)
export SCOUT_026R_CHECK="$evidence/scoutAttemptScope.cjs"
queue=test/scoutReplenishmentReliabilityQueuePostgres.test.js
conv=test/helpers/scoutInventoryConversion.cjs
test "$(git hash-object "$queue")" = 5c151eb513504f077186102a35442812dea20573
test "$(git hash-object "$conv")" = c2fc7c6ff18b76a00ec3086a75d4efc6ce0cd3a1
copy=$(mktemp test/receipt-XXXXXXXX.cjs)
helper=$(mktemp test/helpers/receipt-XXXXXXXX.cjs)
trap 'rm -f -- "$copy" "$helper"' EXIT
sed "s@helpers/scoutInventoryConversion.cjs@helpers/$(basename "$helper")@" "$queue" > "$copy"
sed "/sub.diagnostic(JSON.stringify({day,proof,calls:counts()}));/a\    if(day===1) await require(process.env.SCOUT_026R_CHECK)({local,sub});" "$conv" > "$helper"
grep -q 'SCOUT_026R_CHECK' "$helper"
node --require ./test/helpers/denyExternalProviders.cjs --test --test-reporter=tap --test-name-pattern='SCOUT-P0-026C two consecutive' "$copy"
