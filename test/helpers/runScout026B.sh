#!/usr/bin/env bash
# Use only in an isolated checkout with no production settings or credentials.
set -euo pipefail
export MAX_P005_EXPECT_PG_MAJOR=18 MAX_P005_REQUIRE_EXPECTED_PG=1
export PATH="$SCOUT_PG/native/bin:$PATH"
export LD_LIBRARY_PATH="$SCOUT_PG/native/lib"
postgres --version | grep -E 'PostgreSQL\) 18\.7($| )'
queue=test/scoutReplenishmentReliabilityQueuePostgres.test.js
run() { node --require ./test/helpers/denyExternalProviders.cjs --test --test-reporter=tap "$@"; }
case "${1:?specify baseline or review}" in
  baseline) run --test-name-pattern='SCOUT-P0-026B' "$queue" ;;
  review)
    result=0
    run --test-skip-pattern='SCOUT-P0-026B' "$queue" test/scoutZeroInventoryIdentity.test.js \
      test/scoutReplenishmentReliabilityReviewedSnapshot.test.js test/scoutReplenishmentDecisionDiagnostic.test.js || result=1
    run --test-name-pattern='SCOUT-P0-026B' "$queue" test/scoutPremisesBinding.test.js || result=1
    exit "$result" ;;
  *) exit 2 ;;
esac
