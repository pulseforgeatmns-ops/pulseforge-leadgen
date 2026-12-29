#!/usr/bin/env bash
# Use only in an isolated checkout with no production settings or credentials.
set -euo pipefail
export SCOUT_CANDIDATE_REQUIRE_POSTGRES=true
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
    # Run the original suite in its original tree, including legacy inputs.
    original=$(mktemp -d)
    git archive c97ef37972fe433382f3616d71f343fa405e5b08 | tar -x -C "$original"
    ln -s "$PWD/node_modules" "$original/node_modules"
    echo 'Original 76 on c97ef379'
    (cd "$original" && run "$queue" test/scoutZeroInventoryIdentity.test.js \
      test/scoutReplenishmentReliabilityReviewedSnapshot.test.js test/scoutReplenishmentDecisionDiagnostic.test.js) || result=1
    echo 'Same 76 on review code with complete synthetic premises and canonical provider IDs'
    run --test-skip-pattern='SCOUT-P0-026B' "$queue" test/scoutZeroInventoryIdentity.test.js \
      test/scoutReplenishmentReliabilityReviewedSnapshot.test.js test/scoutReplenishmentDecisionDiagnostic.test.js || result=1
    echo 'Repeated batch subset of the 76'
    run --test-name-pattern='untouched history' "$queue" || result=1
    echo 'New 026B regressions'
    run --test-name-pattern='SCOUT-P0-026B' "$queue" test/scoutPremisesBinding.test.js || result=1
    echo 'Existing ticket unit and PostgreSQL tests'
    run test/scoutCandidateTickets.test.js test/scoutCandidateTicketsPostgres.test.js || result=1
    exit "$result" ;;
  *) exit 2 ;;
esac
