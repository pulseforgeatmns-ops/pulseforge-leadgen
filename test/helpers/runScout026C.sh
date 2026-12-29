#!/usr/bin/env bash
# Run as an unprivileged user in a checkout with no credentials.
set -euo pipefail
export PATH="${SCOUT_PG:?Set SCOUT_PG to the embedded PostgreSQL package}/native/bin:$PATH"
export LD_LIBRARY_PATH="$SCOUT_PG/native/lib"
export SCOUT_CANDIDATE_REQUIRE_POSTGRES=true MAX_P005_EXPECT_PG_MAJOR=18 MAX_P005_REQUIRE_EXPECTED_PG=1
postgres --version | grep -E 'PostgreSQL\) 18\.7($| )'
queue=test/scoutReplenishmentReliabilityQueuePostgres.test.js
run() {
  node --require ./test/helpers/denyExternalProviders.cjs --test --test-reporter=tap "$@"
}
echo 'Original 76'
run --test-skip-pattern='SCOUT-P0-026[BCD]|Independent 026[CDEFGH]' "$queue" test/scoutZeroInventoryIdentity.test.js \
  test/scoutReplenishmentReliabilityReviewedSnapshot.test.js test/scoutReplenishmentDecisionDiagnostic.test.js
echo '026B regressions'
run --test-name-pattern='SCOUT-P0-026B (?!independent)' "$queue" test/scoutPremisesBinding.test.js
echo 'Ticket unit and integration'
run test/scoutCandidateTickets.test.js test/scoutCandidateTicketsPostgres.test.js
echo 'Repeated batch subset of the 76'
run --test-name-pattern='untouched history' "$queue"
echo 'Independent review'
run --test-name-pattern='SCOUT-P0-026B independent' "$queue"
echo 'Supplemental 026C cases'
run --test-name-pattern='SCOUT-P0-026C' "$queue" test/scoutInventoryEvidence.test.js
