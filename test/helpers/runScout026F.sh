#!/usr/bin/env bash
# Run in an unprivileged, isolated checkout without credentials.
set -euo pipefail
export PATH="${SCOUT_PG:?Set SCOUT_PG to the embedded PostgreSQL package}/native/bin:$PATH"
export LD_LIBRARY_PATH="$SCOUT_PG/native/lib"
export SCOUT_CANDIDATE_REQUIRE_POSTGRES=true MAX_P005_EXPECT_PG_MAJOR=18 MAX_P005_REQUIRE_EXPECTED_PG=1
postgres --version | grep -E 'PostgreSQL\) 18\.7($| )'
run() {
  node --require ./test/helpers/denyExternalProviders.cjs --test --test-reporter=tap "$@"
}
independent() {
  run --test-name-pattern='Independent 026E' test/scoutReplenishmentReliabilityQueuePostgres.test.js
}
supplemental() {
  run test/scoutQualificationAccuracy.test.cjs test/scoutPostalHistory.test.cjs test/scoutFacilityBuyerEvidenceCompletion.test.js test/scoutCandidateEvidenceLifecycle.test.js test/replacementCanaryContinuity.test.js
}
case "${1:-all}" in
  published) bash test/helpers/runScout026E.sh all ;;
  independent) independent ;;
  supplemental) supplemental ;;
  all)
    bash test/helpers/runScout026E.sh all
    echo 'Additional 026F checks'
    supplemental
    for n in 1 2; do
      echo "Independent 026E run $n"
      independent
    done ;;
  *) echo 'Use all, published, independent or supplemental' >&2; exit 2 ;;
esac
