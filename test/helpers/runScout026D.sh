#!/usr/bin/env bash
# Isolated, unprivileged checkout only. All providers are doubles.
set -euo pipefail
export PATH="${SCOUT_PG:?Set SCOUT_PG to the embedded PostgreSQL package}/native/bin:$PATH"
export LD_LIBRARY_PATH="$SCOUT_PG/native/lib"
export SCOUT_CANDIDATE_REQUIRE_POSTGRES=true MAX_P005_EXPECT_PG_MAJOR=18 MAX_P005_REQUIRE_EXPECTED_PG=1
postgres --version | grep -E 'PostgreSQL\) 18\.7($| )'
queue=test/scoutReplenishmentReliabilityQueuePostgres.test.js
run() {
  node --require ./test/helpers/denyExternalProviders.cjs --test --test-reporter=tap "$@"
}
independent() {
  run --test-name-pattern='Independent 026C' "$queue"
}
supplemental() {
  run --test-name-pattern='SCOUT-P0-026D' "$queue" test/scoutInventoryQualification.test.js
}
case "${1:-all}" in
  existing) bash test/helpers/runScout026C.sh ;;
  independent) independent ;;
  supplemental) supplemental ;;
  all)
    bash test/helpers/runScout026C.sh
    echo 'Additional 026D checks'
    supplemental
    echo 'Independent 026C run 1'
    independent
    echo 'Independent 026C run 2'
    independent ;;
  *) echo 'Use all, existing, independent or supplemental' >&2; exit 2 ;;
esac
