#!/usr/bin/env bash
# Run unprivileged, using an isolated checkout with no application credentials.
set -euo pipefail
export PATH="${SCOUT_PG:?Set SCOUT_PG}/native/bin:$PATH" LD_LIBRARY_PATH="$SCOUT_PG/native/lib"
export SCOUT_CANDIDATE_REQUIRE_POSTGRES=true MAX_P005_EXPECT_PG_MAJOR=18 MAX_P005_REQUIRE_EXPECTED_PG=1
postgres --version | grep -E 'PostgreSQL\) 18\.7($| )'
queue=test/scoutReplenishmentReliabilityQueuePostgres.test.js
fixtures=test/fixtures/scout026P
test "$(git hash-object "$queue")" = 5c151eb513504f077186102a35442812dea20573
(cd "$fixtures"; sha256sum -c - <<'CHECKS'
547e6772208a241b4fbcef57a327b27a1d7907a8ebacabe6d1040a6b05490e27  independent-review.patch
e84548ed9296be33aceb7c6e8ac632c40af48328586a309ced6913d6fa9cf7be  writer-review.patch
CHECKS
)
run() {
  node --require ./test/helpers/denyExternalProviders.cjs --test --test-reporter=tap "$@"
}
probe() (
  primary=$(mktemp test/probe-026p-XXXXXXXX.cjs)
  writer=$(mktemp test/writer-026p-XXXXXXXX.cjs)
  trap 'rm -f -- "$primary" "$writer"' EXIT
  patch --silent --batch --fuzz=0 --output="$primary" "$queue" < "$fixtures/independent-review.patch"
  test "$(git hash-object "$primary")" = 42bd1af80cbb92f0a342beb3242316142498f398
  patch --silent --batch --fuzz=0 --output="$writer" "$primary" < "$fixtures/writer-review.patch"
  test "$(git hash-object "$writer")" = 58a3adca57097ce7c2c20b1342afbcc948bcabc7
  if [[ "$1" == intake ]]; then
    run --test-name-pattern='Independent 026O' "$primary"
  else
    run --test-name-pattern='Writer 026O' "$writer"
  fi
)
supplemental() {
  run test/scoutPurchasingPath.test.cjs
  run test/scoutReviewReferences.test.cjs
}
case "${1:-all}" in
  all)
    bash test/helpers/runScout026O.sh all
    supplemental
    for i in 1 2; do probe intake; probe writer; done ;;
  published) bash test/helpers/runScout026O.sh all ;;
  supplemental) supplemental ;;
  intake|writer) probe "$1" ;;
  *) exit 2 ;;
esac
