#!/usr/bin/env bash
# Run unprivileged, using an isolated checkout with no application credentials.
set -euo pipefail
export PATH="${SCOUT_PG:?Set SCOUT_PG}/native/bin:$PATH" LD_LIBRARY_PATH="$SCOUT_PG/native/lib"
export SCOUT_CANDIDATE_REQUIRE_POSTGRES=true MAX_P005_EXPECT_PG_MAJOR=18 MAX_P005_REQUIRE_EXPECTED_PG=1
postgres --version | grep -E 'PostgreSQL\) 18\.7($| )'
queue=test/scoutReplenishmentReliabilityQueuePostgres.test.js
fixtures=test/fixtures/scout026O
test "$(git hash-object "$queue")" = 5c151eb513504f077186102a35442812dea20573
(cd "$fixtures"; sha256sum -c - <<'CHECKS'
15c013e066bec1e4ea1dfc8988228af2bf930f5dad3cc17d9116dd240d89be34  independent-review.patch
636ced13d7a143f209ac0dd71555b86a93ce5138f73a602044901cd84a81fd0f  writer-review.patch
CHECKS
)
run() {
  node --require ./test/helpers/denyExternalProviders.cjs --test --test-reporter=tap "$@"
}
probe() (
  primary=$(mktemp test/probe-026o-XXXXXXXX.cjs)
  writer=$(mktemp test/writer-026o-XXXXXXXX.cjs)
  trap 'rm -f -- "$primary" "$writer"' EXIT
  patch --silent --batch --fuzz=0 --output="$primary" "$queue" < "$fixtures/independent-review.patch"
  test "$(git hash-object "$primary")" = d8692f0619c0803318c76d16ca207d0bee8e599f
  patch --silent --batch --fuzz=0 --output="$writer" "$primary" < "$fixtures/writer-review.patch"
  test "$(git hash-object "$writer")" = b65f33b5bdc0ab64eb373acd0d7464fdf114fded
  if [[ "$1" == intake ]]; then
    run --test-name-pattern='Independent 026N' "$primary"
  else
    run --test-name-pattern='Writer 026N' "$writer"
  fi
)
supplemental() {
  run test/scoutPurchaseContext.test.cjs
  run test/scoutPendingReview.test.cjs
}
case "${1:-all}" in
  all)
    bash test/helpers/runScout026N.sh all
    supplemental
    for i in 1 2; do probe intake; probe writer; done ;;
  published) bash test/helpers/runScout026N.sh all ;;
  supplemental) supplemental ;;
  intake|writer) probe "$1" ;;
  *) exit 2 ;;
esac
