#!/usr/bin/env bash
# Run from the repository root without credentials. Keep the original
# 026K queue test intact for all 30 published groups.
set -euo pipefail
export PATH="${SCOUT_PG:?Set SCOUT_PG to the embedded PostgreSQL package}/native/bin:$PATH"
export LD_LIBRARY_PATH="$SCOUT_PG/native/lib"
export SCOUT_CANDIDATE_REQUIRE_POSTGRES=true MAX_P005_EXPECT_PG_MAJOR=18 MAX_P005_REQUIRE_EXPECTED_PG=1
postgres --version | grep -E 'PostgreSQL\) 18\.7($| )'
run() {
  node --require ./test/helpers/denyExternalProviders.cjs --test --test-reporter=tap "$@"
}
independent() (
  queue=test/scoutReplenishmentReliabilityQueuePostgres.test.js
  patch=test/fixtures/scout026L/independent-review.patch
  test "$(git hash-object "$queue")" = 5c151eb513504f077186102a35442812dea20573
  echo "1bd452e95509604d4cc0837415946bd764722564ba0f2b54044995ae97d7dc56  $patch" | sha256sum -c -
  # All relative imports stay in test/. Each concurrent run gets its own copy.
  probe=$(mktemp test/independent-026k-XXXXXXXX.cjs)
  trap 'rm -f -- "$probe"' EXIT
  patch --silent --batch --fuzz=0 --output="$probe" "$queue" < "$patch"
  test "$(git hash-object "$probe")" = a2b7b6c3a416567354fbe93e9d024d0c39b02ae5
  run --test-name-pattern='Independent 026K' "$probe"
)
reconciliation() (
  queue=test/scoutReplenishmentReliabilityQueuePostgres.test.js
  patch=test/fixtures/scout026L/reconciliation.patch
  test "$(git hash-object "$queue")" = 5c151eb513504f077186102a35442812dea20573
  probe=$(mktemp test/late-026l-XXXXXXXX.cjs)
  trap 'rm -f -- "$probe"' EXIT
  patch --silent --batch --fuzz=0 --output="$probe" "$queue" < "$patch"
  test "$(git hash-object "$probe")" = 80bdfaa52428f4113ff30e4b0c00e0a3be50475d
  run --test-name-pattern='026L reconcile' "$probe"
)
supplemental() {
  run test/scoutPurchasingScope.test.cjs test/scoutPageIdentity.test.cjs
  reconciliation
}
case "${1:-all}" in
  all)
    bash test/helpers/runScout026K.sh all
    supplemental
    for n in 1 2; do independent; done ;;
  published) bash test/helpers/runScout026K.sh all ;;
  supplemental) supplemental ;;
  reconciliation) reconciliation ;;
  independent) independent ;;
  *) exit 2 ;;
esac
