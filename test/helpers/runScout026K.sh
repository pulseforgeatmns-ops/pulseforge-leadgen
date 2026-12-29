#!/usr/bin/env bash
# Run from the repository root without credentials. Keep the original
# 026J queue test intact for all 27 published groups.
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
  patch=test/fixtures/scout026K/independent-review.patch
  test "$(git hash-object "$queue")" = 5c151eb513504f077186102a35442812dea20573
  echo "fcb9c1c42616d17eff9b8bdcc60411ed94a43fa6cdbbac9fa8962964a0739127  $patch" | sha256sum -c -
  # All relative imports stay in test/. Each concurrent run gets its own copy.
  probe=$(mktemp test/independent-026j-XXXXXXXX.cjs)
  trap 'rm -f -- "$probe"' EXIT
  patch --silent --batch --fuzz=0 --output="$probe" "$queue" < "$patch"
  test "$(git hash-object "$probe")" = c3c244815f8388a49e609e7497e5c0a947026bc4
  run --test-name-pattern='Independent 026J' "$probe"
)
supplemental() {
  run test/scoutBeneficiaryBinding.test.cjs test/scoutHostProtection.test.cjs
}
case "${1:-all}" in
  all)
    bash test/helpers/runScout026J.sh all
    supplemental
    for n in 1 2; do independent; done ;;
  published) bash test/helpers/runScout026J.sh all ;;
  supplemental) supplemental ;;
  independent) independent ;;
  *) exit 2 ;;
esac
