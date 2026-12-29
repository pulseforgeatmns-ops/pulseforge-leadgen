#!/usr/bin/env bash
# Run from the repository root without credentials. Keep the original
# 026I queue test intact for all 24 published groups.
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
  patch=test/fixtures/scout026J/independent-review.patch
  test "$(git hash-object "$queue")" = 5c151eb513504f077186102a35442812dea20573
  echo "481fa5a9921bc155e10f14a79390e98893a256f241a04b0b723dbab79ba20781  $patch" | sha256sum -c -
  # All relative imports stay in test/. Each concurrent run gets its own copy.
  probe=$(mktemp test/independent-026i-XXXXXXXX.cjs)
  trap 'rm -f -- "$probe"' EXIT
  patch --silent --batch --fuzz=0 --output="$probe" "$queue" < "$patch"
  test "$(git hash-object "$probe")" = f150c52c2c065cf9ba58f4ad81856cc02b3502a9
  run --test-name-pattern='Independent 026I' "$probe"
)
supplemental() {
  run test/scoutAuthorityAttribution.test.cjs test/scoutSuitePrecision.test.cjs
}
case "${1:-all}" in
  all)
    bash test/helpers/runScout026I.sh all
    supplemental
    for n in 1 2; do independent; done ;;
  published) bash test/helpers/runScout026I.sh all ;;
  supplemental) supplemental ;;
  independent) independent ;;
  *) exit 2 ;;
esac
