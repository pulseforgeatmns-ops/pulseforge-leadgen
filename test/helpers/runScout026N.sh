#!/usr/bin/env bash
# Use a clean unprivileged checkout. PostgreSQL is local, all providers synthetic.
set -euo pipefail
export PATH="${SCOUT_PG:?Set SCOUT_PG}/native/bin:$PATH"
export LD_LIBRARY_PATH="$SCOUT_PG/native/lib"
export SCOUT_CANDIDATE_REQUIRE_POSTGRES=true MAX_P005_EXPECT_PG_MAJOR=18 MAX_P005_REQUIRE_EXPECTED_PG=1
postgres --version | grep -E 'PostgreSQL\) 18\.7($| )'
queue=test/scoutReplenishmentReliabilityQueuePostgres.test.js
fixtures=test/fixtures/scout026N
test "$(git hash-object "$queue")" = 5c151eb513504f077186102a35442812dea20573
(cd "$fixtures"; sha256sum -c - <<'CHECKS'
5edf41d39909527592028be2e4b741478170c906c2b970e3c3e7c73923372a59  independent-review.patch
e9896d35adbcf22bf1ab3f9c750cc9d2c491c0292ea69d0123f47c678c3c71f3  ordering.patch
CHECKS
)
run() {
  node --require ./test/helpers/denyExternalProviders.cjs --test --test-reporter=tap "$@"
}
probe() (
  file=$(mktemp test/probe-026n-XXXXXXXX.cjs)
  trap 'rm -f -- "$file"' EXIT
  patch --silent --batch --fuzz=0 --output="$file" "$queue" < "$fixtures/$1.patch"
  test "$(git hash-object "$file")" = "$2"
  run --test-name-pattern="$3" "$file"
)
ordering() { probe ordering 92a8675c2581d599ca5a3db95bbaaca6fad2bfd9 '026N ordering'; }
independent() { probe independent-review 8795cab51b527c89fcbd925009858043bfd6a841 'Independent 026M'; }
supplemental() {
  run test/scoutPurchasingIntegrity.test.cjs
  ordering
}
case "${1:-all}" in
  all)
    bash test/helpers/runScout026M.sh all
    supplemental
    for i in 1 2; do independent; done ;;
  published) bash test/helpers/runScout026M.sh all ;;
  supplemental) supplemental ;;
  ordering) ordering ;;
  independent) independent ;;
  *) exit 2 ;;
esac
