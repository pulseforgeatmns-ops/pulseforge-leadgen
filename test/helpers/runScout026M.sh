#!/usr/bin/env bash
# Run from an unprivileged disposable checkout. See the evidence archive
# for the pinned environment, loopback harness and four-log verifier.
set -euo pipefail
export PATH="${SCOUT_PG:?Set SCOUT_PG to the embedded PostgreSQL package}/native/bin:$PATH"
export LD_LIBRARY_PATH="$SCOUT_PG/native/lib"
export SCOUT_CANDIDATE_REQUIRE_POSTGRES=true MAX_P005_EXPECT_PG_MAJOR=18 MAX_P005_REQUIRE_EXPECTED_PG=1
postgres --version | grep -E 'PostgreSQL\) 18\.7($| )'
queue=test/scoutReplenishmentReliabilityQueuePostgres.test.js
fixtures=test/fixtures/scout026M
test "$(git hash-object "$queue")" = 5c151eb513504f077186102a35442812dea20573
(
  cd "$fixtures"
  sha256sum -c - <<'CHECKS'
405639030f98b7c360eef209f9f6341889f5982683687cc0a74f35881eef4dbd  independent-review.patch
50bd69aa12c7d47cdf599f495a390fec93ad3a3cf8a8ec0a39b011bdf16abe2c  writer-control.patch
b1b842fd7b01fb7c82df512f1630c2168fa00c80eb262941b5d3a5f0acd8eb8b  loopback-only.patch
b9f5ef61f7a8ebdba544e59b6fa4c430be183518254bf7d40d4d2e18335b3b17  continuity.patch
CHECKS
)
run() {
  node --require ./test/helpers/denyExternalProviders.cjs --test --test-reporter=tap "$@"
}
# Probes keep their relative imports. No patch touches the original queue.
probe() (
  primary=$(mktemp test/probe-026m-XXXXXXXX.cjs)
  trap 'rm -f -- "$primary" "${writer:-}"' EXIT
  if [[ "$1" == continuity ]]; then
    patch --silent --batch --fuzz=0 --output="$primary" "$queue" < "$fixtures/continuity.patch"
    test "$(git hash-object "$primary")" = 5cd51737cef7d7423c6acd2dab873de36bbf7be2
    run --test-name-pattern='026M eligibility' "$primary"
    exit
  fi
  patch --silent --batch --fuzz=0 --output="$primary" "$queue" < "$fixtures/independent-review.patch"
  test "$(git hash-object "$primary")" = 6f8e7e97d166a0fe5f17068fa27e23b8a3a4e189
  if [[ "$1" == writer ]]; then
    writer=$(mktemp test/writer-026m-XXXXXXXX.cjs)
    patch --silent --batch --fuzz=0 --output="$writer" "$primary" < "$fixtures/writer-control.patch"
    test "$(git hash-object "$writer")" = 0481b8d616cce5cfc12be2ddd26d5b667c270757
    run --test-name-pattern='Independent 026L late-(capture|replay|lookup|verify)-key$' "$writer"
  else
    run --test-name-pattern='Independent 026L' "$primary"
  fi
)
supplemental() {
  run test/scoutServicePurchase.test.cjs
  probe continuity
}
case "${1:-all}" in
  all)
    bash test/helpers/runScout026L.sh all
    supplemental
    for kind in primary writer; do for n in 1 2; do probe "$kind"; done; done ;;
  published) bash test/helpers/runScout026L.sh all ;;
  supplemental) supplemental ;;
  primary|writer|continuity) probe "$1" ;;
  *) exit 2 ;;
esac
