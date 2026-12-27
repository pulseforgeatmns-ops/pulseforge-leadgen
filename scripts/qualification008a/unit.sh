#!/bin/bash
set -eu
umask 077
out=$1
mkdir "$out"
git log -1 --format="%H %T" > "$out/pin"
git show 7f2a6c9936819085b079abb9dc518fcefc361bd5:scripts/qualification007x/affected-loopback.cjs > "$out/guard.cjs"
export NODE_ENV=test
status=0
run() {
  tag=$1
  shift
  code=0
  node --require "$out/guard.cjs" --test --test-reporter=tap --test-concurrency=1 "$@" > "$out/$tag.log" 2>&1 || code=$?
  echo "$code" > "$out/$tag.exit"
  tail -9 "$out/$tag.log"
  if [[ $code != 0 ]]; then status=1; fi
}
run operator packages/max/workspace/tests/operatorContext.test.js test/operatorObjectiveContextInjection.test.js
run related packages/max/workspace/tests/specMaxStatusQueryMissionApprovalGuard.test.js packages/max/workspace/tests/clientIntelligenceContinuity.test.js packages/max/commandDeck/tests/spatialOverview.test.js
exit "$status"
