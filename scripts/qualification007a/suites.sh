#!/usr/bin/env bash
set -eu
target=$(realpath "$1")
output=$(realpath -m "$2")
loopback=$(realpath "$3")
mkdir "$output"
cd "$target"
export NODE_ENV=test NODE_OPTIONS="--require=$loopback"
python3 scripts/qualification006o/coverage.py >"$output/phases"
run(){
  local name=$1 rc=0
  shift
  python3 scripts/qualification006o/reap.py node --test --test-reporter=tap --test-concurrency=1 "$@" >"$output/$name.tap" 2>&1 || rc=$?
  echo "$rc" >"$output/$name.rc"
}
run command-deck packages/max/commandDeck/tests/*.test.js \
  test/{commandDeckOperatorBrief,livingCommandBrief,livingCommandDeck,tenantSelectorSync,identityTenantSelection,clarityReviewUiSafety,maxSpreadsheetReviewUi,pilotOnboarding}.test.js \
  test/browser/{identityTenantSelectionBrowser,livingCommandUi}.test.js
run mission packages/mission-engine/tests/*.test.js packages/capabilities/tests/{capabilities,prospectAcquisition}.test.js \
  test/{commandDeckPrerequisites006x,emmettMarker006y,clientsStartupHardening,emmettAutosend,acquisitionMission,p0LegacyMissionHydrationPostgres}.test.js
run recovery test/runtime*005*.test.js
run prepared test/preparedRuntimeSchema005d.test.js
