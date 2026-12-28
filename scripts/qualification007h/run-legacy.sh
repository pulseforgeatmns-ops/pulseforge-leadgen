#!/usr/bin/env bash
set -euo pipefail
umask 077
here=$(cd "$(dirname "$0")" && pwd)
adapter=$(realpath "$1")
target=$(realpath "$2")
extracted=$(realpath "$3")
output=$(realpath -m "$4")
id=$5
mkdir "$output"
cmp "$extracted/combined-y/browser.cjs" "$target/test/helpers/commandDeckHydration006w.cjs"
(cd "$extracted" && sha256sum -c SHA256SUMS) >"$output/archive-check"
status=0
for driver in original supplemental; do
  kit="$output/$driver-kit"
  python3 "$adapter/assemble.py" "$extracted" "$kit" "$adapter" "$driver"
  if [[ $driver == original ]]; then
    cmp "$kit/browser.cjs" "$extracted/original-y/browser.cjs"
    cp "$kit/journey.cjs" "$output/original-journey-with-names.cjs"
    python3 "$here/prepare-legacy.py" "$kit"
    diff -u "$output/original-journey-with-names.cjs" "$kit/journey.cjs" >"$output/original-fixture.diff" || [[ $? == 1 ]]
  fi
  rc=0
  PF_007F_ID="$id" PF_007F_DRIVER="$driver" bash "$kit/run.sh" \
    "$target" "$output/$driver" browser prepared >"$output/$driver.log" 2>&1 || rc=$?
  echo "$rc" >"$output/$driver.rc"
  if ((rc)); then status=1; fi
done
python3 -B "$adapter/validate.py" "$output" "$id" >"$output/validation.log" 2>&1 || status=1
exit "$status"
