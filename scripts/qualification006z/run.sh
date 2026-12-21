#!/usr/bin/env bash
set -euo pipefail
umask 077
here=$(cd "$(dirname "$0")" && pwd)
target=$(realpath "$1")
archive=$(realpath "$2")
output=$(realpath -m "$3")
mode=${4:-all}
[[ $(git -C "$target" rev-parse HEAD) == 79f37d891ed7c32f38cc23c8c6d9ab491355b624 ]]
[[ $(git -C "$target" rev-parse HEAD^{tree}) == 33da6df96c296d7a09faebc2c789daad3374a3f0 ]]
[[ -z $(git -C "$target" branch --show-current) && -z $(git -C "$target" status --porcelain) ]]
[[ $(node -v) == v22.24.0 && $(postgres --version) == *" 18.7"* ]]
if env | grep -qiE '^(.*DATABASE_URL|PGHOST|PGHOSTADDR|PGSERVICE|PGDATABASE|PGPORT|PGUSER|PGPASSWORD|PGPASSFILE)='; then exit 2; fi
echo "76b40405babc610b24e658412ac25c291ec02493b05323e254fbf0e01f9b2de3  $archive" | sha256sum -c -
mkdir "$output"
unzip -q "$archive" -d "$output/original"
(cd "$output/original" && sha256sum -c SHA256SUMS) >"$output/archive-check"
failed=0
capture(){
  local label=$1 kit=$2 selection=$3 rc=0
  bash "$kit/run.sh" "$target" "$output/$label" "$selection" prepared >"$output/$label.log" 2>&1 || rc=$?
  echo "$rc" >"$output/$label.rc"
  if ((rc)); then failed=1; fi
}
if [[ $mode != stages && $mode != boot && $mode != forward && $mode != reverse ]]; then
  capture replay-original "$output/original/original-y" all
  capture replay-combined "$output/original/combined-y" browser
fi
if [[ $mode != replay ]]; then
  orders=(forward reverse)
  if [[ $mode == boot ]]; then orders=(boot); fi
  if [[ $mode == forward || $mode == reverse ]]; then orders=("$mode"); fi
  for order in "${orders[@]}"; do
    kit="$output/$order-kit"
    cp -r "$output/original/combined-y" "$kit"
    cp "$here/trace.cjs" "$kit/trace006z.cjs"
    cp "$here/journey.cjs" "$kit/journey.cjs"
    sed -i '/cp "\$here\/marker.cjs" \./a cp "$here/trace006z.cjs" .' "$kit/run.sh"
    if [[ $order == boot ]]; then
      cp "$here/worker.cjs" "$kit/worker006z.cjs"
      sed -i '/cp "\$here\/marker.cjs" \./a cp "$here/worker006z.cjs" .; touch boot-only' "$kit/run.sh"
    fi
    if [[ $order == reverse ]]; then sed -i "s/process.env.PF_006Z_REVERSE === '1'/true/" "$kit/journey.cjs"; fi
    capture "$order" "$kit" browser
  done
fi
[[ -z $(git -C "$target" status --porcelain) ]]

exit "$failed"
