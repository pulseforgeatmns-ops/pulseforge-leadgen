#!/usr/bin/env bash
set -euo pipefail
umask 077
here=$(cd "$(dirname "$0")" && pwd)
target=$(realpath "$1")
archive=$(realpath "$2")
output=$(realpath -m "$3")
helpers=$(realpath "$4")
mode=acceptance
[[ $mode == control || $mode == acceptance ]]
sha=76b40405babc610b24e658412ac25c291ec02493b05323e254fbf0e01f9b2de3
pin=79f37d891ed7c32f38cc23c8c6d9ab491355b624
tree=33da6df96c296d7a09faebc2c789daad3374a3f0
[[ $(node -v) == v22.24.0 && $(postgres --version) == *" 18.7"* ]]
echo "$sha  $archive" | sha256sum -c -
mkdir "$output"
unzip -q "$archive" -d "$output/original"
(cd "$output/original" && sha256sum -c SHA256SUMS) >"$output/archive-check"
kit="$output/probe-kit"
cp -r "$output/original/combined-y" "$kit"
revision=$(git -C "$target" rev-parse HEAD)
target_tree=$(git -C "$target" rev-parse HEAD^{tree})
sed -i "s/$pin/$revision/g;s/$tree/$target_tree/g" "$kit/run.sh"
cp "$helpers/scripts/qualification007b/observe-readiness.cjs" "$kit"
cp "$here/health-sql.cjs" "$kit"
cp "$here/probe.cjs" "$kit/journey.cjs"
cp "$helpers/scripts/qualification007b/prepare-probe.cjs" "$kit/marker.cjs"
printf '%s\n' "$mode" >"$kit/probe-mode"
sed -i '/cp "\$here\/marker.cjs" \./a cp "$here"/{observe-readiness.cjs,health-sql.cjs,probe-mode} .' "$kit/run.sh"
rc=0
bash "$kit/run.sh" "$target" "$output/result" browser prepared >"$output/attempt.log" 2>&1 || rc=$?
echo "$rc" >"$output/attempt.rc"
exit "$rc"
