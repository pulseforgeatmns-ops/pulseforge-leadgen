#!/usr/bin/env bash
set -euo pipefail
umask 077
here=$(cd "$(dirname "$0")" && pwd)
target=$(realpath "$1")
z=$(realpath "$2")
archive=$(realpath "$3")
output=$(realpath -m "$4")
mode=${5:-all}
pin=79f37d891ed7c32f38cc23c8c6d9ab491355b624
tree=33da6df96c296d7a09faebc2c789daad3374a3f0
[[ $(git -C "$z" rev-parse HEAD) == 3c81ca5d95a833cd7a542997d35d43404885d565 ]]
revision=$(git -C "$target" rev-parse HEAD)
target_tree=$(git -C "$target" rev-parse HEAD^{tree})
git -C "$target" merge-base --is-ancestor "$pin" "$revision"
[[ -z $(git -C "$target" branch --show-current) && -z $(git -C "$target" status --porcelain) ]]
[[ $(node -v) == v22.24.0 && $(postgres --version) == *" 18.7"* ]]
if env | grep -qiE '^(.*DATABASE_URL|PGHOST|PGHOSTADDR|PGSERVICE|PGDATABASE|PGPORT|PGUSER|PGPASSWORD|PGPASSFILE)='; then exit 2; fi
echo "76b40405babc610b24e658412ac25c291ec02493b05323e254fbf0e01f9b2de3  $archive" | sha256sum -c -
mkdir "$output"
unzip -q "$archive" -d "$output/original"
(cd "$output/original" && sha256sum -c SHA256SUMS) >"$output/archive-check"
scripts="$z/scripts/qualification006z"
status=0
capture(){
  local label=$1 kit=$2 selection=$3 rc=0
  bash "$kit/run.sh" "$target" "$output/$label" "$selection" prepared >"$output/$label.log" 2>&1 || rc=$?
  echo "$rc" >"$output/$label.rc"
  if ((rc)); then status=1; fi
}
prepare(){
  local label=$1 source=$2
  kit="$output/$label-kit"
  cp -r "$output/original/$source" "$kit"
  sed -i "s/$pin/$revision/g;s/$tree/$target_tree/g" "$kit/run.sh"
}
if [[ $mode == all || $mode == replay ]]; then
  prepare replay-original original-y
  capture replay-original "$kit" all
  prepare replay-combined combined-y
  capture replay-combined "$kit" browser
fi
if [[ $mode == all || $mode == stages || $mode == forward || $mode == reverse || $mode == boot ]]; then
  orders=(forward reverse)
  if [[ $mode == boot || $mode == forward || $mode == reverse ]]; then orders=("$mode"); fi
  for order in "${orders[@]}"; do
    prepare "$order" combined-y
    cp "$scripts/trace.cjs" "$kit/trace006z.cjs"
    cp "$scripts/journey.cjs" "$kit/journey.cjs"
    sed -i '/cp "\$here\/marker.cjs" \./a cp "$here/trace006z.cjs" .' "$kit/run.sh"
    if [[ $order == reverse ]]; then sed -i "s/process.env.PF_006Z_REVERSE === '1'/true/" "$kit/journey.cjs"; fi
    if [[ $order == boot ]]; then
      cp "$here"/{boot,worker}.cjs "$kit"
      sed -i '/cp "\$here\/marker.cjs" \./a cp "$here"/{boot,worker}.cjs .; touch boot-only' "$kit/run.sh"
      sed -i '/  const order =/i\  if (fs.existsSync(path.join(__dirname,"boot-only"))) { await require("./boot.cjs")({ read, env, snapshot, before, evidence, root, set, save }); return; }' "$kit/journey.cjs"
      # Keep the projection and snapshot code. Use A's pre-lock protocol.
      sed -i '/^  if (fs.existsSync(path.join(__dirname, .boot-only.))) {$/,/^  }$/d' "$kit/journey.cjs"
    fi
    capture "$order" "$kit" browser
  done
fi
[[ $(git -C "$target" rev-parse HEAD) == "$revision" && -z $(git -C "$target" status --porcelain) ]]
exit "$status"
