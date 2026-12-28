#!/usr/bin/env bash
set -euo pipefail
umask 077

script=$(cd "$(dirname "$0")" && pwd)
repo=$(git -C "$script" rev-parse --show-toplevel)
y=$(realpath "$1")
out=$(realpath -m "$2")
mode=${3:-all}
d=a9178e64e3e43166c8c6dfa69f60e0f43c98eb53
c=56cb4fe14ae9a5382c0df73fa6ab347f46a9a833
a=f3d243584b5e7dab0f5477239870f4dd02e8b407
b=c2ec8f9f5811ffa9ba5b8c399b90a1b050e096a8
z=3c81ca5d95a833cd7a542997d35d43404885d565
current=$(git -C "$repo" rev-parse HEAD)
[[ $(node -v) == v22.24.0 && $(postgres --version) == *" 18.7"* ]]
[[ -z $(git -C "$repo" status --porcelain) ]]
[[ $(git -C "$repo" rev-parse "$d^{tree}") == c2c258bcea74f15587e909b3c43fa78adf25aa8d ]]
git -C "$repo" merge-base --is-ancestor "$d" "$current"
if git -C "$repo" diff --name-only "$d" "$current" |
   grep -vEx 'test/livingWorkspaceReleaseStartup004z.test.js|scripts/qualification007e/[^/]+'; then
  exit 2
fi
if env | grep -qiE '^(.*DATABASE_URL|PGHOST|PGHOSTADDR|PGSERVICE|PGDATABASE|PGPORT|PGUSER|PGPASSWORD|PGPASSFILE)='; then exit 2; fi
echo "76b40405babc610b24e658412ac25c291ec02493b05323e254fbf0e01f9b2de3  $y" | sha256sum -c -
mkdir "$out"
scratch=$(mktemp -d)
trap 'rm -rf "$scratch"' EXIT
node_modules=$(realpath "$repo/node_modules")
source_tree() {
  mkdir "$scratch/$1"
  git -C "$repo" archive "$2" | tar -x -C "$scratch/$1"
  ln -s "$node_modules" "$scratch/$1/node_modules"
}
export PF_DISABLE_BACKGROUND_WORKERS=1 NODE_ENV=test
run() {
  local label=$1 rc=0
  shift
  printf '%q ' "$@" >>"$out/commands"
  printf '\n' >>"$out/commands"
  "$@" >"$out/$label.tap" 2>&1 || rc=$?
  echo "$rc" >"$out/$label.rc"
}
observed() {
  local target=$1 label=$2 fault=${3:-}
  (
    cd "$target"
    export PF_007E_EVIDENCE="$out/$label.jsonl" PF_007E_FAULT="$fault"
    export NODE_OPTIONS="${NODE_OPTIONS:+$NODE_OPTIONS }--require=$script/observe.cjs"
    run "$label" python3 scripts/qualification006o/reap.py node --test \
      --test-reporter=tap test/livingWorkspaceReleaseStartup004z.test.js
  )
}
if [[ $mode == all || $mode == fixture ]]; then
  source_tree c "$c"
  source_tree d "$d"
  observed "$scratch/c" original-c
  observed "$scratch/d" original-d
  cp "$repo/test/livingWorkspaceReleaseStartup004z.test.js" \
     "$scratch/d/test/livingWorkspaceReleaseStartup004z.test.js"
  observed "$scratch/d" corrected-d
  observed "$repo" corrected-e
  for fault in jsonb sequence roster scoped-tables; do
    observed "$repo" "negative-$fault" "$fault"
  done
  python3 "$script/verify.py" fixture "$out"
fi
if [[ $mode == all || $mode == regression ]]; then
  (
    cd "$repo"
    tap() {
      local label=$1
      shift
      run "$label" python3 scripts/qualification006o/reap.py node --test \
        --test-reporter=tap --test-concurrency=1 "$@"
    }
    tap standalone test/livingWorkspaceReleaseStartup004z.test.js
    tap living-first test/livingWorkspace*.test.js
    tap living-second test/livingWorkspace*.test.js
    local_rc=0
    python3 "$script/verify.py" regression "$out" || local_rc=$?
    run readiness env PF_007D_TARGET="$repo" node --test --test-reporter=tap scripts/qualification007d/readiness.test.cjs
    run smoke npm run test:global-smoke
    run governed env -u PF_DISABLE_BACKGROUND_WORKERS node --test --test-reporter=tap test/governedOutboundStartup.test.js
    tap managed test/databaseRuntimePostgres.test.js
    tap portal test/anchorPortalStartupPostgres.test.js test/anchorPortalStartupSafety.test.js \
      test/anchorPortalStandalone.test.js test/browser/anchorPortalStandaloneBrowser.test.js
    tap prepared test/preparedRuntimeSchema005d.test.js
    tap recovery test/runtime*005*.test.js
    python3 scripts/qualification006o/coverage.py >"$out/phases"
    for check in readiness smoke governed managed portal prepared recovery; do
      if [[ $(cat "$out/$check.rc") != 0 ]]; then local_rc=1; fi
    done
    exit "$local_rc"
  )
fi
if [[ $mode == all || $mode == staged ]]; then
  [[ -z $(git -C "$repo" branch --show-current) ]]
  source_tree a "$a"
  # The frozen runner verifies the Z revision with Git. Use the supplied detached checkout.
  z_checkout=$(realpath "${PF_007E_FROZEN_Z:?Supply the clean detached 006Z checkout}")
  b_checkout=$(realpath "${PF_007E_FROZEN_B:?Supply the clean detached 007B checkout}")
  [[ $(git -C "$z_checkout" rev-parse HEAD) == "$z" && -z $(git -C "$z_checkout" status --porcelain) ]]
  [[ $(git -C "$b_checkout" rev-parse HEAD) == "$b" && -z $(git -C "$b_checkout" status --porcelain) ]]
  run process bash "$repo/scripts/qualification007d/run-probe.sh" "$repo" "$y" "$out/probe" "$b_checkout"
  for stage in boot replay stages; do
    run "$stage" bash "$scratch/a/scripts/qualification007a/run.sh" "$repo" "$z_checkout" "$y" "$out/$stage" "$stage"
  done
  run verifier env PF_006Z_TARGET="$repo" node "$z_checkout/scripts/qualification006z/verify.cjs" \
    "$out/stages/forward" "$out/stages/reverse"
  unzip -p "$y" browser-evidence.py >"$scratch/browser-evidence.py"
  ln -s "$out/replay/replay-original" "$scratch/y-original"
  ln -s "$out/replay/replay-combined" "$scratch/y-combined"
  (cd "$scratch" && run browser python3 browser-evidence.py)
  python3 "$script/verify.py" staged "$out"
fi
[[ $(git -C "$repo" rev-parse HEAD) == "$current" && -z $(git -C "$repo" status --porcelain) ]]
