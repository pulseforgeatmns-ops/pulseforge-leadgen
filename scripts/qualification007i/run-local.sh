#!/usr/bin/env bash
set -euo pipefail
umask 077
here=$(cd "$(dirname "$0")" && pwd)
h=$(realpath "$1")
g=$(realpath "$2")
f=$(realpath "$3")
a=$(realpath "$4")
b=$(realpath "$5")
z=$(realpath "$6")
archive=$(realpath "$7")
out=$(realpath -m "$8")
[[ $(node -v) == v22.24.0 && $(postgres --version) == *" 18.7"* ]]
if env | grep -qiE '^(.*DATABASE_URL|PGHOST|PGHOSTADDR|PGSERVICE|PGDATABASE|PGPORT|PGUSER|PGPASSWORD|PGPASSFILE|SCOUT_P0_(QUEUE|AUTONOMOUS)_AUTHORITY)='; then exit 2; fi
export PF_DISABLE_BACKGROUND_WORKERS=1 SCOUT_P0_QUEUE_ENABLED=false SCOUT_P0_AUTONOMOUS_ENABLED=false
export CHROMIUM_PATH=/usr/bin/chromium NODE_ENV=test
verify() {
  [[ $(git -C "$h" rev-parse HEAD HEAD^{tree}) == $'dc2bdff90f7427b3558848d92c1a8e25204c1c6d\n57ef0cd97b0643346f52f8cedf56a4eecdb63c72' ]]
  for target in "$h" "$g" "$f" "$a" "$b" "$z"; do
    [[ -z $(git -C "$target" status --porcelain) && -z $(git -C "$target" branch --show-current) ]]
  done
  [[ $(git -C "$g" rev-parse HEAD) == bd2095568b4159317f451ce87e923132166873e9 ]]
  [[ $(git -C "$f" rev-parse HEAD HEAD^{tree}) == $'c7cb233cd488af7c77bc91b30c4aaa09b5c1330b\n39573f3f11efae6f5be251f781c05de6924eb5a2' ]]
  [[ $(git -C "$a" rev-parse HEAD) == f3d243584b5e7dab0f5477239870f4dd02e8b407 ]]
  [[ $(git -C "$b" rev-parse HEAD) == c2ec8f9f5811ffa9ba5b8c399b90a1b050e096a8 ]]
  [[ $(git -C "$z" rev-parse HEAD) == 3c81ca5d95a833cd7a542997d35d43404885d565 ]]
  [[ $(git -C "$h" rev-list --count bd2095568..HEAD) == 5 ]]
  [[ $(git -C "$h" diff --name-only bd2095568 HEAD | wc -l) == 16 ]]
  git -C "$h" merge-base --is-ancestor f9e7f60e49af84bdca15f56e2f9cd450ebe9da48 HEAD
}
verify
mkdir "$out"
trap verify EXIT
df -h "$out" >"$out/disk-start"
git -C "$h" show b3215df3a6c36cff47366090f9f8422504552afe:scripts/qualification006e/loopback.cjs >"$out/loopback.cjs"
run() {
  local label=$1 code=0
  shift
  printf '%s ' "$label" >>"$out/commands"
  printf '%q ' "$@" >>"$out/commands"
  printf '\n' >>"$out/commands"
  "$@" >"$out/$label.log" 2>&1 || code=$?
  printf '%s\n' "$code" >"$out/$label.rc"
  printf '%s %s\n' "$label" "$code"
}
tests() (
  local dir=$1
  shift
  cd "$dir"
  export NODE_OPTIONS="--preserve-symlinks --require=$out/loopback.cjs"
  export TMPDIR="$dir/pg-temp"
  if [[ $dir == "$h" ]]; then
    TMPDIR=$(mktemp -d "$out/test-tmp.XXXXXX")
    trap 'rmdir "$TMPDIR" 2>/dev/null || true' EXIT
  else
    mkdir "$TMPDIR"
  fi
  python3 "$h/scripts/qualification006o/reap.py" node --test --test-reporter=tap --test-concurrency=1 "$@"
)
with_count() (
  local label=$1 expected=$2
  shift 2
  run "$label" "$@"
  [[ $(cat "$out/$label.rc") == 0 ]] || exit 1
  grep -Fx "# pass $expected" "$out/$label.log" || exit 1
  for no in fail skipped cancelled; do grep -Fx "# $no 0" "$out/$label.log" || exit 1; done
)

run validator-tests python3 -B -O "$here/validator-tests.py"
run named bash "$here/run-named.sh" "$h" "$g" "$f" "$archive" "$out/named"
for lane in red archived acceptance; do
  mode=$lane
  [[ $lane != acceptance ]] || mode=all
  run "$lane" bash "$h/scripts/qualification007h/run.sh" "$h" "$g" "$f" "$archive" "$out/$lane" "$mode"
done
run browser-controls python3 -B -O "$here/browser-controls.py" "$out"
run cutovers python3 -B -O "$here/cutover.py" "$h" "$archive" "$out/cutovers"
run process bash "$h/scripts/qualification007d/run-probe.sh" "$h" "$archive" "$out/probe" "$b"
run stages bash "$a/scripts/qualification007a/run.sh" "$h" "$z" "$archive" "$out/stages" stages
run verifier env PF_006Z_TARGET="$h" node "$z/scripts/qualification006z/verify.cjs"   "$out/stages/forward" "$out/stages/reverse"

mapfile -t recovery < <(cd "$h"; printf '%s\n' test/runtime*005*.test.js)
status=0
with_count recovery 70 tests "$h" "${recovery[@]}" || status=1
run phases bash -c 'cd "$1"; python3 scripts/qualification006o/coverage.py' _ "$h"
[[ $(wc -l <"$out/phases.log") == 57 ]] || status=1
with_count focused-max 67 tests "$h" test/{maxClaimCollision006pPostgres,maxReliabilityOutboundAdapterPostgres,maxDurableExecutionOwnershipPostgres,maxReliabilityCorePostgres}.test.js || status=1
with_count strict-brevo 6 tests "$h" test/anchorDailyOutboundEmmettSnapshotPostgres.test.js || status=1
for round in 0 1; do
  mkdir -p "$out/scout-$round/private"
  export PF_006J_ROUND="$round"
  with_count "scout-$round" "$((67+round))" tests "$out/scout-$round/private"     "$h/test/scoutReplenishmentReliabilityQueuePostgres.test.js" "$h/test/scoutPromotionEvidence.test.js" || status=1
done
unset PF_006J_ROUND
for label in validator-tests named browser-controls cutovers process stages verifier recovery phases focused-max strict-brevo scout-0 scout-1; do
  [[ $(cat "$out/$label.rc") == 0 ]] || status=1
done
df -h "$out" >"$out/disk-finish"
exit "$status"
