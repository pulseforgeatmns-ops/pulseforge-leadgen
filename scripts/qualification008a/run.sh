#!/usr/bin/env bash
# External test launcher. Neither the product checkout nor the frozen profiles are edited.
set -euo pipefail
umask 077
here=$(cd "$(dirname "$0")" && pwd -P)
root=$(git -C "$here" rev-parse --show-toplevel)
cd "$root"
mode=${1:?baseline or candidate}
out=$(realpath -m "${2:?new evidence directory outside Git}")
[[ $mode == baseline || $mode == candidate ]]
[[ ! -e $out && $out != "$root" && $out != "$root/"* && ! -e .env ]]
[[ $(id -u) != 0 && $(node -v) == v22.24.0 && $(postgres --version) == *" 18.7 "* ]]
[[ ${CHROMIUM_PATH:?} = /* && $("$CHROMIUM_PATH" --version) == *156.0.8078.79* ]]
if env | grep -iqE '^(.*DATABASE_URL|PG(HOST|HOSTADDR|PORT|USER|SERVICE|SERVICEFILE|DATABASE|OPTIONS|PASSWORD|PASSFILE)|SCOUT_P0_(QUEUE|AUTONOMOUS)_AUTHORITY)='; then
  echo 'Refusing inherited authority' >&2
  exit 2
fi
Z=d7d147040dc14c1d8b4d46c055c6a7459b84a801
X=7f2a6c9936819085b079abb9dc518fcefc361bd5
S=9be2ad0af52a5531dde5f1a9736fb9a16d55d89b
[[ $(git rev-parse "$Z^{tree}") == c63f29e6d28062bffced95a85d81136f0758514a ]]
[[ $(git rev-parse "$X^{tree}") == c5d17915bf1926834ea1ea858f49428ed7b8a820 ]]
[[ $(git rev-parse "$S^{tree}") == 5ffa05d286355ff85afd028d2739a3c8344dea84 ]]
head=$(git rev-parse HEAD)
git merge-base --is-ancestor "$Z" "$head"
git diff --exit-code "$Z" "$head" -- migrations scripts/database scripts/qualification007{y,z} package*.json .github
target=$Z
if [[ $mode == candidate ]]; then
  [[ -z $(git status --porcelain) ]]
  target=$head
fi
mkdir "$out"
tmp=$(mktemp -d "${TMPDIR:-/tmp}/a-XXXXXXXX")
trap 'rm -rf -- "$tmp"' EXIT
deps=$(realpath node_modules)
git clone -qn --shared "$root" "$tmp/app"
git -C "$tmp/app" checkout -q --detach "$target"
git archive "$S" scripts/qualification007s | tar -xf - -C "$tmp"
git archive "$X" scripts/qualification007x | tar -xf - -C "$tmp"
ln -s "$deps" "$tmp/app/node_modules"
ln -s "$deps" "$tmp/node_modules"
s="$tmp/scripts/qualification007s"
x="$tmp/scripts/qualification007x"
cd "$tmp/app"
identity() {
  [[ ! -e .env && -z $(git status --porcelain) && $(git rev-parse HEAD) == "$target" ]]
  git log -1 --format='%H %T'
}
identity > "$out/before"
{ node -v; postgres --version; "$CHROMIUM_PATH" --version; sha256sum "$here"/*.cjs "$here"/run.sh; } > "$out/environment"
node "$here/fixture.cjs" "$x" "$target"
status=0
for lane in sources desktop tablet; do
  mkdir "$tmp/$lane" "$tmp/$lane/home" "$out/$lane"
  code=0
  env -i PATH="$PATH" HOME="$tmp/$lane/home" TMPDIR="$tmp/$lane" CHROMIUM_PATH="$CHROMIUM_PATH" \
    NODE_ENV=test PF_DISABLE_BACKGROUND_WORKERS=1 SCOUT_P0_QUEUE_ENABLED=false SCOUT_P0_AUTONOMOUS_ENABLED=false \
    MAX_P005_EXPECT_PG_MAJOR=18 MAX_P005_REQUIRE_EXPECTED_PG=1 PF_007S_TCP_ADAPTER=1 PF_007S_TARGET="$PWD" \
    PF_X_S="$s" PF_Y_FIXTURE="$x/fixture.cjs" PF_007S_EVIDENCE="$out/$lane" PF_Z_EXPAND="$here/fixture.cjs" PF_008A_X="$x" PF_008A_LANE="$lane" \
    NODE_OPTIONS="--require=$x/affected-loopback.cjs" \
    python3 scripts/qualification006o/reap.py node --require "$s/tcp-postgres.cjs" --test --test-concurrency=1 \
      --test-reporter=tap "$here/brief.test.cjs" > "$out/$lane.log" 2>&1 || code=$?
  echo "$code" > "$out/$lane.exit"
  echo "$lane exit $code"
  count=6; if [[ $lane == sources ]]; then count=12; fi
  grep -qx "# tests $count" "$out/$lane.log" || status=1
  identity > "$out/$lane.after"
  cmp "$out/before" "$out/$lane.after"
  find "$tmp/$lane" \( -name postmaster.pid -o -name '*.lock' \) > "$out/$lane.residual"
  [[ $code == 0 && ! -s $out/$lane.residual ]] || status=1
  for k in skipped cancelled todo fail; do grep -qx "# $k 0" "$out/$lane.log" || status=1; done
done
[[ $(git -C "$root" rev-parse HEAD) == "$head" ]]
exit "$status"
