#!/usr/bin/env bash
set -euo pipefail
umask 077
here=$(cd "$(dirname "$0")" && pwd -P)
root=$(git -C "$here" rev-parse --show-toplevel)
cd "$root"
out=$(realpath -m "${1:?fresh outside evidence path}")
A=cba0bb9d1cdf7c746203cc7306f77b6d3ca39456
X=7f2a6c9936819085b079abb9dc518fcefc361bd5
S=9be2ad0af52a5531dde5f1a9736fb9a16d55d89b
[[ ! -e $out && $out != "$root"/* && ! -e .env && $(id -u) != 0 ]]
[[ $(node -v) == v22.24.0 && $(postgres --version) == *" 18.7 "* && $("$CHROMIUM_PATH" --version) == *156.0.8078.79* ]]
if env | grep -iqE '^(.*DATABASE_URL|PG(HOST|HOSTADDR|PORT|USER|SERVICE|SERVICEFILE|DATABASE|OPTIONS|PASSWORD|PASSFILE)|SCOUT_P0_(QUEUE|AUTONOMOUS)_AUTHORITY)='; then exit 2; fi
[[ $(git rev-parse "$A^{tree}") == fd88095810e685d495ed9bb8be456b1ab73df333 ]]
[[ $(git rev-parse "$X^{tree}") == c5d17915bf1926834ea1ea858f49428ed7b8a820 ]]
git merge-base --is-ancestor d7d147040dc14c1d8b4d46c055c6a7459b84a801 "$A"
git merge-base --is-ancestor c460eee7fb4f4bef8dbbe599ddbc00bf268b37ab "$A"
tmp=$(mktemp -d "${TMPDIR:-/tmp}/b-XXXXXX")
trap 'rm -rf -- "$tmp"' EXIT
mkdir "$out"
deps=$(realpath node_modules)
git clone -qn --shared "$root" "$tmp/app"
git -C "$tmp/app" checkout -q --detach "$A"
git archive "$S" scripts/qualification007s | tar -xf - -C "$tmp"
git archive "$X" scripts/qualification007x | tar -xf - -C "$tmp"
ln -s "$deps" "$tmp/app/node_modules"
ln -s "$deps" "$tmp/node_modules"
s="$tmp/scripts/qualification007s"
x="$tmp/scripts/qualification007x"
cd "$tmp/app"
identity(){
  [[ ! -e .env && -z $(git status --porcelain) && $(git rev-parse HEAD) == "$A" ]]
  git log -1 --format='%H %T'
}
identity > "$out/before"
{ node -v; postgres --version; "$CHROMIUM_PATH" --version; sha256sum "$here"/*.cjs "$here"/run.sh; } > "$out/environment"
expand="$PWD/scripts/qualification008a/fixture.cjs"
node "$expand" "$x" "$A"
status=0
lanes=(1-1440 1-1180 1-900 2-1440 2-1180 2-900)
if [[ $# == 2 ]]; then lanes=("diagnostic-${2:?width}"); fi
for lane in "${lanes[@]}"; do
  mkdir "$tmp/$lane" "$tmp/$lane/home" "$out/$lane"
  code=0
  env -i PATH="$PATH" HOME="$tmp/$lane/home" TMPDIR="$tmp/$lane" CHROMIUM_PATH="$CHROMIUM_PATH" \
    NODE_ENV=test PF_DISABLE_BACKGROUND_WORKERS=1 SCOUT_P0_QUEUE_ENABLED=false SCOUT_P0_AUTONOMOUS_ENABLED=false \
    MAX_P005_EXPECT_PG_MAJOR=18 MAX_P005_REQUIRE_EXPECTED_PG=1 PF_007S_TCP_ADAPTER=1 PF_007S_TARGET="$PWD" \
    PF_X_S="$s" PF_Y_FIXTURE="$x/fixture.cjs" PF_007S_EVIDENCE="$out/$lane" PF_Z_EXPAND="$expand" PF_008B="$lane" \
    NODE_OPTIONS="--require=$x/affected-loopback.cjs" \
    python3 scripts/qualification006o/reap.py node --require "$s/tcp-postgres.cjs" --test --test-concurrency=1 \
      --test-reporter=tap "$here/journey.test.cjs" > "$out/$lane.log" 2>&1 || code=$?
  echo "$code" > "$out/$lane.exit"
  echo "$lane exit $code"
  identity > "$out/$lane.after"
  cmp "$out/before" "$out/$lane.after"
  find "$tmp/$lane" \( -name postmaster.pid -o -name '*.lock' \) > "$out/$lane.residual"
  [[ $code == 0 && ! -s $out/$lane.residual ]] || status=1
  grep -qx '# tests 1' "$out/$lane.log" || status=1
  for k in skipped cancelled todo fail; do grep -qx "# $k 0" "$out/$lane.log" || status=1; done
done
exit "$status"
