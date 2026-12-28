#!/usr/bin/env bash
# Git-only reproduction. Run from a clean checkout with offline dependencies.
set -euo pipefail
umask 077
here=$(cd "$(dirname "$0")" && pwd -P)
repo=$(git -C "$here" rev-parse --show-toplevel)
mode=${1:?choose control, reproduce, focus or qualify}
out=$(realpath -m "${2:?new private output directory required}")
case "$mode" in control|reproduce|focus|qualify) ;; *) exit 2 ;; esac
[[ $out != "$repo" && $out != "$repo/"* && ! -e $out && ! -e $repo/.env && -d $repo/node_modules ]]
if env | grep -iE '^(.*DATABASE_URL|PG(HOST|HOSTADDR|SERVICE|SERVICEFILE|DATABASE|PORT|USER|PASSWORD|PASSFILE|OPTIONS)|SCOUT_P0_(QUEUE|AUTONOMOUS)_AUTHORITY)=' >/dev/null; then
  echo 'Refusing inherited database or Scout settings' >&2
  exit 2
fi
[[ $(node -v) == v22.24.0 && $(postgres --version) == *" 18.7 "* ]]
[[ -x ${CHROMIUM_PATH:?absolute Chromium path required} && $CHROMIUM_PATH = /* ]]
W=7ed192125a6c878a4f9fd431b6c53229bf823ee0
WT=5ced7772efefacf0a865f2b87e4794c26f69cc55
X=7f2a6c9936819085b079abb9dc518fcefc361bd5
S=9be2ad0af52a5531dde5f1a9736fb9a16d55d89b
Y=$(git -C "$repo" rev-parse HEAD)
[[ $(git -C "$repo" rev-parse "$W^{tree}") == "$WT" ]]
[[ $(git -C "$repo" rev-parse "$X^{tree}") == c5d17915bf1926834ea1ea858f49428ed7b8a820 ]]
[[ $(git -C "$repo" rev-parse "$S^{tree}") == 5ffa05d286355ff85afd028d2739a3c8344dea84 ]]
git -C "$repo" merge-base --is-ancestor "$W" "$Y"
git -C "$repo" diff --exit-code "$W" "$Y" -- package.json package-lock.json
target=$Y
if [[ $mode == control || $mode == reproduce ]]; then target=$W; fi
tree=$(git -C "$repo" rev-parse "$target^{tree}")
mkdir "$out"
work=$(mktemp -d "${TMPDIR:-/tmp}/pfY-XXXXXXXX")
trap 'rm -rf -- "$work"' EXIT
mkdir "$work/home"
deps=$(realpath "$repo/node_modules")
identity() {
  [[ ! -e $1/.env && $(git -C "$1" rev-parse HEAD) == "$2" ]]
  [[ -z $(git -C "$1" status --porcelain --untracked-files=all) ]]
  git -C "$1" log -1 --format='%H %T'
}
identity "$repo" "$Y" > "$out/launcher"
{
  git -C "$repo" log -1 --format='%H %T' "$X"
  git -C "$repo" log -1 --format='%H %T' "$S"
  git -C "$repo" log -1 --format='%H %T' "$target"
  node -v
  postgres --version
  "$CHROMIUM_PATH" --version
} > "$out/environment"
# X stays external. Adapt only its identity literals in a private copy.
git clone -qn --shared "$repo" "$work/tool"
git -C "$work/tool" checkout -q --detach "$X"
ln -s "$deps" "$work/tool/node_modules"
identity "$work/tool" "$X" > "$out/tool"
x="$work/tool/scripts/qualification007x"
python3 -B - "$x" "$W" "$target" "$WT" "$tree" <<'PY'
from pathlib import Path
import sys
root, w, target, wt, tree = sys.argv[1:]
for name, trees in [('run.sh', 1), ('validate.py', 1), ('fixture.cjs', 0)]:
    path = Path(root, name)
    data = path.read_text()
    if data.count(w) != 1 or data.count(wt) != trees:
        raise ValueError('unexpected X identity sites')
    if target != w:
        path.write_text(data.replace(w, target).replace(wt, tree))
# Separate supplemental harness only. Expose the existing test fixture pools
# to the parent test for owner seeding and independent read-only controls.
original = Path(root, 'fixture.cjs').read_text()
marker = 'return { start, stop, verify,'
if original.count(marker) != 1:
    raise ValueError('X fixture shape changed')
Path(root, 'counts.cjs').write_text(original.replace(marker, 'return { db, runtime, start, stop, verify,'))
PY
git -C "$work/tool" diff --no-renames > "$out/identity.diff"
git -C "$repo" archive "$S" scripts/qualification007s | tar xf - -C "$work"
ln -s "$deps" "$work/node_modules"
s=$work/scripts/qualification007s
git clone -qn --shared "$repo" "$work/app"
git -C "$work/app" checkout -q --detach "$target"
ln -s "$deps" "$work/app/node_modules"
cd "$work/app"
status=0
lane() {
  local label=$1 code=0
  shift
  identity . "$target" > "$out/$label.before"
  mkdir "$out/$label" "$work/$label-tmp"
  printf '%q ' "$@" > "$out/$label.command"
  env -i PATH="$PATH" HOME="$work/home" TMPDIR="$work/$label-tmp" CHROMIUM_PATH="$CHROMIUM_PATH" \
    NODE_ENV=test PF_DISABLE_BACKGROUND_WORKERS=1 SCOUT_P0_QUEUE_ENABLED=false SCOUT_P0_AUTONOMOUS_ENABLED=false \
    MAX_P005_EXPECT_PG_MAJOR=18 MAX_P005_REQUIRE_EXPECTED_PG=1 PF_007S_TCP_ADAPTER=1 \
    PF_007S_TARGET="$PWD" PF_X_S="$s" PF_Y_FIXTURE="$x/counts.cjs" PF_007S_EVIDENCE="$out/$label" \
    NODE_OPTIONS="--require=$x/affected-loopback.cjs" \
    python3 scripts/qualification006o/reap.py "$@" > "$out/$label.log" 2>&1 || code=$?
  echo "$code" > "$out/$label.exit"
  echo "$label exit $code"
  if [[ $code != 0 ]] || ! grep -qx '# fail 0' "$out/$label.log" ||
    ! grep -qx '# skipped 0' "$out/$label.log" || ! grep -qx '# cancelled 0' "$out/$label.log" ||
    ! grep -qx '# todo 0' "$out/$label.log"; then status=1; fi
  identity . "$target" > "$out/$label.after"
  cmp "$out/$label.before" "$out/$label.after"
  find "$work/$label-tmp" \( -name postmaster.pid -o -name '*.lock' \) > "$out/$label.residual"
  if [[ -s $out/$label.residual ]]; then status=1; fi
}
node_test=(node --require "$s/tcp-postgres.cjs" --test --test-reporter=tap --test-concurrency=1)
if [[ $mode != control ]]; then
  lane knowledge "${node_test[@]}" "$here/knowledge.test.cjs"
fi
if [[ $mode != reproduce ]]; then
  lane tenants "${node_test[@]}" test/tenantWorkspace.test.js test/registrationWorkspace.test.js \
    packages/max/workspace/tests/tenantContext.test.js
fi
if [[ $mode == focus || $mode == qualify ]]; then
  lane acceptance "${node_test[@]}" "$here/acceptance.test.cjs"
fi
if [[ $mode == control || $mode == qualify ]]; then
  code=0
  bash "$x/run.sh" "$out/external" > "$out/external.log" 2>&1 || code=$?
  echo "$code" > "$out/external.exit"
  cat "$out/external.log"
  if [[ $code != 0 ]]; then status=1; fi
fi
identity "$repo" "$Y" > "$out/launcher.after"
cmp "$out/launcher" "$out/launcher.after"
exit "$status"
