#!/usr/bin/env bash
# Run only against disposable checkouts at the two frozen application commits.
set -euo pipefail
umask 077
here=$(cd "$(dirname "$0")" && pwd -P)
repo=$(git -C "$here" rev-parse --show-toplevel)
out=$(realpath -m "${1:?provide a NEW private evidence directory outside the repository}")
R=14647b93246c087cde707082ebe0621ed077a1f2
S=9be2ad0af52a5531dde5f1a9736fb9a16d55d89b
W=7ed192125a6c878a4f9fd431b6c53229bf823ee0
[[ $out != "$repo" && $out != "$repo/"* && ! -e $out && ! -e $repo/.env && -d $repo/node_modules ]]
if env | grep -iE '^(.*DATABASE_URL|PG(HOST|HOSTADDR|SERVICE|SERVICEFILE|DATABASE|PORT|USER|PASSWORD|PASSFILE|OPTIONS)|SCOUT_P0_(QUEUE|AUTONOMOUS)_AUTHORITY)=' >/dev/null; then
  echo "Refusing inherited database settings or Scout authority" >&2
  exit 2
fi
[[ -x ${CHROMIUM_PATH:?absolute path to Chromium required} && $CHROMIUM_PATH = /* ]]
[[ $(node -v) == v22.24.0 && $(postgres --version) == *" 18.7 "* ]]
[[ $(git -C "$repo" rev-parse "$S^") == "$R" ]]
[[ $(git -C "$repo" rev-parse "$S^{tree}") == 5ffa05d286355ff85afd028d2739a3c8344dea84 ]]
git -C "$repo" diff --exit-code "$R" "$W" -- package.json package-lock.json
mkdir "$out"
work=$(mktemp -d "${TMPDIR:-/tmp}/pfX-XXXXXXXX")
trap 'rm -rf -- "$work"' EXIT
mkdir "$work/home"
deps=$(realpath "$repo/node_modules")
git -C "$repo" archive "$S" scripts/qualification007s | tar -xf - -C "$work"
ln -s "$deps" "$work/node_modules"
s="$work/scripts/qualification007s"
{
  git -C "$repo" log -1 --format='%H %T'
  git -C "$repo" log -1 --format='%H %T' "$S"
  node -v
  postgres --version
  "$CHROMIUM_PATH" --version
  sha256sum "$here"/*.cjs "$here"/run.sh "$here"/validate.py "$here"/expected-007w.json
} > "$out/environment"
check() {
  local dir=$1 commit=$2 tree=$3
  [[ ! -e $dir/.env && $(git -C "$dir" rev-parse HEAD HEAD^{tree}) == "$commit"$'\n'"$tree" ]]
  [[ -z $(git -C "$dir" status --porcelain --untracked-files=all) ]]
  git -C "$dir" log -1 --format='%H %T'
}
identities() {
  check "$work/R" "$R" 650bbd35258bac9bc163e876012dd6321ca4d3de
  check "$work/W" "$W" 5ced7772efefacf0a865f2b87e4794c26f69cc55
}
for key in R W; do
  git clone --quiet --no-checkout --shared "$repo" "$work/$key"
  git -C "$work/$key" checkout -q --detach "${!key}"
  ln -s "$deps" "$work/$key/node_modules"
done
identities > "$out/before"
cd "$work/W"
status=0
run() {
  local label=$1 code=0
  shift
  identities > "$out/$label.before"
  mkdir "$work/$label-tmp"
  printf '%q ' "$@" > "$out/$label.command"
  echo >> "$out/$label.command"
  env -i PATH="$PATH" HOME="$work/home" TMPDIR="$work/$label-tmp" CHROMIUM_PATH="$CHROMIUM_PATH" \
    NODE_ENV=test PF_DISABLE_BACKGROUND_WORKERS=1 SCOUT_P0_QUEUE_ENABLED=false SCOUT_P0_AUTONOMOUS_ENABLED=false \
    MAX_P005_EXPECT_PG_MAJOR=18 MAX_P005_REQUIRE_EXPECTED_PG=1 PF_007S_TCP_ADAPTER=1 \
    python3 scripts/qualification006o/reap.py "$@" > "$out/$label.log" 2>&1 || code=$?
  echo "$code" > "$out/$label.exit"
  echo "$label exit $code"
  if [[ $code != 0 ]]; then status=1; fi
  identities > "$out/$label.after"
  cmp "$out/$label.before" "$out/$label.after"
  find "$work/$label-tmp" \( -name postmaster.pid -o -name '*.lock' \) > "$out/$label.residual"
  if [[ -s $out/$label.residual ]]; then status=1; fi
}
# The S runner strips inherited settings and checks its own frozen R tree.
run control bash "$s/run.sh" "$work/R" "$out/control" restricted
for width in 1440 900; do
  dest="$out/w$width"
  mkdir "$dest"
  run "w$width" env PF_X_WIDTH="$width" PF_X_S="$s" PF_007S_TARGET="$work/W" PF_007S_EVIDENCE="$dest" \
    node --require "$s/tcp-postgres.cjs" --test --test-reporter=tap --test-concurrency=1 "$here/journey.test.cjs"
done
run affected env NODE_OPTIONS="--preserve-symlinks --require=$here/affected-loopback.cjs" \
  node --require "$s/tcp-postgres.cjs" --test --test-reporter=tap --test-concurrency=1 \
  test/livingWorkspace*.test.js test/workspaceFieldModel007r.test.js test/workspaceSpatial007rBrowser.test.js \
  test/tenantSelectorSync.test.js test/clarityReviewUiSafety.test.js packages/max/workspace/tests/workspace.test.js \
  test/maxWorkspaceDependencyInjection.test.js test/maxSpatialOwner007u.test.js
identities > "$out/after"
cmp "$out/before" "$out/after"
validation=0
python3 -B "$here/validate.py" "$out" > "$out/report.json" || validation=$?
echo "$validation" > "$out/validation.exit"
if [[ $validation != 0 ]]; then status=1; fi
exit "$status"
