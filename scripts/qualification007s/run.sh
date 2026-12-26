#!/usr/bin/env bash
set -euo pipefail
umask 077
here=$(cd "$(dirname "$0")" && pwd)
target=$(realpath "${1:?frozen 007R checkout required}")
out=$(realpath -m "${2:?new evidence directory required}")
mode=${3:-all}
pin=14647b93246c087cde707082ebe0621ed077a1f2
tree=650bbd35258bac9bc163e876012dd6321ca4d3de
[[ $mode == all || $mode == living || $mode == affected || $mode == restricted ]]
[[ $(node -v) == v22.24.0 && $(postgres --version) == *' 18.7'* ]]
[[ -x ${CHROMIUM_PATH:?explicit Chromium executable required} ]]
[[ ! -e $target/.env ]]
if env | grep -qiE '^(.*DATABASE_URL|PGHOST|PGHOSTADDR|PGSERVICE|PGDATABASE|PGPORT|PGUSER|PGPASSWORD|PGPASSFILE|SCOUT_P0_(QUEUE|AUTONOMOUS)_AUTHORITY)='; then
  echo 'Refusing inherited database targets or Scout authority' >&2
  exit 2
fi
verify() {
  [[ $(git -C "$target" rev-parse HEAD HEAD^{tree}) == "$pin"$'\n'"$tree" ]]
  [[ -z $(git -C "$target" status --porcelain --untracked-files=all) ]]
}
verify
mkdir "$out"
trap verify EXIT
git -C "$target" rev-parse HEAD HEAD^{tree} >"$out/identity"
node -v >"$out/node-version"
postgres --version >"$out/postgres-version"
"$CHROMIUM_PATH" --version >"$out/chrome-version" 2>&1
envrun() {
  env -i HOME="$HOME" PATH="$PATH" NODE_ENV=test CHROMIUM_PATH="$CHROMIUM_PATH" \
    PF_007S_TCP_ADAPTER=1 PF_007S_TARGET="$target" PF_007S_EVIDENCE="$out" \
    PF_007S_TRANSPORT_LOG="$out/transport.jsonl" \
    MAX_P005_EXPECT_PG_MAJOR=18 MAX_P005_REQUIRE_EXPECTED_PG=1 "$@"
}
status=0
run() {
  local label=$1 code=0
  shift
  printf '%q ' "$@" >"$out/$label.command"
  printf '\n' >>"$out/$label.command"
  envrun node --require "$here/tcp-postgres.cjs" --test --test-reporter=tap \
    --test-concurrency=1 "$@" >"$out/$label.tap" 2>&1 || code=$?
  printf '%s\n' "$code" >"$out/$label.exit"
  printf '%s: %s\n' "$label" "$code"
  if [[ $code != 0 ]]; then status=1; fi
}
cd "$target"
if [[ $mode == all || $mode == living ]]; then run living test/livingWorkspace*.test.js; fi
if [[ $mode == all || $mode == affected ]]; then
  run affected test/workspaceFieldModel007r.test.js test/workspaceSpatial007rBrowser.test.js \
    test/livingWorkspacePresentationBrowser.test.js test/livingWorkspaceMaxNavigation.test.js \
    test/livingWorkspaceProjection.test.js test/tenantSelectorSync.test.js
fi
if [[ $mode == all || $mode == restricted ]]; then run restricted "$here/restricted-browser.test.cjs"; fi
verify
python3 -B -O "$here/validate.py" "$out" >"$out/summary.json" || status=1
exit "$status"
