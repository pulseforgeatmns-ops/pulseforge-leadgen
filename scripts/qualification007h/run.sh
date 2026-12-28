#!/usr/bin/env bash
set -euo pipefail
umask 077
here=$(cd "$(dirname "$0")" && pwd)
candidate=$(realpath "$1")
g=$(realpath "$2")
f=$(realpath "$3")
archive=$(realpath "$4")
out=$(realpath -m "$5")
lane=${6:-all}
case "$lane" in all|red|traversal|regression|archived) ;; *) exit 2;; esac

g_sha=bd2095568b4159317f451ce87e923132166873e9
g_tree=e40d632ced079aea059115eda9ec9c572ea49966
f_sha=c7cb233cd488af7c77bc91b30c4aaa09b5c1330b
verify() {
  local target=$1 sha=$2
  [[ $(git -C "$target" rev-parse HEAD) == "$sha" ]]
  [[ -z $(git -C "$target" branch --show-current) && -z $(git -C "$target" status --porcelain) ]]
}
sha=$(git -C "$candidate" rev-parse HEAD)
tree=$(git -C "$candidate" rev-parse 'HEAD^{tree}')
verify "$g" "$g_sha"
verify "$f" "$f_sha"
verify "$candidate" "$sha"
[[ $(git -C "$g" rev-parse 'HEAD^{tree}') == "$g_tree" ]]
git -C "$candidate" merge-base --is-ancestor "$g_sha" "$sha"
if env | grep -qiE '^(.*DATABASE_URL|PGHOST|PGHOSTADDR|PGSERVICE|PGDATABASE|PGPORT|PGUSER|PGPASSWORD|PGPASSFILE|SCOUT_P0_(QUEUE|AUTONOMOUS)_AUTHORITY)='; then exit 2; fi
[[ $(node -v) == v22.24.0 && $(postgres --version) == *" 18.7"* ]]
echo "76b40405babc610b24e658412ac25c291ec02493b05323e254fbf0e01f9b2de3  $archive" | sha256sum -c -
mkdir "$out"
trap 'verify "$candidate" "$sha"; verify "$f" "$f_sha"; verify "$g" "$g_sha"; [[ $(git -C "$candidate" rev-parse "HEAD^{tree}") == "$tree" ]]' EXIT
printf '%s\n' "$sha" "$tree" >"$out/identity"
unzip -q "$archive" -d "$out/archive"
(cd "$out/archive" && sha256sum -c SHA256SUMS) >"$out/archive-check"
status=0
attempt() {
  local label=$1 rc=0
  shift
  "$@" >"$out/$label.log" 2>&1 || rc=$?
  printf '%s\n' "$rc" >"$out/$label.rc"
  if (( rc )); then status=1; fi
}
adapt() {
  local target=$1 adapter=$2
  python3 "$g/scripts/qualification007g/adapt-browser.py" "$target" "$f" "$adapter"
  local rc=0
  diff -ru "$f/scripts/qualification007f" "$adapter" >"$adapter.diff" || rc=$?
  [[ $rc == 1 ]]
  python3 "$here/check-adapter.py" "$target" "$f/scripts/qualification007f" "$adapter"
}

if [[ $lane == red ]]; then
  adapt "$g" "$out/adapter"
  python3 "$here/assemble-traversal.py" "$out/archive" "$out/kit" "$out/adapter" red
  attempt red env PF_007F_ID=red PF_007F_DRIVER=original bash "$out/kit/run.sh" "$g" "$out/control" browser prepared
  [[ $(cat "$out/red.rc") == 1 ]]
  grep -F 'company traversal must resolve the existing prospect reference' "$out/red.log"
  grep -F 'Related record unavailable in this workspace view' "$out/control/events.jsonl"
  exit 0
fi
adapt "$candidate" "$out/adapter"
if [[ $lane == all || $lane == traversal ]]; then
  python3 "$here/assemble-traversal.py" "$out/archive" "$out/traversal-kit" "$out/adapter" extended
  for round in one two; do
    attempt "traversal-$round" env PF_007F_ID="traversal-$round" PF_007F_DRIVER=original bash \
      "$out/traversal-kit/run.sh" "$candidate" "$out/visit-$round" browser prepared
  done
  attempt traversal-pair python3 "$here/verify-traversal.py" "$out"
fi
if [[ $lane == all || $lane == regression || $lane == archived ]]; then
  for round in one two; do
    if [[ $lane == archived ]]; then
      attempt "legacy-$round" bash "$out/adapter/run.sh" "$candidate" "$archive" "$out/driver-$round" "$round"
    else
      attempt "legacy-$round" bash "$here/run-legacy.sh" "$out/adapter" "$candidate" "$out/archive" "$out/driver-$round" "$round"
    fi
  done
  attempt legacy-pair python3 -B "$out/adapter/pair.py" "$out/driver-one" "$out/driver-two"
fi
if [[ $lane == all || $lane == regression ]]; then
  git -C "$candidate" show b3215df3a6c36cff47366090f9f8422504552afe:scripts/qualification006e/loopback.cjs > "$out/loopback.cjs"
  tests() (
    cd "$1"
    shift
    env PF_DISABLE_BACKGROUND_WORKERS=1 SCOUT_P0_QUEUE_ENABLED=false SCOUT_P0_AUTONOMOUS_ENABLED=false \
      NODE_ENV=test NODE_OPTIONS="--preserve-symlinks --require=$out/loopback.cjs" \
      python3 scripts/qualification006o/reap.py node --test --test-reporter=tap --test-concurrency=1 "$@"
  )
  for round in first second; do
    mapfile -t living < <(cd "$candidate" && printf '%s\n' test/livingWorkspace*.test.js)
    attempt "living-$round" tests "$candidate" "${living[@]}"
  done
  attempt readiness tests "$candidate" scripts/qualification007d/readiness.test.cjs
  attempt company-contract tests "$candidate" scripts/qualification007h/projection.test.cjs
  affected=(test/livingCommandDeck.test.js test/commandDeckOperatorBrief.test.js
    test/commandDeckPrerequisites006x.test.js test/identityTenantSelection.test.js
    test/tenantSelectorSync.test.js test/tenantWorkspace.test.js test/browser/identityTenantSelectionBrowser.test.js
    test/aoNavigation.test.js test/livingWorkspaceMaxNavigation.test.js
    test/livingWorkspaceProjection.test.js test/livingWorkspacePresentationBrowser.test.js)
  attempt affected-g tests "$g" "${affected[@]}"
  attempt affected-h tests "$candidate" "${affected[@]}"
  attempt inventories python3 "$here/compare.py" "$out"
fi
exit "$status"
