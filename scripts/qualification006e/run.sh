#!/usr/bin/env bash
set -euo pipefail
umask 077
here=$(cd "$(dirname "$0")" && pwd -P)
repo=$(git -C "$here" rev-parse --show-toplevel)
if (( $# )) || env | grep -iE '^(.*DATABASE_URL|PGHOST|PGHOSTADDR|PGSERVICE|PGDATABASE|PGPORT|PGUSER|PGPASSWORD|PGPASSFILE)=' >/dev/null; then
  echo 'No arguments or inherited database settings are accepted.' >&2
  exit 2
fi
[[ "$(node -p 'process.versions.node.split(".")[0]')" == 22 ]]
[[ "$(postgres --version)" =~ " 18.7"($|[[:space:]]) ]]
for cmd in initdb pg_ctl openssl; do command -v "$cmd" >/dev/null; done
test -d "$repo/node_modules/pg" || { echo 'Run npm ci --ignore-scripts first.' >&2; exit 2; }

declare -A rev tree
rev[R]=1bdf7a90f58d85391d47ff5752bcd66cb0a4bc66
rev[X]=853cc1741e7b81c2564d04ef9ce34f08c216d83a
rev[F]=5fec79c5c7a842bc9d1612a9623e9dd3c2cffb51
rev[C]=aa1b5bbf941f3fd8b77e7757393f7a849917730f
c0=66fda8750a65372aa4d2ffa7956ab8b2c16697ed
tree[R]=b88b3370922b7c730255263d4a8de6700ca8364a
tree[X]=61a01263db3b016453a3feab2c24f77ed5904ab6
tree[F]=334ddc856ec0bed5a9ca78785fac19876479fbcf
tree[C]=037168c60b207de8fb243582a51c80691cf12292
export GIT_NO_LAZY_FETCH=1 GIT_NO_REPLACE_OBJECTS=1
source_git(){ git -C "$repo" "$@"; }
parents(){ source_git show -s --format=%P "$1"; }
[[ $(parents "${rev[F]}") == "${rev[R]}" ]]
[[ $(parents "$c0") == "${rev[R]} ${rev[X]}" ]]
[[ $(parents "${rev[C]}") == "$c0" ]]
[[ $(source_git diff --name-only "${rev[R]}" "${rev[F]}") == $'scripts/database/runtime-operations.cjs\nservices/scoutResearchOnlyGrant.js' ]]
source_git diff --exit-code "${rev[X]}" "${rev[F]}" -- scripts/database/runtime-operations.cjs services/scoutResearchOnlyGrant.js
[[ $(source_git diff --name-only "$c0" "${rev[C]}") == test/runtimeMaxCalQueuePreparation005g.test.js ]]
objects=$(source_git rev-parse --path-format=absolute --git-path objects)
tmp=$(mktemp -d)
trap 'rm -rf -- "$tmp"' EXIT
check_tree(){
  [[ $(git -C "$1" rev-parse HEAD) == "${rev[$1]}" ]]
  [[ $(git -C "$1" rev-parse 'HEAD^{tree}') == "${tree[$1]}" ]]
  [[ -z $(git -C "$1" status --porcelain --untracked-files=all) ]]
}
for pass in 1 2; do
  mkdir "$tmp/$pass"
  cd "$tmp/$pass"
  mkdir home
  cp "$here"/*.cjs "$here/audit.sql" .
  ln -s "$repo/node_modules" node_modules
  for d in R X F C; do
    git init -q "$d"
    echo "$objects" > "$d/.git/objects/info/alternates"
    git -C "$d" checkout --quiet --detach "${rev[$d]}"
    check_tree "$d"
    echo "round $pass $d ${tree[$d]}"
  done
  run_case(){
    local d=$1 name=$2
    shift 2
    (cd "$d" && env -i PATH="$PATH" HOME="$PWD/../home" LD_LIBRARY_PATH="${LD_LIBRARY_PATH:-}" \
      NODE_ENV=test PF_DISABLE_BACKGROUND_WORKERS=1 NODE_OPTIONS="--require=\"$PWD/../loopback.cjs\"" \
      node --test-reporter=tap "$@") > "$name.log" 2>&1 || {
        grep -E 'not ok|error:|Error:|code:| at .*\.cjs:' "$name.log" | tail -15 >&2 || true
        exit 1
      }
    local expected=1
    if [[ $1 == ../fixture.cjs ]]; then expected=11; fi
    grep -qx "# pass $expected" "$name.log"
    for count in fail skipped cancelled; do grep -qx "# $count 0" "$name.log"; done
    echo "PASS $name" | tee -a results
    if [[ $name == C || $name == fault ]]; then
      grep "^PASS $name {" "$name.log" | tee -a results
    fi
  }
  for mode in A B B199 missing C fault; do run_case R "$mode" ../fixture.cjs "$mode"; done
  for d in F C X; do run_case "$d" "caller-$d" ../caller.cjs; done
  for d in R X F C; do run_case "$d" "hunter-$d" ../hunter.cjs; done
  for d in R X F C; do check_tree "$d"; echo "verified $d ${tree[$d]}"; done
done
cmp "$tmp/1/results" "$tmp/2/results"
echo 'PASS two matching isolated rounds'
