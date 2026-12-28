#!/usr/bin/env bash
set -euo pipefail
umask 077
here=$(cd "$(dirname "$0")" && pwd -P)
export GIT_NO_LAZY_FETCH=1 GIT_NO_REPLACE_OBJECTS=1
n=d6099b0d6103ed92f232dc97f3770c7918b97ec1
r=2740b1aec00b7711606569304e54d5501c2c8a97
m=a35a0b1d4ba9eebed37e029d3bda50d10b231903
[[ $# == 1 && $(node -p 'process.versions.node.split(".")[0]') == 22 ]]
[[ $(postgres --version) =~ " 18.7"($|[[:space:]]) ]]
if env | grep -iE '^(.*DATABASE_URL|PGHOST|PGHOSTADDR|PGSERVICE|PGDATABASE|PGPORT|PGUSER|PGPASSWORD|PGPASSFILE)=' >/dev/null;then exit 2;fi
pin=$(git rev-parse HEAD)
verify(){
  ! git symbolic-ref -q HEAD || return 1
  [[ $(git rev-parse HEAD) == "$pin" && -z $(git status --porcelain --untracked-files=all) ]]
  [[ $pin == "$n" || $pin == "$r" ]]
  [[ $(git rev-parse "$n^{tree}") == f13aa56c70794c56a0daf6723989789b991561b6 && $(git rev-parse "$n~3") == "$m" ]]
  git merge-base --is-ancestor "$r" "$m"
  git diff --exit-code "$r" "$n" -- test/maxReliabilityOutboundAdapterPostgres.test.js packages/max/workspace/OutboundExecutionAdapter.js services/maxReliability/{externalActionLedger,guardedDispatch}.js migrations/2026-11-25-max-p0-003-reliability-core.sql
}
verify
out=$(mktemp -d)
echo "Evidence $out $pin"
mkdir "$out/home" "$out/tmp"
export TMPDIR="$out/tmp"
offline(){
  env -i PATH="$PATH" LD_LIBRARY_PATH="${LD_LIBRARY_PATH:-}" HOME="$out/home" TMPDIR="$TMPDIR" NODE_ENV=test PF_DISABLE_BACKGROUND_WORKERS=1 python3 "$here/reap.py" "$@"
}
case "$1" in
  max) offline node "$here/max.cjs" ;;
  control) [[ "$pin" == "$n" ]]; offline bash scripts/qualification006n/run.sh ;;
  cutover)
    [[ "$pin" == "$n" ]]
    python3 "$here/adapt.py" "$out"
    offline bash -c 'out=$1; shift; source "$out/profile"' "$PWD/scripts/qualification006n/run.sh" "$out"
    python3 "$here/check.py" "$out/trace" 12 ;;
  faults)
    for mode in normal delayed interrupted failure;do
      status=0
      offline node "$here/faults.cjs" "$mode" "$out/$mode.trace" >"$out/$mode.log" 2>&1 || status=$?
      cat "$out/$mode.log"
      case "$mode" in
        interrupted|failure) [[ $status == 1 ]]; grep -Fx 'interrupted setup' "$out/$mode.log" ;;
        *) [[ $status == 0 ]] ;;
      esac
      if [[ $mode == failure ]];then grep -Fx 'controlled cleanup failure' "$out/$mode.log";fi
      python3 "$here/check.py" "$out/$mode.trace" 1
    done ;;
  *) exit 2 ;;
esac
verify
