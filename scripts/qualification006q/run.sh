#!/usr/bin/env bash
# From a private lab containing clean N, P, pre sibling worktrees.
set -euo pipefail
umask 077
export GIT_NO_LAZY_FETCH=1 GIT_NO_REPLACE_OBJECTS=1 LC_ALL=C
here=$(cd "$(dirname "$0")" && pwd -P)
n=d6099b0d6103ed92f232dc97f3770c7918b97ec1
p=a6015b7bd7ee5ea1021d5a0e185ced867e356025
o=d1a7b85bff35e17acc8e1c27b91d6e82454b8b66
r=2740b1aec00b7711606569304e54d5501c2c8a97
pre=1496cff2d12357a29124b260787f65f71b4a9041
check(){
  for d in N P pre;do
    case $d in N) ref=$n;; P) ref=$p;; pre) ref=$pre;; esac
    [[ $(git -C "$d" rev-parse HEAD) == "$ref" && -z $(git -C "$d" status --porcelain --untracked-files=all) ]] || return 1
    if git -C "$d" symbolic-ref -q HEAD;then return 1;fi
    git -C "$d" show -s --format='%H %T %P'
  done
  [[ $(git -C P rev-parse HEAD^{tree}) == 25db9c8a70c07b8fbfdefc71a6916455231303c4 ]]
  [[ $(git -C P rev-parse HEAD~2) == "$pre" && $(git -C P rev-parse HEAD~3) == "$o" && $(git -C P rev-parse HEAD~4) == "$n" ]]
  git -C P merge-base --is-ancestor "$r" "$n"
  git -C P diff --exit-code "$n" "$o" -- . ':!scripts/qualification006o'
  diff -u <(printf '%s\n' scripts/qualification006p/{README.md,run.sh,trace.py} services/maxReliability/externalActionLedger.js test/maxClaimCollision006pPostgres.test.js) <(git -C P diff --no-renames --name-only "$o" "$p")
}
if [[ ${1:-} == review ]];then
  sha256sum --quiet -c "$2/SHA256SUMS"
  [[ $(cat "$2/pre.exit") == 1 && $(cat "$2/P.exit") == 0 && $(cat "$2/focused.exit") == 0 ]]
  grep -Fxq "# pass 67" "$2/focused.log"
  grep -Fxq "# pass 9" "$2/P.log"
  for log in P focused; do
    for metric in fail skipped cancelled todo; do grep -Fxq "# $metric 0" "$2/$log.log"; done
  done
  grep -Fxq "    not ok 1 - injected identical winner in progress" "$2/pre.log"
  python3 -BO "$here/test_validator.py"
  python3 -BO "$here/validator.py" "$2/trials.log" "$(cat "$2/trials.exit")"
  exit
fi
[[ $# == 1 && $1 == capture ]]
[[ $(node -p 'process.versions.node.split(".")[0]') == 22 && $(postgres --version) =~ " 18.7"($|[[:space:]]) ]]
if env | grep -iE '^(.*DATABASE_URL|PGHOST|PGHOSTADDR|PGSERVICE|PGDATABASE|PGPORT|PGUSER|PGPASSWORD|PGPASSFILE)=' >/dev/null; then exit 2;fi
check
trap check EXIT
mkdir evidence
git -C P diff --no-renames --name-status "$r" "$p" > evidence/inventory.tsv
for d in pre P;do
  rc=0
  (cd "$d";env -i PATH="$PATH" LD_LIBRARY_PATH="${LD_LIBRARY_PATH:-}" NODE_ENV=test PF_DISABLE_BACKGROUND_WORKERS=1 python3 ../P/scripts/qualification006o/reap.py node --test --test-reporter=tap test/maxClaimCollision006pPostgres.test.js) >"evidence/$d.log" 2>&1 || rc=$?
  echo "$rc" >"evidence/$d.exit"
done
for job in focused trials;do
  rc=0
  (cd P;bash scripts/qualification006p/run.sh "$job") >"evidence/$job.log" 2>&1 || rc=$?
  echo "$rc" >"evidence/$job.exit"
done
dir=$(awk 'NR==1{print $4}' evidence/trials.log)
sha256sum "$dir"/{N,P}.{1..10} evidence/*.log evidence/*.exit > evidence/SHA256SUMS
[[ $(cat evidence/pre.exit) == 1 && $(cat evidence/P.exit) == 0 && $(cat evidence/focused.exit) == 0 ]]
exit "$rc"
