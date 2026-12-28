#!/usr/bin/env bash
# Run from a detached 006R root.
set -euo pipefail
umask 077
export GIT_NO_LAZY_FETCH=1 GIT_NO_REPLACE_OBJECTS=1 LC_ALL=C
p=a6015b7bd7ee5ea1021d5a0e185ced867e356025
release=cfec3b46e245adc14063f7f9625372a842d560df
n=d6099b0d6103ed92f232dc97f3770c7918b97ec1
fixture=e56274ccdeb5d6d8f32f0ccf10f98dc2213014a8
prior=$PWD/scripts/qualification006o
head=$(git rev-parse HEAD)
tree=$(git rev-parse HEAD^{tree})
clean(){
  [[ $(git rev-parse HEAD) == "$head" && $(git write-tree) == "$tree" ]]
  [[ -z $(git status --porcelain --untracked-files=all) ]]
  ! git symbolic-ref -q HEAD || return 1
}
clean
trap clean EXIT
[[ $(git show -s --format=%P HEAD) == "$fixture" ]]
[[ $(git show -s --format=%P HEAD~2) == "$release $p" ]]
[[ $(git rev-parse "$p^{tree}") == 25db9c8a70c07b8fbfdefc71a6916455231303c4 ]]
[[ $(git rev-parse "$release^{tree}") == 15cbccb1211442e8b54633f59bb40aff0429a6db ]]
diff -u <(printf '%s\n' scripts/qualification006r/{README.md,run.sh}) <(git diff --no-renames --name-only "$fixture" HEAD)
git diff --exit-code "$p" HEAD -- services/maxReliability/externalActionLedger.js
git diff --exit-code "$release" HEAD -- scripts/anchorScoutScorecard.js services/scoutQueueRecoveryPolicy.js test/scoutReplenishmentReliabilityContactRoles.test.js utils/contactRoleMatching.js
[[ $(node -p 'process.versions.node.split(".")[0]') == 22 && $(postgres --version) =~ " 18.7"($|[[:space:]]) ]]
if env | grep -iE '^(.*DATABASE_URL|PGHOST|PGHOSTADDR|PGSERVICE|PGDATABASE|PGPORT|PGUSER|PGPASSWORD|PGPASSFILE)=' >/dev/null;then exit 2;fi
out=$(mktemp -d)
echo "006R $head $tree $out"
mkdir "$out/home" "$out/tmp"
git show b3215df3a6c36cff47366090f9f8422504552afe:scripts/qualification006e/loopback.cjs >"$out/loopback.cjs"
offline(){
  env -i PATH="$PATH" LD_LIBRARY_PATH="${LD_LIBRARY_PATH:-}" HOME="$out/home" TMPDIR="$out/tmp" NODE_ENV=test PF_DISABLE_BACKGROUND_WORKERS=1 NODE_OPTIONS="--require=$out/loopback.cjs" python3 "$prior/reap.py" "$@"
}
case "$1" in
  focused)
    offline node --test --test-reporter=tap --test-concurrency=1 test/{maxClaimCollision006pPostgres,maxReliabilityOutboundAdapterPostgres,maxDurableExecutionOwnershipPostgres,maxReliabilityCorePostgres}.test.js ;;
  scout)
    queue=test/scoutReplenishmentReliabilityQueuePostgres.test.js
    for http in 0 1; do
      offline env PF_006J_ROUND=$http node --test --test-reporter=tap "$queue" | tee "$out/queue"
      python3 - "$release" "$p" "$queue" "$http" "$out/queue" <<'PY'
import re, subprocess, sys
r,p,path,http,log=sys.argv[1:]
def names(ref):
    source=subprocess.check_output(['git','show',ref+':'+path],text=True)
    return set(re.findall(r"\btest\('([^']+)'",source))
expected=names(r)|names(p)
if http=='0':
    expected.remove('006J single operator HTTP admission')
tap=open(log).read()
passed=re.findall(r'^ *ok [0-9]+ - (.+)$',tap,re.M)
if len(expected)!=28+int(http) or len(passed)!=len(expected) or set(passed)!=expected:
    sys.exit(f'inventory mismatch {len(passed)} {expected.symmetric_difference(passed)}')
PY
    done
    offline node --test --test-reporter=tap --test-concurrency=1 test/{scoutReplenishmentReliabilityContactRoles,qualification006nPromotion}.test.js | tee "$out/contacts"
    grep -Fxq '# pass 11' "$out/contacts" ;;
  recovery)
    python3 "$prior/coverage.py"
    offline node --test --test-reporter=tap --test-concurrency=1 test/runtime*005*.test.js | tee "$out/recovery"
    grep -Fxq '# pass 70' "$out/recovery" ;;
  cutover)
    python3 "$prior/adapt.py" "$out"
    # N's original inventory applies to N. Switch release only inside the
    # disposable scenario after the historical guards have run.
    sed -i -e '/candidate~3\|--no-renames "\$m"/s/\$candidate/'"$n"'/g' \
      -e 's/^echo "006N /echo "006R /' "$out/profile"
    grep -Fq "$n~3" "$out/profile"
    sed -i 's/# pass 31/# pass 35/' "$out/profile"
    sed -i -e '/^lab=$(mktemp -d)$/a r='"$release" \
      -e 's/R9 fallback/R10 fallback/g;s/expected=25/expected=29/g;s/# pass 25/# pass 29/g' "$out/scenario"
    grep -Fxq "r=$release" "$out/scenario"
    offline bash -c 'out=$1;shift;source "$out/profile"' "$PWD/scripts/qualification006n/run.sh" "$out"
    python3 "$prior/check.py" "$out/trace" 12 ;;
  *) exit 2 ;;
esac
