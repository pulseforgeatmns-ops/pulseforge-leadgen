#!/usr/bin/env bash
# Run from a detached 006U root.
set -euo pipefail
umask 077
export GIT_NO_LAZY_FETCH=1 GIT_NO_REPLACE_OBJECTS=1 LC_ALL=C
p=6adf1a84f5c88c660b666515ece334571ed15510
release=7fb82e1e40edd69736ff9fe313cc72af48d6c88c
n=d6099b0d6103ed92f232dc97f3770c7918b97ec1
fixture=34a70ce7a9227c61eb2f3a22c8058b655f562b58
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
[[ $(git rev-parse "$p^{tree}") == 05d649dd16486c174108dd0782c51a6a8aa80bc5 ]]
[[ $(git rev-parse "$release^{tree}") == 32dc8654b6a0f16794cb487b85e51be32342ba28 ]]
diff -u <(printf '%s\n' scripts/qualification006u/{README.md,inventory.tsv,run.sh}) <(git diff --no-renames --name-only "$fixture" HEAD)
git diff --exit-code "$p" HEAD -- services/maxReliability/externalActionLedger.js
base=22050ef71181e07ec132d95827b000a706141e69
[[ $(git merge-base "$p" "$release") == "$base" ]]
mapfile -t delta < <(git diff --no-renames --name-only "$base" "$release")
[[ ${#delta[@]} == 6 ]]
git diff --exit-code "$release" HEAD -- "${delta[@]}" \
  ':!test/scoutReplenishmentReliabilityQueuePostgres.test.js'
diff -u <(printf '%s\n' "${delta[@]}" test/scoutReplenishmentReliabilitySnapshot006u.test.js | sort) <(git diff --no-renames --name-only "$p" "$fixture")
[[ $(node -p 'process.versions.node') == 22.24.0 && $(postgres --version) =~ " 18.7"($|[[:space:]]) ]]
if env | grep -iE '^(.*DATABASE_URL|PGHOST|PGHOSTADDR|PGSERVICE|PGDATABASE|PGPORT|PGUSER|PGPASSWORD|PGPASSFILE)=' >/dev/null;then exit 2;fi
out=$(mktemp -d)
echo "006U $head $tree $out"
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
    # Overlay only the corrected fixture. T must refuse exactly at planning.
    mkdir "$out/control"
    git archive "$p" | tar -x -C "$out/control"
    cp "$queue" "$out/control/$queue"
    ln -s "$PWD/node_modules" "$out/control/node_modules"
    rc=0
    (cd "$out/control" && offline node --test --test-reporter=tap --test-name-pattern='Explicit bootstrap' "$queue") >"$out/negative" 2>&1 || rc=$?
    [[ $rc == 1 ]]
    grep -F '006U mixed-release planning' "$out/negative"
    grep -F "code: 'scout_queue_intake_receipt'" "$out/negative"
    grep -F 'Object.prepareWindow' "$out/negative"
    grep -F "exerciseClosure ($out/control/$queue:$(grep -nF "const manifest=await cliRun('plan-window',next);" "$queue" | cut -d: -f1):" "$out/negative"
    grep -Fxq '# fail 2' "$out/negative"
    offline node --test --test-reporter=tap --test-concurrency=1 test/scoutReplenishmentReliability{ReviewedSnapshot,Snapshot006u}.test.js | tee "$out/snapshots"
    grep -Fxq '# pass 5' "$out/snapshots"
    [[ ! -e ../admission.json ]]
    for http in 0 1; do
      offline env PF_006J_ROUND=$http node --test --test-reporter=tap "$queue" | tee "$out/queue"
      python3 - "$http" "$out/queue" <<'END'
import sys
from collections import Counter
from pathlib import Path
import re
def paths(path):
    text=Path(path).read_text()
    stack=[]
    names=Counter()
    for line in text.splitlines():
        m=re.match(r'^( *)# Subtest: (.+)$',line)
        if m:
            depth=len(m[1])//4
            stack[depth:]=[m[2]]
        m=re.match(r'^( *)ok \d+ - (.+)$',line)
        if m:
            depth=len(m[1])//4
            if stack[depth]!=m[2]: raise ValueError(line)
            names[' / '.join(stack[:depth+1])]+=1
    for key,count in dict(tests=sum(names.values()),pass_count=sum(names.values()),skipped=0,cancelled=0,fail=0,todo=0).items():
        if f"# {key.split('_')[0]} {count}" not in text.splitlines(): raise ValueError(key)
    return names
# Count the union by complete TAP path, preserving repeated occurrences.
expected=Counter()
for line in Path('scripts/qualification006u/inventory.tsv').read_text().splitlines():
    a,b,c,d,name=line.split('\t')
    n=max(map(int,(c,d) if sys.argv[1]=='1' else (a,b)))
    if n: expected[name]=n
actual=paths(sys.argv[2])
if actual!=expected or sum(actual.values())!=36+int(sys.argv[1]):
    sys.exit(f'missing {expected-actual}, unexpected {actual-expected}')
END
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
      -e 's/^echo "006N /echo "006U /' "$out/profile"
    grep -Fq "$n~3" "$out/profile"
    sed -i 's/# pass 31/# pass 43/' "$out/profile"
    sed -i -e '/^lab=$(mktemp -d)$/a r='"$release" \
      -e 's/R9 fallback/R14 fallback/g;s/expected=25/expected=37/g;s/# pass 25/# pass 37/g' "$out/scenario"
    grep -Fxq "r=$release" "$out/scenario"
    offline bash -c 'out=$1;shift;source "$out/profile"' "$PWD/scripts/qualification006n/run.sh" "$out"
    python3 "$prior/check.py" "$out/trace" 12 ;;
  *) exit 2 ;;
esac
