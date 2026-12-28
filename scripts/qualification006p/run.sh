#!/usr/bin/env bash
# Execute from the detached 006P root, with a sibling N for paired trials.
set -euo pipefail
umask 077
export GIT_NO_LAZY_FETCH=1 GIT_NO_REPLACE_OBJECTS=1 LC_ALL=C
n=d6099b0d6103ed92f232dc97f3770c7918b97ec1
o=d1a7b85bff35e17acc8e1c27b91d6e82454b8b66
p=$(git rev-parse HEAD)
tree=$(git rev-parse HEAD^{tree})
here=$PWD/scripts/qualification006p
prior=$PWD/scripts/qualification006o
clean(){
  [[ $(git rev-parse HEAD) == "$p" && $(git write-tree) == "$tree" ]]
  [[ -z $(git status --porcelain --untracked-files=all) ]]
  ! git symbolic-ref -q HEAD || return 1
}
clean
trap clean EXIT
[[ "$(git show -s --format=%P "$p")" == 30777f51533d3cc75d2a9ee39b6d5d23656a2c68 ]]
[[ $(git rev-parse HEAD~3) == "$o" && $(git rev-parse "$o^") == "$n" ]]
[[ $(git rev-parse "$o^{tree}") == 07549e89f17a7ec5a8adcf5a1f629d903f989b30 ]]
[[ $(git rev-parse "$n^{tree}") == f13aa56c70794c56a0daf6723989789b991561b6 ]]
git merge-base --is-ancestor 2740b1aec00b7711606569304e54d5501c2c8a97 "$n"
diff -u <(printf '%s\n' scripts/qualification006p/{README.md,run.sh,trace.py} services/maxReliability/externalActionLedger.js test/maxClaimCollision006pPostgres.test.js) <(git diff --no-renames --name-only "$o" HEAD)
[[ $(node -p 'process.versions.node.split(".")[0]') == 22 && $(postgres --version) =~ " 18.7"($|[[:space:]]) ]]
if env | grep -iE '^(.*DATABASE_URL|PGHOST|PGHOSTADDR|PGSERVICE|PGDATABASE|PGPORT|PGUSER|PGPASSWORD|PGPASSFILE)=' >/dev/null;then exit 2;fi
out=$(mktemp -d)
echo "006P $p $tree $out"
mkdir "$out/home" "$out/tmp"
git show b3215df3a6c36cff47366090f9f8422504552afe:scripts/qualification006e/loopback.cjs >"$out/loopback.cjs"
offline(){
  env -i PATH="$PATH" LD_LIBRARY_PATH="${LD_LIBRARY_PATH:-}" HOME="$out/home" TMPDIR="$out/tmp" NODE_ENV=test PF_DISABLE_BACKGROUND_WORKERS=1 NODE_OPTIONS="--require=$out/loopback.cjs" python3 "$prior/reap.py" "$@"
}
case "$1" in
  focused)
    offline node --test --test-reporter=tap --test-concurrency=1 test/{maxClaimCollision006pPostgres,maxReliabilityOutboundAdapterPostgres,maxDurableExecutionOwnershipPostgres,maxReliabilityCorePostgres}.test.js ;;
  trials)
    [[ $(git -C ../N rev-parse HEAD) == "$n" && -z $(git -C ../N status --porcelain) ]]
    ! git -C ../N symbolic-ref -q HEAD || exit 1
    failed=0
    for i in {1..10}; do
      for target in N P; do
        dir=$PWD
        if [[ $target == N ]];then dir=../N;fi
        raw=0;check=0
        log="$out/$target.$i"
        (cd "$dir" && offline node "$prior/max.cjs") >"$log" 2>&1 || raw=$?
        python3 "$here/trace.py" "$log" || check=$?
        echo "trial $i $target observer=$raw trace=$check"
        if (( raw || check ));then failed=1;fi
      done
    done
    [[ $(git -C ../N rev-parse HEAD) == "$n" && -z $(git -C ../N status --porcelain) ]]
    exit "$failed" ;;
  cutover)
    python3 "$prior/adapt.py" "$out"
    # Apply N's two ancestry/delta checks to N only. Its actual candidate
    # checkout remains this verified HEAD throughout the E/M scenarios.
    sed -i -e '/candidate~3\|--no-renames "\$m"/s/\$candidate/'"$n"'/g' \
      -e 's/^echo "006N /echo "006P /' "$out/profile"
    grep -Fq "$n~3" "$out/profile"
    offline bash -c 'out=$1;shift;source "$out/profile"' "$PWD/scripts/qualification006n/run.sh" "$out"
    python3 "$prior/check.py" "$out/trace" 12 ;;
  faults)
    # Borrow just O's fault-case body, keeping its path and failure checks.
    here=$prior
    source <(sed -n '/^  faults)/,/done ;;/p' "$prior/run.sh" | sed '1d;s/done ;;/done/')
    test -s "$out/failure.trace" ;;
  *) exit 2 ;;
esac
