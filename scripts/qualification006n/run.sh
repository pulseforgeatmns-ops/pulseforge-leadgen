#!/usr/bin/env bash
# Run the pinned E harness with a disposable R9 fallback and this clean HEAD.
set -euo pipefail
umask 077
export GIT_NO_LAZY_FETCH=1 GIT_NO_REPLACE_OBJECTS=1 LC_ALL=C
root=$(git -C "$(dirname "$0")" rev-parse --show-toplevel)
cd "$root"
candidate=$(git rev-parse --verify 'HEAD^{commit}')
tree=$(git rev-parse "$candidate^{tree}")
clean(){
  [[ "$(git rev-parse HEAD)" == "$candidate" && "$(git write-tree)" == "$tree" ]]
  [[ -z "$(git status --porcelain --untracked-files=all)" ]]
}
clean
base7=cea0f215c72360dbace1f21287f69feb57973c5d
x=853cc1741e7b81c2564d04ef9ce34f08c216d83a
f=5fec79c5c7a842bc9d1612a9623e9dd3c2cffb51
c1=aa1b5bbf941f3fd8b77e7757393f7a849917730f
e=b3215df3a6c36cff47366090f9f8422504552afe
r=2740b1aec00b7711606569304e54d5501c2c8a97
r8=3dfcaad5c611b8a48eba7af567a8e4a83eb934a8
prior=9a46458eac1dcec1a9b7e31f7d8cc7ea035b870a
merge=c060bc98b0d0578b2856219c7b9b1344177399c9
queue=test/scoutReplenishmentReliabilityQueuePostgres.test.js
[[ $(git rev-parse "$prior^{tree}") == 0ddd2563702803609cccbb804a1ea63c0964c667 ]]
[[ $(git merge-base "$prior" "$r") == "$base7" ]]
[[ $(git rev-parse "$r^") == "$r8" && $(git rev-parse "$r8^") == "$base7" ]]
[[ $(git show -s --format=%P "$merge") == "$r $prior" ]]
[[ $(git rev-parse "$merge^{tree}") == 0cc5c6706948267270465e5a780730ff7f54b523 ]]
m=a35a0b1d4ba9eebed37e029d3bda50d10b231903
[[ $(git rev-parse "$m^{tree}") == e86bfd69f1aefaa059e0801bec79c9970da8f490 ]]
[[ $(git show -s --format=%P "$m") == "$merge" ]]
mapfile -t delta < <(git diff --name-only "$base7" "$r")
[[ ${#delta[@]} == 20 ]]
[[ $(comm -12 <(git diff --name-only "$base7" "$prior" | sort) <(printf '%s\n' "${delta[@]}" | sort)) == "$queue" ]]
[[ $(git diff --name-only "$prior" "$merge") == "$(printf '%s\n' "${delta[@]}")" ]]
git diff --exit-code "$r" "$merge" -- "${delta[@]}" ":!$queue"
diff -u <(printf '%s\n' scripts/qualification006m/{README.md,run.sh} test/helpers/manager006m.cjs test/qualification006mSuccession.test.js) <(git diff --name-only --no-renames "$merge" "$m")
[[ "$(git show -s --format=%P "$f")" == 1bdf7a90f58d85391d47ff5752bcd66cb0a4bc66 ]]
git diff --exit-code "$r" "$candidate" -- package.json package-lock.json .github/workflows/full-regression.yml
[[ $(git rev-parse "$candidate~3") == "$m" && $(git rev-list --count "$m..$candidate") == 3 ]]
diff -u <(printf '%s\n' scripts/promoteUnenriched.js scripts/qualification006n/{README.md,run.sh} scripts/scoutQueueSuccessor.cjs services/scoutQueueRecovery.js test/helpers/delivery006n.cjs test/qualification006nPromotion.test.js test/scoutReplenishmentReliabilitySuccessorPostgres.test.js) <(git diff --name-only --no-renames "$m" "$candidate")
echo "006N $candidate $tree"
# Only reuse the scenario body after independently validating both trees.
driver=scripts/qualification006m/run.sh
grep -Fxq 'lab=$(mktemp -d)' "$driver"
grep -Fxq 'exit "$status"' "$driver"
(
  source <(sed -n '/^lab=$(mktemp -d)$/,$p' "$driver")
)
clean
home=$(mktemp -d)
trap 'rm -rf -- "$home"' EXIT
git show "$e:scripts/qualification006e/loopback.cjs" > "$home/loopback.cjs"
env -i PATH="$PATH" HOME="$home" LD_LIBRARY_PATH="${LD_LIBRARY_PATH:-}" \
  NODE_ENV=test PF_DISABLE_BACKGROUND_WORKERS=1 NODE_OPTIONS="--require=$home/loopback.cjs" \
  node --test --test-reporter=tap --test-concurrency=1 "$queue" test/qualification006nPromotion.test.js | tee "$home/results"
grep -Fxq '# pass 31' "$home/results"
for metric in fail skipped cancelled; do grep -Fxq "# $metric 0" "$home/results"; done
clean
