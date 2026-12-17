#!/usr/bin/env bash
# Run the pinned E harness with a disposable R3 fallback and this clean HEAD.
set -euo pipefail
umask 077
export GIT_NO_LAZY_FETCH=1 GIT_NO_REPLACE_OBJECTS=1
root=$(git -C "$(dirname "$0")" rev-parse --show-toplevel)
cd "$root"
candidate=$(git rev-parse --verify 'HEAD^{commit}')
tree=$(git rev-parse "$candidate^{tree}")
clean(){
  [[ "$(git rev-parse HEAD)" == "$candidate" && "$(git write-tree)" == "$tree" ]]
  [[ -z "$(git status --porcelain --untracked-files=all)" ]]
}
clean
r=2ee9686be54368ecfaa092d2be7ff68813e61282
base=d03de14b3e3d752e05cee54134e66753187f6605
x=853cc1741e7b81c2564d04ef9ce34f08c216d83a
f=5fec79c5c7a842bc9d1612a9623e9dd3c2cffb51
c1=aa1b5bbf941f3fd8b77e7757393f7a849917730f
e=b3215df3a6c36cff47366090f9f8422504552afe
six=562f6f96685a96ca69795d1c76c0af2de29f058a
merge=092abbd10bda958fb90212da3d2e68eccf0b00bc
[[ "$(git merge-base "$r" "$six")" == "$base" ]]
[[ "$(git rev-parse "$six^{tree}")" == 88e5b871f0bc567cc8ca389cefd70b5ed437450a ]]
mapfile -t delta < <(git diff --name-only "$base" "$r")
[[ ${#delta[@]} == 9 ]]
[[ "$(git diff --name-only "$six" "$merge")" == "$(printf '%s\n' "${delta[@]}")" ]]
git diff --exit-code "$r" "$merge" -- "${delta[@]}"
git diff --exit-code "$six" "$candidate" -- scripts/qualification006f
[[ "$(git show -s --format=%P "$merge")" == "$r $six" ]]
git merge-base --is-ancestor "$merge" "$candidate"
[[ "$(git show -s --format=%P "$f")" == 1bdf7a90f58d85391d47ff5752bcd66cb0a4bc66 ]]
git diff --exit-code "$r" "$candidate" -- package.json package-lock.json .github/workflows/full-regression.yml
echo "006G $candidate $tree"
lab=$(mktemp -d)
trap 'rm -rf -- "$lab"' EXIT
git init -q "$lab"
git rev-parse --path-format=absolute --git-path objects > "$lab/.git/objects/info/alternates"
git archive "$e" scripts/qualification006e | tar -x -C "$lab"
ln -s "$root/node_modules" "$lab/node_modules"
(
  cd "$lab"
  paths=(scripts/database/runtime-operations.cjs services/scoutResearchOnlyGrant.js)
  git read-tree "$r"
  git ls-tree -z "$f" -- "${paths[@]}" | git update-index -z --index-info
  ft=$(git write-tree)
  [[ "$(git diff --name-only "$r" "$ft")" == "$(printf '%s\n' "${paths[@]}")" ]]
  git diff --exit-code "$f" "$ft" -- "${paths[@]}"
  export GIT_AUTHOR_DATE='2026-12-16T00:00:00Z' GIT_COMMITTER_DATE='2026-12-16T00:00:00Z'
  fb=$(git -c user.name=Fixture -c user.email=fixture@example.test commit-tree "$ft" -p "$r" -m 'Disposable R3 fallback')
  echo "R3 fallback $fb $ft"
  # Extend the temporary scenario only. E's environment guard, delta checks,
  # scenario code, assertions, checkout verification and comparison stay intact.
  dir=scripts/qualification006e
  cp "$root/scripts/qualification006g/continuity.cjs" "$dir/"
  sed -i -e "/const prior = await snapshot('prior');/i\  const signals = require('./continuity.cjs'); await signals.install(c); await signals.check(admin, 'C');" \
         -e "/await test('return', d, null, 'check');/a\    await signals.check(admin, d);" "$dir/matrix.cjs"
  [[ $(grep -c 'await signals.check' "$dir/matrix.cjs") == 2 ]]
  driver=$dir/run.sh
  {
    sed '/^declare -A rev tree/,$d' "$driver"
    echo 'declare -A rev tree'
    for entry in R:$r X:$x F:$fb C:$candidate; do
      key=${entry%:*}
      rev=${entry#*:}
      echo "rev[$key]=$rev"
      echo "tree[$key]=$(git rev-parse "$rev^{tree}")"
    done
    # Preserve the original C0/C1 ancestry and test-only delta assertions
    # against C1. The matrix itself uses the separately verified HEAD.
    echo "c1=$c1"
    sed -n '/^c0=/p' "$driver"
    sed -n '/^export GIT_NO_LAZY_FETCH/,$p' "$driver" |
      sed '/"\$c0"/{s/\${rev\[C\]}/$c1/g;s/\${rev\[R\]}/1bdf7a90f58d85391d47ff5752bcd66cb0a4bc66/g;}'

  } > "$dir/profile.sh"
  grep -q '^cmp ' "$dir/profile.sh"
  bash "$dir/profile.sh" "$@"
)
clean
