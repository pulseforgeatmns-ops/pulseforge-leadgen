#!/usr/bin/env bash
# Run the pinned E harness with a disposable R6 fallback and this clean HEAD.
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
r=b3389f8196b42eb1ed9811f949578c4ac9837d2a
base=03c4cba6b3fcf1570bdadac6dcac4802b99406be
x=853cc1741e7b81c2564d04ef9ce34f08c216d83a
f=5fec79c5c7a842bc9d1612a9623e9dd3c2cffb51
c1=aa1b5bbf941f3fd8b77e7757393f7a849917730f
e=b3215df3a6c36cff47366090f9f8422504552afe
six=7a08b874ecc4745c7beb077a21e6b2729c2c6de7
merge=57b58aa69c6f1a64c80786bd72e5349c61b0e179
[[ "$(git merge-base "$r" "$six")" == "$base" ]]
[[ "$(git rev-parse "$six^{tree}")" == 0df9508b9a501763dce3f9c61eac4840b030dd84 ]]
[[ "$(git rev-parse "$merge^{tree}")" == 9487eb7a3fb8f79410fe7932af8927c9aea40201 ]]
queue=test/scoutReplenishmentReliabilityQueuePostgres.test.js
mapfile -t delta < <(git diff --name-only "$base" "$r")
[[ ${#delta[@]} == 23 ]]
[[ "$(git diff --name-only "$six" "$merge")" == "$(printf '%s\n' "${delta[@]}")" ]]
[[ "$(comm -12 <(git diff --name-only "$base" "$six" | LC_ALL=C sort) <(printf '%s\n' "${delta[@]}" | LC_ALL=C sort))" == "$queue" ]]
for file in "${delta[@]}"; do
  [[ "$file" == "$queue" ]] || git diff --exit-code "$r" "$candidate" -- "$file"
done
git diff --exit-code "$merge" "$candidate" -- . ':!scripts/qualification006j' ':!test/helpers/admission006j.cjs' ':!test/helpers/exact006j.cjs' ':!test/qualification006gPostgres.test.js' ':!test/qualification006iPostgres.test.js' ':!test/qualification006jPostgres.test.js' ":!$queue"
[[ "$(git show -s --format=%P "$merge")" == "$r $six" ]]
git merge-base --is-ancestor "$merge" "$candidate"
[[ "$(git show -s --format=%P "$f")" == 1bdf7a90f58d85391d47ff5752bcd66cb0a4bc66 ]]
git diff --exit-code "$r" "$candidate" -- package.json package-lock.json .github/workflows/full-regression.yml
echo "006J $candidate $tree"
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
  fb=$(git -c user.name=Fixture -c user.email=fixture@example.test commit-tree "$ft" -p "$r" -m 'Disposable R6 fallback')
  echo "R6 fallback $fb $ft"
  # Extend the temporary scenario only. E's environment guard, delta checks,
  # scenario code, assertions, checkout verification and comparison stay intact.
  dir=scripts/qualification006e
  cp "$root/scripts/qualification006g/continuity.cjs" "$dir/"
  sed -i -e "/const prior = await snapshot('prior');/i\  const signals = require('./continuity.cjs'); await signals.install(c); await signals.check(admin, 'C');" \
         -e "/await test('return', d, null, 'check');/a\    await signals.check(admin, d);" "$dir/matrix.cjs"
  [[ $(grep -c 'await signals.check' "$dir/matrix.cjs") == 2 ]]
  cat > "$dir/scout-http.cjs" <<'JS'
process.env.PF_006J_ROUND = '1';
require(process.cwd() + '/test/scoutReplenishmentReliabilityQueuePostgres.test.js');
JS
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
  sed -i '/local expected=1/a\    if [[ $1 == ../scout-http.cjs ]]; then expected=24; elif [[ $1 == test/qualification006jPostgres.test.js ]]; then expected=2; fi' "$dir/profile.sh"
  grep -q '^cmp ' "$dir/profile.sh"
  # Independent shared-CRM database in each round. The same durable claim
  # must survive three fresh service processes using the checked-out builds.
  cat > "$dir/shared.sh" <<'SH'
  # Private, round-local synthetic receipt. Never a Git artifact.
  run_case C scout-http ../scout-http.cjs
  run_case C capacity test/qualification006jPostgres.test.js
  (cd C && env -i PATH="$PATH" HOME="$PWD/../home" LD_LIBRARY_PATH="${LD_LIBRARY_PATH:-}" \
    NODE_ENV=test PF_DISABLE_BACKGROUND_WORKERS=1 PF_006I_ROUND=1 PF_006J_ROUND=1 \
    NODE_OPTIONS="--require=\"$PWD/../loopback.cjs\"" \
    node --test --test-reporter=tap test/qualification006iPostgres.test.js) > emmett.log 2>&1 || {
      grep -E 'not ok|error:|code:' emmett.log >&2
      exit 1
    }
  grep -qx '# pass 8' emmett.log
  for metric in fail skipped cancelled; do grep -qx "# $metric 0" emmett.log; done
  grep -Fx '# PASS exact C-F-C consumed once' emmett.log | tee -a results
  grep -Fx '# PASS Emmett C-F-C one dispatch' emmett.log | tee -a results
SH
  sed -i '/^  for mode in A B B199/i\  source "$here/shared.sh"' "$dir/profile.sh"
  grep -Fxq '  source "$here/shared.sh"' "$dir/profile.sh"
  bash "$dir/profile.sh" "$@"
)
clean
