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
[[ $(git show -s --format=%P "$candidate") == "$merge" ]]
mapfile -t delta < <(git diff --name-only "$base7" "$r")
[[ ${#delta[@]} == 20 ]]
[[ $(comm -12 <(git diff --name-only "$base7" "$prior" | sort) <(printf '%s\n' "${delta[@]}" | sort)) == "$queue" ]]
[[ $(git diff --name-only "$prior" "$merge") == "$(printf '%s\n' "${delta[@]}")" ]]
git diff --exit-code "$r" "$merge" -- "${delta[@]}" ":!$queue"
diff -u <(printf '%s\n' scripts/qualification006m/{README.md,run.sh} test/helpers/manager006m.cjs test/qualification006mSuccession.test.js) <(git diff --name-only --no-renames "$merge" "$candidate")
[[ "$(git show -s --format=%P "$f")" == 1bdf7a90f58d85391d47ff5752bcd66cb0a4bc66 ]]
git diff --exit-code "$r" "$candidate" -- package.json package-lock.json .github/workflows/full-regression.yml
echo "006M $candidate $tree"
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
  fb=$(git -c user.name=Fixture -c user.email=fixture@example.test commit-tree "$ft" -p "$r" -m 'Disposable R9 fallback')
  echo "R9 fallback $fb $ft"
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
  sed -i '/local expected=1/a\    if [[ $1 == ../scout-http.cjs ]]; then expected=25; elif [[ $1 == test/qualification006jPostgres.test.js ]]; then expected=2; fi' "$dir/profile.sh"
  sed -i 's/NODE_ENV=test PF_DISABLE_BACKGROUND_WORKERS=1/NODE_ENV=test PF_006K_ROUND="${PF_006K_ROUND:-0}" PF_DISABLE_BACKGROUND_WORKERS=1/' "$dir/profile.sh"
  grep -q '^cmp ' "$dir/profile.sh"
  # Independent shared-CRM database in each round. The same durable claim
  # must survive three fresh service processes using the checked-out builds.
  cat > "$dir/shared.sh" <<'SH'
  # Private, round-local synthetic receipt. Never a Git artifact.
  PF_006K_ROUND=1 run_case C callback test/qualification006kPostgres.test.js
  grep -Fx '# PASS authenticated callback C-F-C' callback.log | tee -a results
  run_case C reverse test/qualification006kRacePostgres.test.js
  # Record a failing ordered promotion independently of the populated matrix.
  # Never synthesize the receipt or mark a failed Scout run successful.
  if ! (run_case C scout-http ../scout-http.cjs) ||
     ! grep -qx '# pass 25' scout-http.log ||
     ! grep -qx '# fail 0' scout-http.log ||
     ! grep -qx '# skipped 0' scout-http.log ||
     ! grep -qx '# cancelled 0' scout-http.log; then
    echo 'FAIL Scout queue' >&2
    touch "$here/scout.failed"
  fi
  test -s admission.json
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
# Keep release defects visible without short-circuiting either populated round.
status=0
if [[ -f "$lab/scripts/qualification006e/scout.failed" ]]; then status=1; fi
env -i PATH="$PATH" HOME="$lab" LD_LIBRARY_PATH="${LD_LIBRARY_PATH:-}" \
  NODE_ENV=test PF_DISABLE_BACKGROUND_WORKERS=1 \
  NODE_OPTIONS="--require=$lab/scripts/qualification006e/loopback.cjs" \
  node --test --test-reporter=tap --test-concurrency=1 \
  test/anchorDailyOutboundBrevoWebhook{,Postgres}.test.js test/qualification006kContracts.test.js test/qualification006l*.test.js \
  test/scoutResearchApprovalPostgres.test.js test/scoutReplenishmentReliabilitySuccessorPostgres.test.js \
  test/qualification006mSuccession.test.js || status=$?
for cap in day pair; do
  env -i PATH="$PATH" HOME="$lab" LD_LIBRARY_PATH="${LD_LIBRARY_PATH:-}" \
    NODE_ENV=test PF_DISABLE_BACKGROUND_WORKERS=1 PF_006M_CAP="$cap" \
    NODE_OPTIONS="--require=$lab/scripts/qualification006e/loopback.cjs" \
    node --test --test-reporter=tap test/qualification006mSuccession.test.js || status=$?
done
env -i PATH="$PATH" HOME="$lab" LD_LIBRARY_PATH="${LD_LIBRARY_PATH:-}" \
  NODE_ENV=test PF_DISABLE_BACKGROUND_WORKERS=1 PF_006M_DETACHED=1 \
  NODE_OPTIONS="--require=$lab/scripts/qualification006e/loopback.cjs" \
  node --test --test-reporter=tap test/qualification006mSuccession.test.js || status=$?
clean
exit "$status"
