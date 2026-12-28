#!/usr/bin/env bash
# Run the pinned E harness with a disposable R7 fallback and this clean HEAD.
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
r=cea0f215c72360dbace1f21287f69feb57973c5d
base=b3389f8196b42eb1ed9811f949578c4ac9837d2a
x=853cc1741e7b81c2564d04ef9ce34f08c216d83a
f=5fec79c5c7a842bc9d1612a9623e9dd3c2cffb51
c1=aa1b5bbf941f3fd8b77e7757393f7a849917730f
e=b3215df3a6c36cff47366090f9f8422504552afe
prior=280a150765e1df25ec4fb9890d0fcfd2bab06fb1
merge=38efcaa4e80d4347d9b0d4ad033d16c55e0a0d42
[[ "$(git merge-base "$r" "$prior")" == "$base" ]]
[[ "$(git rev-parse "$prior^{tree}")" == fe3c4916e6aa9516cede500cbb76ec30522e67a3 ]]
[[ "$(git rev-parse "$merge^{tree}")" == 32b0e23fcc3eaf1eafa16667b22f38812413bb82 ]]
mapfile -t delta < <(git diff --name-only "$base" "$r")
[[ ${#delta[@]} == 7 ]]
[[ "$(git diff --name-only "$prior" "$merge")" == "$(printf '%s\n' "${delta[@]}")" ]]
[[ -z "$(comm -12 <(git diff --name-only "$base" "$prior" | sort) <(printf '%s\n' "${delta[@]}" | sort))" ]]
k=bd541e9294a2e37a8b42b61b39359666582d2db4
[[ "$(git rev-parse "$k^{tree}")" == 4e29d0c184925dd0b29e850b08f3377863892553 ]]
[[ "$(git show -s --format=%P "$k")" == "$merge" ]]
git merge-base --is-ancestor "$k" "$candidate"
git diff --exit-code "$r" "$k" -- "${delta[@]}"
allowed=(
  scripts/qualification006l/README.md
  scripts/qualification006l/run.sh
  scripts/reconcileEmmettBrevo.cjs
  test/qualification006lRecipient.test.js
  test/qualification006lRecovery.test.js
  test/qualification006lTimestamp.test.js
  utils/brevoEvents.js
)
diff -u <(printf '%s\n' "${allowed[@]}") <(git diff --no-renames --name-only "$k" "$candidate")
[[ "$(git rev-list --count "$k..$candidate")" == 4 ]]
[[ "$(git rev-parse "$candidate~4")" == "$k" ]]
git diff --exit-code "$merge" "$k" -- . ':!scripts/qualification006k/run.sh' ':!scripts/qualification006k/README.md' ':!test/helpers/brevo006k.cjs' ':!test/qualification006kPostgres.test.js' ':!test/qualification006kRacePostgres.test.js' ':!test/qualification006kContracts.test.js'
[[ "$(git show -s --format=%P "$merge")" == "$r $prior" ]]
git merge-base --is-ancestor "$merge" "$candidate"
[[ "$(git show -s --format=%P "$f")" == 1bdf7a90f58d85391d47ff5752bcd66cb0a4bc66 ]]
git diff --exit-code "$r" "$candidate" -- package.json package-lock.json .github/workflows/full-regression.yml
echo "006L $candidate $tree"
# Run the pinned cutover body verbatim, including both rounds, exact
# temporary fallback and strict Brevo assertions. Only the preamble differs.
driver=scripts/qualification006k/run.sh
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
  NODE_ENV=test PF_DISABLE_BACKGROUND_WORKERS=1 \
  NODE_OPTIONS="--require=$home/loopback.cjs" \
  node --test --test-reporter=tap --test-concurrency=1 test/qualification006l*.test.js
clean
