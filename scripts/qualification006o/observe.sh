#!/usr/bin/env bash
# Optional trace-only A control. R and C must be siblings.
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd -P)
[[ $(git rev-parse HEAD) == 2740b1aec00b7711606569304e54d5501c2c8a97 ]]
[[ $(git -C ../C rev-parse HEAD) == d6099b0d6103ed92f232dc97f3770c7918b97ec1 ]]
out=$(mktemp -d)
echo "Trace $out"
mkdir "$out/home"
ln -s "$PWD/node_modules" "$out/node_modules"
git archive b3215df3a6c36cff47366090f9f8422504552afe scripts/qualification006e | tar -x -C "$out" --strip-components=2
env -i HOME="$out/home" PATH="$PATH" LD_LIBRARY_PATH="${LD_LIBRARY_PATH:-}" NODE_ENV=test PF_DISABLE_BACKGROUND_WORKERS=1 \
  NODE_OPTIONS="--require=$out/loopback.cjs" python3 "$here/reap.py" node --test-reporter=tap \
  -e 'require(process.argv[1])(process.argv[2],true);process.argv.splice(1,2);require(process.argv[1])' \
  "$here/lifecycle.cjs" "$out/trace" "$out/fixture.cjs" A
