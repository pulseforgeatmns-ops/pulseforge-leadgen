#!/usr/bin/env bash
set -euo pipefail
umask 077
here=$(cd "$(dirname "$0")" && pwd)
h=$(realpath "$1")
r=$(realpath "$2")
g=$(realpath "$3")
wrapper=$(realpath "$4")
loopback=$(realpath "$5")
out=$(realpath -m "$6")
if env | grep -qiE '^(.*DATABASE_URL|PGHOST|PGHOSTADDR|PGSERVICE|PGDATABASE|PGPORT|PGUSER|PGPASSWORD|PGPASSFILE|SCOUT_P0_(QUEUE|AUTONOMOUS)_AUTHORITY)='; then exit 2; fi
mkdir "$out"
{
  for build in "$h" "$r" "$g"; do
    git -C "$build" rev-parse HEAD HEAD^{tree}
    [[ -z $(git -C "$build" status --porcelain) && -z $(git -C "$build" branch --show-current) ]]
  done
  df -h "$out"
} >"$out/start"
[[ $(git -C "$h" rev-parse HEAD HEAD^{tree}) == $'dc2bdff90f7427b3558848d92c1a8e25204c1c6d\n57ef0cd97b0643346f52f8cedf56a4eecdb63c72' ]]
[[ $(git -C "$r" rev-parse HEAD) == f9e7f60e49af84bdca15f56e2f9cd450ebe9da48 ]]
[[ $(git -C "$g" rev-parse HEAD) == bd2095568b4159317f451ce87e923132166873e9 ]]
"$wrapper" bash -c '[[ $(node -v) == v22.24.0 && $(postgres --version) == *" 18.7"* ]]'
code=0
"$wrapper" python3 "$g/scripts/qualification007g/policy.py" "$h" "$wrapper" "$loopback" "$out/policy-h"   max global decision-shadow revenue-postgres signal-v1 studio-substral paige-social anchor-outbound amo   >"$out/policy-h.log" 2>&1 || code=$?
printf '%s\n' "$code" >"$out/policy-h.launcher.rc"
code=0
"$wrapper" python3 "$g/scripts/qualification007g/policy.py" "$r" "$wrapper" "$loopback" "$out/policy-r17" anchor-outbound   >"$out/policy-r17.log" 2>&1 || code=$?
printf '%s\n' "$code" >"$out/policy-r17.launcher.rc"
"$wrapper" python3 -B -O "$here/policy-evidence.py" "$h" "$r" "$g" "$out"
