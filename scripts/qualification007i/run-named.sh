#!/usr/bin/env bash
set -euo pipefail
umask 077
here=$(cd "$(dirname "$0")" && pwd)
h=$(realpath "$1")
g=$(realpath "$2")
f=$(realpath "$3")
archive=$(realpath "$4")
out=$(realpath -m "$5")
[[ $(git -C "$h" rev-parse HEAD HEAD^{tree}) == $'dc2bdff90f7427b3558848d92c1a8e25204c1c6d\n57ef0cd97b0643346f52f8cedf56a4eecdb63c72' ]]
[[ -z $(git -C "$g" branch --show-current) && -z $(git -C "$f" branch --show-current) ]]
[[ -z $(git -C "$g" status --porcelain) && -z $(git -C "$f" status --porcelain) ]]
echo "76b40405babc610b24e658412ac25c291ec02493b05323e254fbf0e01f9b2de3  $archive" | sha256sum -c -
mkdir "$out"
unzip -q "$archive" -d "$out/archive"
(cd "$out/archive" && sha256sum -c SHA256SUMS) >"$out/archive-check"
cmp "$out/archive/combined-y/browser.cjs" "$h/test/helpers/commandDeckHydration006w.cjs"
python3 -B "$g/scripts/qualification007g/adapt-browser.py" "$h" "$f" "$out/adapter"
python3 -B "$h/scripts/qualification007h/check-adapter.py" "$h" "$f/scripts/qualification007f" "$out/adapter"
diff -ru "$f/scripts/qualification007f" "$out/adapter" >"$out/identity.diff" || [[ $? == 1 ]]
python3 -c 'import json,secrets; print(json.dumps({x:secrets.token_hex(16) for x in ("one","two")}))' >"$out/invocations.json"
status=0
for id in one two; do
  target="$out/$id"
  mkdir "$target"
  token=$(python3 -c 'import json,sys; print(json.load(open(sys.argv[1]))[sys.argv[2]])' "$out/invocations.json" "$id")
  for driver in original supplemental; do
    kit="$target/$driver-kit"
    python3 -B "$here/assemble-named.py" "$out/archive" "$out/adapter" "$kit" "$id" "$token" "$driver"
    diff -u "$kit/f-journey.cjs" "$kit/journey.cjs" >"$target/$driver-journey.diff" || [[ $? == 1 ]]
    if [[ $driver == original ]]; then
      diff -u "$out/archive/original-y/browser.cjs" "$kit/browser.cjs" >"$target/original-driver.diff" || [[ $? == 1 ]]
    fi
    rc=0
    PF_007F_ID="$id" PF_007F_DRIVER="$driver" bash "$kit/run.sh" "$h" "$target/$driver" browser prepared       >"$target/$driver.log" 2>&1 || rc=$?
    printf '%s\n' "$rc" >"$target/$driver.rc"
    if ((rc)); then status=1; fi
  done
  python3 -B -O "$out/adapter/validate.py" "$target" "$id" >"$target/validation.log" 2>&1 || status=1
done
python3 -B -O "$here/named-evidence.py" "$out" >"$out/pair.log" 2>&1 || status=1
exit "$status"
