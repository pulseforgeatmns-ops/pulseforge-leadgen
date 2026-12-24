#!/usr/bin/env bash
set -euo pipefail
umask 077
here=$(cd "$(dirname "$0")" && pwd)
target=$(realpath "$1")
archive=$(realpath "$2")
output=$(realpath -m "$3")
id=${4:?Supply a unique invocation identifier}
[[ $id =~ ^[a-zA-Z0-9-]+$ ]]
[[ $(git -C "$target" rev-parse HEAD HEAD^{tree}) == $'c667f5c71a0717357b6b184f54e62ec75342eaa8\n00fa7f7bded41d366ab68b82a3326cd6e1127a30' ]]
[[ -z $(git -C "$target" branch --show-current) && -z $(git -C "$target" status --porcelain) ]]
[[ $(node -v) == v22.24.0 && $(postgres --version) == *" 18.7"* ]]
if env | grep -qiE '^(.*DATABASE_URL|PGHOST|PGHOSTADDR|PGSERVICE|PGDATABASE|PGPORT|PGUSER|PGPASSWORD|PGPASSFILE)='; then exit 2; fi
echo "76b40405babc610b24e658412ac25c291ec02493b05323e254fbf0e01f9b2de3  $archive" | sha256sum -c -
mkdir "$output"
unzip -q "$archive" -d "$output/original-archive"
(cd "$output/original-archive" && sha256sum -c SHA256SUMS) >"$output/archive-check"
cmp "$output/original-archive/combined-y/browser.cjs" "$target/test/helpers/commandDeckHydration006w.cjs"
status=0
for driver in original supplemental; do
  python3 "$here/assemble.py" "$output/original-archive" "$output/$driver-kit" "$here" "$driver"
  rc=0
  PF_007F_ID="$id" PF_007F_DRIVER="$driver" bash "$output/$driver-kit/run.sh" \
    "$target" "$output/$driver" browser prepared >"$output/$driver.log" 2>&1 || rc=$?
  echo "$rc" >"$output/$driver.rc"
  if ((rc)); then status=1; fi
done
python3 "$here/validate.py" "$output" "$id" >"$output/validation.log" 2>&1 || status=1
exit "$status"
