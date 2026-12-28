# 006W authenticated Command Deck regression

Use private disposable Linux storage, Node 22.24.0, PostgreSQL 18.7, Chromium
at /usr/bin/chromium, Python 3, Git, OpenSSL, GNU sed and offline dependencies.
Only loopback test traffic is permitted. Supply no provider or database
configuration. Both checkouts must be clean and detached with the historical
objects needed by E. The 006V archive is private and is never committed.

Set U and W to the absolute checkout paths, ARCHIVE to the original 006V.zip,
and LAB to a new absolute directory outside both checkouts. Run in Bash.
Preserve failures separately. A nonzero integrated status is a finding even
when the browser contract passes.

```bash
set -eu
umask 077
mkdir "$LAB"
cd "$LAB"
echo "bc7f1c8790ee8e1fca6468f2a4e51c74097fc4a44579c569a571da2a6938c056  $ARCHIVE" | sha256sum -c -
unzip -q "$ARCHIVE" -d original
(cd original && sha256sum -c SHA256SUMS)
u=b0743c7b496527c7a99bb2526c9c758f9dde3f0c
tree=ec9c550fdf466a936f28d35933713c23f06b1dba
w=$(git -C "$W" rev-parse HEAD)
wt=$(git -C "$W" rev-parse HEAD^{tree})
git -C "$W" merge-base --is-ancestor "$u" "$w"
cp -r original/kit W-kit
sed -i "s/$u/$w/g;s/$tree/$wt/g" W-kit/run.sh
diff -u original/kit/run.sh W-kit/run.sh >identity.patch || test $? = 1
run(){
  local label=$1 rc=0
  shift
  bash "$@" >"$label.log" 2>&1 || rc=$?
  echo "$rc" | tee "$label.rc"
}
run U original/kit/run.sh "$U" "$LAB/u-results" all prepared
run E original/kit/run.sh "$U" "$LAB/bare-results" browser bare
run W W-kit/run.sh "$W" "$LAB/w-results" all prepared
for tag in U W; do
  src=original/kit
  if [[ $tag == W ]]; then src=W-kit; fi
  cp -r "$src" "$tag-extra"
  cp "$W/test/helpers/commandDeckHydration006w.cjs" "$tag-extra/browser.cjs"
  run "$tag-barrier" "$tag-extra/run.sh" "${!tag}" "$LAB/$tag-extra-results" browser prepared
done
```

The first and third runs keep the complete 006V journey and the same 140
dedicated TAP tests. Compare every nested name and multiplicity. Only the
two identity checks and the candidate archive pin differ. The bare control
omits SPEC-097 and reproduces V-02. Do not interpret its 500 as V-01.

The supplementary browser module runs separately inside E's actual populated
restricted startup. It substitutes only the external test journey. No HTTP
response is fulfilled by the harness. U waits for a produced deck response
before releasing /api/me. Its request-tenant assertion must fail with null.
W requires no deck traffic before releasing /api/me. It waits for the shell,
then releases the first response. A CDP logpoint observes the unchanged guard.
The late-script case initially fails the script request, then fetches that
same original script once after the shell event. Missing identity and failed
deck requests exercise explicit Retry. Subsequent cases verify stale completion,
single-tenant access and the login, reload and restart matrix.

Require a regression complete event in W's supplemental events.jsonl and
inspect request and render counts. This is separate from the kit's process
exit. The supplemental hook cannot satisfy the original journey's named
completion markers. The unchanged main run owns those assertions. Keep all
missing-marker, priority-write and runtime-log findings visible. Keep hashes,
screenshots and traces private. Do not publish authentication or raw SQL data.
