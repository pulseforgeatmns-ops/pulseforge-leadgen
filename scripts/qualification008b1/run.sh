#!/usr/bin/env bash
# Extract the external owner and driver into private scratch, never into the product.
set -euo pipefail
umask 077
here=$(cd "$(dirname "$0")" && pwd -P)
cd "$(git -C "$here" rev-parse --show-toplevel)"
a=cba0bb9d1cdf7c746203cc7306f77b6d3ca39456
b=613961ea666fe0e311ebf227ea84b6fc8a68ed08
[[ $(git rev-parse "$a^{tree}") == fd88095810e685d495ed9bb8be456b1ab73df333 ]]
[[ $(git rev-parse "$b^{tree}") == 6a1b29a199b3cefb5eee44c856ada8bfb0420b7e && $(git rev-parse "$b^") == "$a" ]]
pin=$(git rev-parse --verify "${2:?commit}^{commit}")
git merge-base --is-ancestor "$a" "$pin"
git diff --exit-code "$a" "$pin" -- scripts/qualification008a scripts/database migrations
tmp=$(mktemp -d)
trap 'rm -rf -- "$tmp"' EXIT
git archive "$b" scripts/qualification008b | tar -xf - -C "$tmp"
driver=$tmp/scripts/qualification008b
python3 - "$driver" "$PWD" "$pin" "$(git rev-parse "$pin^{tree}")" "$here" "$1" <<'PY'
from pathlib import Path
from shlex import quote
import sys
folder, root, pin, tree, here, mode = sys.argv[1:]
def change(s,old,new):
    if s.count(old)!=1: raise ValueError(old)
    return s.replace(old,new)
runner=Path(folder,'run.sh')
s=change(runner.read_text(),'root=$(git -C "$here" rev-parse --show-toplevel)','root='+quote(root))
s=change(s,'cba0bb9d1cdf7c746203cc7306f77b6d3ca39456',pin)
runner.write_text(change(s,'fd88095810e685d495ed9bb8be456b1ab73df333',tree))
if mode in ('controls','alternates'):
    # A separate diagnostic test shares B's authenticated setup and exact steps A–D.
    test=Path(folder,'journey.test.cjs')
    prefix,tail=test.read_text().split(" step('E');")
    prefix=change(prefix,'shots.push({name,layout});','shots.push({name,layout,visibility:await page.evaluate(measure)});')
    controls=Path(here,'controls.inc').read_text()
    if mode=='alternates':
        Path(folder,'surfaces.cjs').write_bytes(Path(here,'surfaces.cjs').read_bytes())
        controls=controls[:controls.index(' const exposed =')]+'''
 await require('./surfaces.cjs')({
   page, first, inv, pin, key, click, check, selection, receipts, detect, asked, submit, ready, frame, thread, visible, details
 });
 await snap('controls');'''+controls.split(" await snap('controls');")[1]
    test.write_text(prefix+controls)
elif mode!='journey': raise ValueError(mode)
PY
shift 2
bash "$driver/run.sh" "$@"
