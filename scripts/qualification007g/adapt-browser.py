"""Pin a disposable copy of F's browser adapter to the clean G candidate."""
from pathlib import Path
from shutil import copytree
import subprocess
import sys

candidate, f_checkout, output = map(Path, sys.argv[1:])
def git(path, *args):
    return subprocess.check_output(['git','-C',str(path),*args],text=True).strip()

f = 'c7cb233cd488af7c77bc91b30c4aaa09b5c1330b'
r = 'f9e7f60e49af84bdca15f56e2f9cd450ebe9da48'
if git(f_checkout,'rev-parse','HEAD') != f:
    raise ValueError('wrong F')
if git(candidate,'status','--porcelain') or git(candidate,'branch','--show-current'):
    raise ValueError('expected clean detached candidate')
sha, tree = git(candidate,'rev-parse','HEAD','HEAD^{tree}').splitlines()
merge = git(candidate,'rev-list','--first-parent','--merges',f'{r}..HEAD')
if git(candidate,'show','-s','--format=%P',merge) != f'{r} {f}':
    raise ValueError('wrong reconciliation parents')
source = f_checkout/'scripts/qualification007f'
copytree(source,output,ignore=lambda _, names: {n for n in names if n=='__pycache__'})
for name in ('run.sh','assemble.py'):
    dest=output/name
    content=dest.read_text()
    for old,new in (
        ('c667f5c71a0717357b6b184f54e62ec75342eaa8',sha),
        ('00fa7f7bded41d366ab68b82a3326cd6e1127a30',tree),
    ):
        if content.count(old) != 1:
            raise ValueError(f'unexpected revision guard in {name}')
        content=content.replace(old,new)
    dest.write_text(content)
print(sha,tree)
