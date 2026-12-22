"""Check that G's portable adapter changes exactly F's two identity guards."""
from pathlib import Path
import subprocess
import sys

target, source, adapter = map(Path, sys.argv[1:])
identity = subprocess.check_output(
    ['git', '-C', str(target), 'rev-parse', 'HEAD', 'HEAD^{tree}'], text=True).splitlines()
old = ['c667f5c71a0717357b6b184f54e62ec75342eaa8', '00fa7f7bded41d366ab68b82a3326cd6e1127a30']
files = {p.name for p in source.iterdir() if p.is_file()}
assert files == {p.name for p in adapter.iterdir() if p.is_file()}
for name in files:
    original = (source/name).read_bytes()
    expected = original
    if name in {'run.sh', 'assemble.py'}:
        for before, after in zip(old, identity):
            assert expected.count(before.encode()) == 1
            expected = expected.replace(before.encode(), after.encode())
    assert (adapter/name).read_bytes() == expected, name
print('Only the candidate SHA and tree differ in run.sh and assemble.py')
