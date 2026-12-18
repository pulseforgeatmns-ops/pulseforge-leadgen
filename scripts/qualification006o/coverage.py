"""Run from 006N. Check the existing phase matrix against the 005X blobs."""
import subprocess as sp
from pathlib import Path
x='853cc1741e7b81c2564d04ef9ce34f08c216d83a'
def blob(path):
    return sp.check_output(['git','show',x+':'+path])
table=blob('packages/living-workspace/RuntimeAuthorityClosure005w.md').decode().split('## Owner recovery by original phase')[1].split('\n## ')[0]
pairs=[(r.split('|')[1].strip(' `'),r.split('|')[4].strip(' `')) for r in table.splitlines() if r.startswith('| `')]
assert len(pairs)==len(set(p for p,f in pairs))==57
assert len(set(f for p,f in pairs))==21
for phase,name in pairs:
    path=Path('test')/name
    assert path.match('runtime*005*.test.js') and path.read_bytes()==blob(str(path))
    print(phase,name)
