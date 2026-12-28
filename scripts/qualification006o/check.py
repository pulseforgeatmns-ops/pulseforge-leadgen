import json,sys
from pathlib import Path
rows=[json.loads(s) for s in Path(sys.argv[1]).read_text().splitlines()]
clusters=[r for r in rows if r[2]=='cluster']
assert len(clusters)==int(sys.argv[2])
for pid,_,_,postmaster in clusters:
    events=[r[2:] for r in rows if r[0]==pid]
    assert [e for e in events if e[0]=='pg_ctl stop']==[['pg_ctl stop','pg_ctl',[],[]]]
    assert len([e for e in events if e[0]=='stopped' and e[1:3]==[0,0]])==1
    assert not Path('/proc',str(postmaster)).exists()
    assert sorted(e[1] for e in events if e[0]=='client')==sorted(e[1] for e in events if e[0]=='end')
    print('Drained',pid,'pools',sum(e[0]=='pool' for e in events),'clients',sum(e[0]=='client' for e in events))
