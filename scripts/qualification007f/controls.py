"""Check the untouched frozen 007E staged result without changing its exits."""
import json
from pathlib import Path
import sys

from validate import MARKERS, load, need

root=Path(sys.argv[1])
for check in ('process','boot','stages','verifier','browser'):
    need((root/f'{check}.rc').read_text().strip()=='0',f'frozen {check} failed')
need((root/'replay.rc').read_text().strip()=='1','unexpected historical replay exit')
for driver in ('original','combined'):
    directory=root/'replay'/f'replay-{driver}'
    need((directory.parent/f'{directory.name}.rc').read_text().strip()=='1','historical child exit')
    events=load(directory/'events.jsonl')
    terminal=[e['faults'] for e in events if 'faults' in e]
    changed=['command_deck_domain_priority','session']
    if driver=='combined':
        changed.insert(1,'discovery_profiles')
    expected=['non-session fingerprint delta: '+','.join(changed)]
    if driver=='combined':
        expected+=['not verified: '+name for name in
                   ('response hold','failed refresh','switch','solo','logout','tenant restart','draft routes')]
    need(terminal==[expected],f'unexpected historical failure {driver}')
    need(not any(set(e)&{'failed','primary','restartMissing'} for e in events),'additional historical journey error')
    if driver=='original':
        need([e['pass'] for e in events if e.get('pass') in MARKERS]==MARKERS,'original markers changed')
    else:
        need([e['regression'] for e in events if 'regression' in e]==['complete'],'supplemental driver incomplete')
    before,after=json.loads((directory/'hashes.json').read_text()).values()
    need([x for x in before if before[x]!=after[x]]==changed,'historical database fingerprint delta')
    summary=(directory/'summary').read_text().splitlines()
    need([x for x in summary if x.startswith('not ok')]==[
        'not ok 1 - PostgreSQL 18 restricted application startup, permissions and durable objective lifecycle'],
        'unexpected historical TAP failures')
    need(all(line in summary for line in ('# tests 11','# pass 10','# fail 1','# skipped 0','# cancelled 0')),
         'incomplete historical selection')
    need((directory/'drain').read_text().startswith('Drained '),'missing historical cleanup')
    print(driver, 'exit 1', [(name,before[name],after[name]) for name in changed], expected)
