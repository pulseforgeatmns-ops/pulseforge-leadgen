"""Run the CLI against separate deliberately invalid copies of valid evidence."""
import json
from pathlib import Path
import shutil
import subprocess
import sys
from tempfile import TemporaryDirectory

from validate import load, need, verify

source=Path(sys.argv[1]).resolve()
run=sys.argv[2]
driver='supplemental'
verify(source,run,'original')
verify(source,run,driver)
validator=Path(__file__).with_name('validate.py')


def selected(rows, kind, label=None):
    return next(row for row in rows if row['kind']==kind and (label is None or row.get('stage')==label))


def change_evidence(rows, label):
    if label=='missing':
        rows[:]=[x for x in rows if x.get('entry',{}).get('regression')!='complete']
    elif label=='duplicate':
        row=next(x for x in rows if x.get('entry',{}).get('name')=='login-1180')
        rows.insert(rows.index(row)+1,row)
    elif label=='cross-run':
        rows[-1]['run']='foreign-run'
    elif label=='wrong-tenant':
        next(x for x in rows if x.get('entry',{}).get('name')=='login-1180')['entry']['ids']=['1:prospect:wrong']
    elif label=='seed':
        for row in rows:
            if row['kind']=='snapshot' and row['state']['discovery']:
                row['state']['discovery'][0]['name']='altered'
    elif label=='priority-history':
        for row in rows:
            if row['kind']!='snapshot':
                continue
            for priority in row['state']['priority']:
                if (priority['tenant_id'],priority['domain_id'])==('10','acquisition'):
                    priority['previous_state']='normal'
    elif label=='hidden-rewrite':
        selected(rows,'snapshot','finished')['state']['tables'][0]['physical']='altered'
        selected(rows,'snapshot','final-projection')['state']['tables'][0]['physical']='altered'
    elif label=='sequence':
        for phase in ('finished','final-projection'):
            x=selected(rows,'snapshot',phase)['state']['sequences'][0]
            x['is_called']=not x['is_called']
    return rows


for fault,expected in {
    'missing':'supplemental completion', 'duplicate':'display identity/order',
    'cross-run':'cross-run', 'wrong-tenant':'tenant mismatch', 'seed':'SPEC-024 seed mismatch',
    'priority-history':'false priority history', 'hidden-rewrite':'physical rewrite',
    'sequence':'sequence drift', 'truncated':'truncated trace',
    'child':'failed runner child','cleanup':'failed teardown',
}.items():
    with TemporaryDirectory(prefix='007f-evidence-') as tmp:
        target=Path(tmp)
        for name in ('original',driver):
            (target/name).mkdir()
            shutil.copyfile(source/f'{name}.rc',target/f'{name}.rc')
            for artifact in ('summary','drain','witness.jsonl','queries.jsonl','events.jsonl','seeds.json'):
                shutil.copyfile(source/name/artifact,target/name/artifact)
        if fault=='child':
            (target/f'{driver}.rc').write_text('1\n')
        elif fault=='cleanup':
            (target/driver/'drain').write_text('cleanup failed\n')
        elif fault=='truncated':
            file=target/driver/'queries.jsonl'
            file.write_text('\n'.join(file.read_text().splitlines()[:-1])+'\n')
        else:
            file=target/driver/'witness.jsonl'
            file.write_text(''.join(json.dumps(x)+'\n' for x in change_evidence(load(file),fault)))
        result=subprocess.run([sys.executable,'-O',str(validator),str(target),run],
                              text=True,capture_output=True)
        need(result.returncode!=0 and expected in result.stderr,
             f'{fault} did not fail at the intended validation boundary: {result.stderr}')
        print(fault,result.returncode,expected)
