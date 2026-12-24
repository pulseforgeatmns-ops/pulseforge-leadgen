"""Run each local policy lane with the frozen workflow's command and deadline."""
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory
import time
import yaml

tree, wrapper, loopback, result = (Path(x).resolve() for x in sys.argv[1:5])
jobs = yaml.safe_load((tree/'.github/workflows/full-regression.yml').read_text())['jobs']
matrix = jobs['regression-matrix']
rows = {row['id']: row for row in matrix['strategy']['matrix']['include']}
result.mkdir()
for lane in sys.argv[5:] or [*rows,'amo']:
    if lane=='amo':
        job=jobs['amo-ratchet']
        step=job['steps'][-1]
        command=step['run']
        env=job['env']|step['env']
    else:
        job=matrix
        row=rows[lane]
        command=row['run'].replace('/usr/bin/google-chrome','/usr/bin/chromium')
        env=job['env']|dict(line.split('=',1) for line in row.get('env','').splitlines())
        if lane=='anchor-outbound':
            tablet=next(s['run'] for s in job['steps'] if 'Native Anchor' in s.get('name',''))
            command=tablet+' && '+command
    env['NODE_OPTIONS']='--require='+str(loopback)+' '+env.get('NODE_OPTIONS','')
    env.update(SCOUT_P0_QUEUE_ENABLED='false',SCOUT_P0_AUTONOMOUS_ENABLED='false',
               PF_DISABLE_BACKGROUND_WORKERS='1')
    with TemporaryDirectory(prefix='007g-policy-') as work:
        env['TMPDIR']=work
        argv=[str(wrapper),*(f'{k}={v}' for k,v in env.items()),
              'python3',str(Path(__file__).resolve().parents[1]/'qualification006o/reap.py'),
              'timeout',str(job['timeout-minutes']*60),'bash','-ec',command]
        (result/f'{lane}.command').write_text(command+'\n')
        then=time.monotonic()
        with (result/f'{lane}.tap').open('w') as stream:
            code=subprocess.call(argv,cwd=tree,stdout=stream,stderr=subprocess.STDOUT)
        (result/f'{lane}.rc').write_text(f'{code}\n')
        print(lane,code,round(time.monotonic()-then,2),flush=True)
