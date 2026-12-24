"""One local workflow job under its original deadline. Requires an offline host."""
import os, subprocess as sp, sys, tempfile
from pathlib import Path
import yaml

key, = sys.argv[1:]
assert sp.check_output(['git','rev-parse','HEAD'],text=True).strip() in {
    '2740b1aec00b7711606569304e54d5501c2c8a97','d6099b0d6103ed92f232dc97f3770c7918b97ec1'}
assert not sp.check_output(['git','status','--porcelain'])
assert sp.run(['git','symbolic-ref','-q','HEAD']).returncode == 1
jobs=yaml.safe_load(Path('.github/workflows/full-regression.yml').read_text())['jobs']
if key=='amo':
    job=jobs['amo-ratchet']
    step=job['steps'][-1]
    env=job['env'] | step['env']
    cmd=step['run']
else:
    job=jobs['regression-matrix']
    row=next(r for r in job['strategy']['matrix']['include'] if r['id']==key)
    env=job['env'] | dict(line.split('=',1) for line in row.get('env','').splitlines())
    cmd=row['run'].replace('/usr/bin/google-chrome','/usr/bin/chromium')
    if key=='anchor-outbound':
        cmd=next(s['run'] for s in job['steps'] if 'Native Anchor' in s.get('name',''))+' && '+cmd
tmp=tempfile.mkdtemp(prefix='006o-job-')
runtime=dict(PATH=os.environ['PATH'],LD_LIBRARY_PATH=os.getenv('LD_LIBRARY_PATH',''),
             HOME=tmp,TMPDIR=tmp,PF_DISABLE_BACKGROUND_WORKERS='1',npm_config_offline='true',
             CHROMIUM_PATH='/usr/bin/chromium',PUPPETEER_SKIP_DOWNLOAD='true',PLAYWRIGHT_SKIP_BROWSER_DOWNLOAD='1')
print(key,cmd,flush=True)
sys.exit(sp.call(['python3',str(Path(__file__).with_name('reap.py')),'timeout',
                  str(job['timeout-minutes'])+'m','bash','-ec',cmd],env=runtime|env))
