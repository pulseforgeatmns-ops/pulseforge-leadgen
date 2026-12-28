"""Offline validation of the corrected product using the external 008B driver and unchanged 008A profile.
Private inputs stay outside the checkout. Summaries contain synthetic data only.
"""
import collections
import hashlib
import json
import re
import sys
import subprocess
from pathlib import Path

a = 'cba0bb9d1cdf7c746203cc7306f77b6d3ca39456'
b = '613961ea666fe0e311ebf227ea84b6fc8a68ed08'
def git(*args):
    return subprocess.check_output(['git','-C',str(Path(__file__).resolve().parent),*args])

base, profile, output = map(Path, sys.argv[1:])
output.mkdir(parents=True, exist_ok=False)
def read(p):
    return json.loads(p.read_text())

def save(filename, data):
    (output/filename).write_text(json.dumps(data, indent=2, ensure_ascii=False)+'\n')

def require(valid, item):
    if not valid:
        raise ValueError(str(item))

reg = read(profile/'summary.json')
original = json.loads(git('show',a+':scripts/qualification008a/evidence/results.json'))
pin = git('log','-1','--format=%H %T',reg['identity'].split()[0]).decode().strip()
git('merge-base','--is-ancestor',a,pin.split()[0])
environment=(base/'environment').read_text().splitlines()
for filename in ['journey.test.cjs','business.cjs']:
    digest=hashlib.sha256(git('show',b+':scripts/qualification008b/'+filename)).hexdigest()
    require(any(row.startswith(digest+' ') and row.endswith('/'+filename) for row in environment),filename)
captures = [
    '01-field','02-brief','03-max','04-objective','05-prospect','06-company','07-pins',
    '08-grounded','09-compare','10-focus','11-reveal','12-follow','13-spatial','13b-manual-focus',
    '14-lock','15-locked-reveal','16-added','17-updated','18-updated-field','19-unavailable',
    '20-unavailable-max','21-recovered','22-recovered-max','22b-content','23-lending','24-lending-brief',
    '25-lending-max','26-return','27-return-brief','28-restart','29-reauth'
]
require(reg['identity'] == pin == (base/'before').read_text().strip(), 'frozen product')
require(reg['results'] == original['results'], 'named 008A inventory mismatch')
require(len(reg['results']) == 22 and sum(v['passed'] for v in reg['results'].values()) == 353, '008A case totals')
save('regression.json',dict(identity=pin,results=reg['results']))
lanes = [f'{r}-{w}' for r in (1,2) for w in (1440,1180,900)]
independent = set()
summary = []
failed = False
for lane in lanes:
    src = base/lane
    data = read(src/'operator.json')
    raw = int((base/(lane+'.exit')).read_text())
    log = (base/(lane+'.log')).read_text()
    require(data['lane']==lane and data['phases'][-1]['phase']=='cleanup', lane+' did not finish')
    require(pin == (base/(lane+'.after')).read_text().strip(),lane+' checkout drift')
    require(not (base/(lane+'.residual')).read_text(),lane+' residual')
    starts = read(src/'starts.json')
    checks = read(src/'checks.json')
    cleanup = read(src/'cleanup.json')
    require(len(starts)==2 and starts[0]['pid'] != starts[1]['pid'], lane+' restart')
    require(all(s['ready'] and len(s['phases'])==7 and all(p[1]=='succeeded' for p in s['phases']) for s in starts),lane+' startup')
    require(len(cleanup['stops'])==2 and data['browserExited'] and cleanup['ownerClosed'] and cleanup['runtimeClosed']
            and cleanup['clusterRemoved'] and cleanup['lockReleased'] and not cleanup['postmasterActive'] and not cleanup['errors'],lane+' cleanup')
    require(len(checks)==4 and all(c['check']['transports']==0 and len(c['denials'])==10 and
            set(c['denials'].values())=={'42501'} for c in checks),lane+' restricted')
    independent.add(data['ownerReceipt'])
    pictures = {p.stem:hashlib.sha256(p.read_bytes()).hexdigest() for p in sorted(src.glob('*.jpg'))}
    diagnostic = not data['afterReveal']['front']
    expected = captures[:16] + (['15b-unlocked'] if diagnostic else []) + captures[16:]
    require(list(pictures)==[s['name'] for s in data['shots']]==expected,lane+' pictures')
    for key in ['afterTab','afterUnlock','unlockedExposure']:
        require((key in data)==diagnostic,lane+' inconsistent unlock control')
    reference=json.loads(git('show',b+':scripts/qualification008b/evidence/'+lane+'.json'))
    # The diagnostic consists solely of tab, unlock, tab, relock after the fifth navigation.
    actions=reference['actions'][:]
    if not diagnostic:
        i=actions.index('.panel-tabs button:nth-child(2) Enter')
        require(actions[i:i+4]==['.panel-tabs button:nth-child(2) Enter','#cdWorkspaceLock']*2,'control sequence')
        del actions[i:i+4]
    require(actions==data['actions'] and [v['question'] for v in data['answers']]==
            [v['question'] for v in reference['answers']],lane+' journey drift')
    require(len(data['late'])==2 and [x['http'] for x in data['late']]==[200,503],lane+' delayed delivery')
    require(len(data['models'])>=10 and len(data['contexts'])==2,lane+' fixture')
    snapshots = read(src/'fingerprints.json')
    require(len(snapshots)==len(data['writes']) and all(not any(x['outbound'].values()) for x in snapshots),lane+' DML')
    by_target = collections.Counter()
    for item in data['writes']:
        for key,n in item['effects'].items():
            by_target[' '.join(key.split()[-2:])] += n
    inv = [q for q in data['answers'] if q.get('events')]
    require(len(inv)==5,lane+' receipt missing')
    issues = [i['name'] for i in data['issues']]
    require((raw==0)==(not issues),lane+' exit inconsistent')
    failed |= raw!=0
    if not raw:
        require(all(passed for _,passed in data['proof']) and not diagnostic and not data['sql']['ddl'],lane+' incomplete')
        require(all(len(v['events'])==1 and v['visible'] and v['completion'] for v in inv),lane+' receipt counts')
        require([v['events'][0].get('panelId') for v in inv]==[None,'details',None,None,'details'],lane+' panel constraint')
        for g in [data['manual']]+[v['geometry'] for v in inv if v['mode']!='spatial']:
            require(g['area']['height']>0 and g['body']['front'] and g['title']['front'],lane+' concealed')
        for target in ['panel-body','H3']:
            sample=next(item for item in data['exposure'] if item['target']==target)
            require(sample['front']>sample['samples']/2>0,lane+' exposure')
        locked,coordinated=[v for v in data['states'] if v['name'] in ['locked','coordinated']]
        require(locked['locked'] and coordinated['locked'] and locked['layout']==coordinated['layout']
                and locked['panels']==coordinated['panels'],lane+' changed geometry or pins')
    counts = {k:int(v) for k,v in re.findall(r'^# (tests|pass|fail|skipped|cancelled|todo) (\d+)$',log,re.M)}
    require(counts['tests']==1 and counts['skipped']==counts['cancelled']==counts['todo']==0,lane+' TAP')
    require(counts['pass']==int(raw==0) and counts['fail']==int(raw!=0),lane+' TAP outcome')
    for s in starts:
        del s['pid']
    record = dict(lane=lane,exit=raw,tap=counts,issues=issues,phases=data['phases'],actions=len(data['actions']),
                  navigation=[dict(question=q['question'],mode=q['mode'],target=q['events'][0]['targetId'],
                                   completion=q['completion'],front=q['panelFront']) for q in inv],
                  sql=data['sql'],effects=by_target,denied=40,cleanup=cleanup)
    summary.append(record)
    save(lane+'.json',dict(**data,starts=starts,checks=checks,cleanup=cleanup,fingerprints=snapshots,screenshots=pictures))
require(len(independent)==6,'repeated preparation receipt')
save('matrix.json',summary)
print(pin,len(independent),'independent fixtures',sum(v['denied'] for v in summary),'denials')
for s in summary:
    print(s['lane'],s['exit'],s['issues'])
sys.exit(int(failed))
