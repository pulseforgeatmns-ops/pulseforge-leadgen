"""Reproduce G's clean managed and combined-marker fixtures on frozen H."""
from pathlib import Path
import hashlib
import json
import os
import shutil
import subprocess
import sys
import tempfile

from evidence import H, R17, TREE, Y, frozen, git, need, read_jsonl

X = '853cc1741e7b81c2564d04ef9ce34f08c216d83a'
OLD_F = '5fec79c5c7a842bc9d1612a9623e9dd3c2cffb51'
OPERATIONS = 'scripts/database/runtime-operations.cjs'
GRANT = 'services/scoutResearchOnlyGrant.js'
CASES = [
    (f'managed-{batch}-{lane}', 'C') for batch in ('one','two') for lane in ('first','second')
] + [('strict-fault','fault'), ('combined','C')]


def tree_with(target, replacements):
    with tempfile.TemporaryDirectory(prefix='007i-tree-') as t:
        root = Path(t)
        (root/'objects').mkdir()
        objects = git(target,'rev-parse','--path-format=absolute','--git-path','objects')
        env = os.environ | {'GIT_INDEX_FILE':str(root/'index'),'GIT_OBJECT_DIRECTORY':str(root/'objects'),
                            'GIT_ALTERNATE_OBJECT_DIRECTORIES':objects}

        def index(*args):
            return subprocess.check_output(['git','-C',str(target),*args],env=env,text=True).strip()

        index('read-tree',R17)
        sources = {}
        for path,rev in replacements.items():
            record = git(target,'ls-tree',rev,'--',path)
            metadata, name = record.split('\t')
            mode,kind,blob = metadata.split()
            need(kind=='blob' and path==name, 'missing fallback blob')
            index('update-index','--cacheinfo',f'{mode},{blob},{path}')
            sources[path] = {'source':rev,'mode':mode,'blob':blob}
        need(set(index('diff','--name-only','--cached',R17).splitlines()) == replacements.keys(),
             'fallback must consist of the two listed substitutions')
        return {'tree':index('write-tree'),'paths':sources}


def substitutions(target, out):
    front = {key:{'commit':rev,'tree':git(target,'rev-parse',rev+'^{tree}')}
             for key,rev in {'R':R17,'X':X,'H':H}.items()}
    for name,ops in [('original-fallback',OLD_F),('marker-compatible-fallback',H)]:
        front[name] = tree_with(target,{OPERATIONS:ops,GRANT:OLD_F})
    (out/'trees.json').write_text(json.dumps(front,indent=2)+'\n')


def adapt(archive, target, out, combined):
    source = archive / ('combined-y' if combined else 'original-y')
    kit=out/('combined-kit' if combined else 'managed-kit')
    shutil.copytree(source,kit)
    runner=kit/'run.sh'
    text=runner.read_text()
    for before, after, count in [
        ('79f37d891ed7c32f38cc23c8c6d9ab491355b624',H,2),
        ('33da6df96c296d7a09faebc2c789daad3374a3f0',TREE,1),
        ('7fb82e1e40edd69736ff9fe313cc72af48d6c88c',R17,1),
    ]:
        need(text.count(before)==count,'unexpected archive anchor '+before)
        text=text.replace(before,after)
    if combined:
        (kit/'journey.cjs').write_text("'use strict';\nmodule.exports=async()=>{};\n")
    else:
        anchor='sed -i \'$i\\  await require("./journey.cjs")(z);\' matrix.cjs'
        need(text.count(anchor)==1,'missing archived journey call')
        text=text.replace(anchor,'')
        # These matrices have only the original two-file fallback. Validate
        # the actual archive bytes before PostgreSQL is started.
        anchor='ln -s "$here"/{journey,browser}.cjs .'
        need(text.count(anchor)==1,'missing fallback check anchor')
        text=text.replace(anchor,'''diff -qr R F >"$out/fallback-diff" || [[ $? == 1 ]]
[[ $(wc -l <"$out/fallback-diff") == 2 ]]
grep -F 'scripts/database/runtime-operations.cjs' "$out/fallback-diff"
grep -F 'services/scoutResearchOnlyGrant.js' "$out/fallback-diff"
'''+anchor)
    need(text.count('../fixture.cjs C)')==1,'unexpected fixture mode anchor')
    text=text.replace('../fixture.cjs C)', '../fixture.cjs "${PF_007I_MODE:-C}")')
    anchor="grep -E '^PASS C "
    need(text.count(anchor)==1,'unexpected TAP anchor')
    text=text.replace(anchor,'cp log "$out/full.tap"\ncp trace "$out/process-trace"\n'
                      + anchor.replace('PASS C ', 'PASS (C|fault) '))
    runner.write_text(text)
    with (out/(kit.name+'.diff')).open('w') as diff:
        need(subprocess.call(['diff','-ru',str(source),str(kit)],stdout=diff)==1,'expected only disposable adapter diff')
    return runner


def verify(out):
    matches = {'matched':15,'human':1,'exact':1}
    rollback = ['living_workspace_challenge_history_exists','living_workspace_gateway_history_exists',
                'living_workspace_gateway_history_exists','living_workspace_history_exists']
    checked=0
    for label,mode in CASES:
        run=out/label
        need((out/(label+'.rc')).read_text().strip()=='0', label+' failed')
        summary=(run/'summary').read_text().splitlines()
        need({'# tests 11','# pass 11','# fail 0','# cancelled 0','# skipped 0'} <= set(summary), label+' incomplete')
        prefix=f'PASS {mode} '
        records=[json.loads(x[len(prefix):]) for x in summary if x.startswith(prefix)]
        need(len(records)==1, label+' missing or duplicated cutover receipt')
        report=records[0]
        keys=[(state,build) for state,build,_ in report['cells']]
        need(len(keys)==len(set(keys)), label+' duplicate startup cell')
        cells={(state,build):reason for state,build,reason in report['cells']}
        for phase in ('before','lock','protected'):
            for build in 'RXFC':
                expected=None
                if phase=='before' and build!='R': expected='Missing required runtime operations'
                if phase!='before' and build=='R': expected='Runtime login missing, mismatched or privileged'
                need(cells[phase,build]==expected, (label,phase,build))
                checked += label.startswith('managed-')
        if mode=='fault':
            need(report.get('interruption')=='55P03', 'missing migration 201 lock timeout, rollback and retry')
            for flaw in ('definition','owner','acl','path'):
                for build in ('F','C'):
                    need(cells[flaw,build]=='Untrusted runtime operation: pf_runtime_lock_quarantine(text)', (flaw,build))
        need(report['matched']==matches and report['rollback']==rollback, label+' protected evidence changed')
        need([m['id'] for m in report['tx'] if m['commit'] and m['applicationGrants']==0]==['196','199','200','201'],
             label+' protected migration evidence changed')
        need((run/'drain').read_text().startswith('Drained '), label+' missing teardown')
    need(checked==48,'incomplete managed cutovers')
    marker=read_jsonl(out/'combined/marker.jsonl')
    installs=[m for m in marker if m.get('installationRollback') is True and m.get('committedAfterLostAck') is True and m.get('repeat') is True]
    need(len(installs)==1,'missing marker rollback or commit inspection')
    need(sum(m.get('label')=='F' and m.get('mode')=='managed' and 'refused' in m for m in marker)==1,
         'missing original fallback refusal')
    for build,mode,num in [('J','managed',1),('C','1',2)]:
        need(sum(m.get('label')==build and m.get('mode')==mode and m.get('health')==200
                 and m.get('session') and m.get('protectedHistory') for m in marker)==num,
             f'missing marker-compatible {build} continuity')
    print('48/48 managed startup outcomes, strict operation fault control and combined-marker recovery')


def main(target, archive, out):
    frozen(target,H)
    with archive.open('rb') as source:
        need(hashlib.file_digest(source,'sha256').hexdigest()==Y,'wrong 006Y archive')
    out.mkdir()
    dest=out/'archive'
    subprocess.run(['unzip','-q',str(archive),'-d',str(dest)],check=True)
    with (out/'archive-check').open('w') as log:
        subprocess.run(['sha256sum','-c','SHA256SUMS'],cwd=dest,stdout=log,check=True)
    substitutions(target,out)
    managed,combined=[adapt(dest,target,out,marker) for marker in (False,True)]
    for label,mode in CASES:
        with (out/(label+'.log')).open('w') as log:
            code=subprocess.call(['bash',str(combined if label=='combined' else managed),
                                  str(target),str(out/label),'browser','prepared'],
                                 env=os.environ | {'PF_007I_MODE':mode},
                                 stdout=log,stderr=subprocess.STDOUT)
        (out/(label+'.rc')).write_text(f'{code}\n')
        print(label,code,flush=True)
    frozen(target,H)
    verify(out)


if __name__=='__main__':
    main(*(Path(x).resolve() for x in sys.argv[1:]))
