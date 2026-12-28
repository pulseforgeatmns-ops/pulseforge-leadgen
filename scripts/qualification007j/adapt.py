"""Prepare disposable I runners with only J identity and ancestry guards."""
from pathlib import Path
import shutil
import subprocess
import sys
h='dc2bdff90f7427b3558848d92c1a8e25204c1c6d'
ht='57ef0cd97b0643346f52f8cedf56a4eecdb63c72'
target,source,dest=map(Path,sys.argv[1:])
def git(*args):
 return subprocess.check_output(['git','-C',str(target),*args],text=True).strip()
revision,tree=git('rev-parse','HEAD','HEAD^{tree}').splitlines()
if git('status','--porcelain') or git('branch','--show-current'):
 raise ValueError('clean detached target required')
if git('rev-parse',h+'^{tree}')!=ht or git('rev-list','--count','bd2095568..'+h)!='5':
 raise ValueError('original H lineage')
subprocess.run(['git','-C',str(target),'merge-base','--is-ancestor',h,revision],check=True)
shutil.copytree(source,dest)
for path in dest.iterdir():
 if not path.is_file():continue
 text=path.read_text()
 if path.name=='run-local.sh':
  text=text.replace('rev-list --count bd2095568..HEAD','rev-list --count bd2095568..'+h)
  text=text.replace('diff --name-only bd2095568 HEAD','diff --name-only bd2095568 '+h)
 text=text.replace(h,revision).replace(ht,tree)
 # The two historical lineage checks must retain original H.
 if path.name=='run-local.sh':
  text=text.replace('rev-list --count bd2095568..'+revision,'rev-list --count bd2095568..'+h)
  text=text.replace('diff --name-only bd2095568 '+revision,'diff --name-only bd2095568 '+h)
 path.write_text(text)
with dest.with_suffix('.diff').open('w') as stream:
 subprocess.run(['diff','-ru',str(source),str(dest)],stdout=stream)
print(revision,tree)
