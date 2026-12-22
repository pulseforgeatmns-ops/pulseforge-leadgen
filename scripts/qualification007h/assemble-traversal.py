"""Use the verified F assembly for a separate driver against real Express."""
from pathlib import Path
import subprocess
import sys

archive, kit, adapter = map(Path, sys.argv[1:4])
subprocess.run(['python3', str(adapter/'assemble.py'), str(archive), str(kit),
                str(adapter), 'original'], check=True)

path = kit/'journey.cjs'
source = path.read_text()


def replace(before, after):
    global source
    if source.count(before) != 1:
        raise ValueError(before)
    source = source.replace(before, after)


replace("restart,records,checkpoint,password:config.SESSION_SECRET",
        "restart,records,checkpoint,password:config.SESSION_SECRET,read,owner,capture:witness.capture")
replace(" await witness.cold();", """ config.SCOUT_P0_QUEUE_ENABLED='false';
 config.SCOUT_P0_AUTONOMOUS_ENABLED='false';
 delete config.SCOUT_P0_QUEUE_AUTHORITY;
 delete config.SCOUT_P0_AUTONOMOUS_AUTHORITY;
 await witness.cold();""")
if len(sys.argv) == 5 and sys.argv[4] == 'extended':
    replace(' await witness.cold();', " await require('./seed.cjs')(owner);\n await witness.cold();")
    replace('  witness.observe(page);', '')
    path = kit/'run.sh'
    runner = path.read_text()
    anchor = 'cp "$here"/{owner,trace,witness,queries}.cjs .'
    if runner.count(anchor) != 1:
        raise ValueError(anchor)
    runner = runner.replace(anchor, anchor.replace('queries', 'queries,seed'))
    guard = 'python3 C/scripts/qualification006o/check.py'
    if runner.count(guard) != 1:
        raise ValueError(guard)
    path.write_text(runner.replace(guard, 'cp log "$out/attempt.tap"\ncp trace "$out/process-trace"\n' + guard))
    (kit/'seed.cjs').write_bytes(Path(__file__).with_name('seed.cjs').read_bytes())
(kit/'journey.cjs').write_text(source)
driver = 'traversal-red.cjs' if sys.argv[4] == 'red' else 'traversal.cjs'
(kit/'browser.cjs').write_bytes(Path(__file__).with_name(driver).read_bytes())
