"""Assemble only disposable adapters; preserve both archived browser drivers."""
from pathlib import Path
import shutil
import sys

source, dest, tools, driver = sys.argv[1:]
src, dst, helper = map(Path, (source, dest, tools))
shutil.copytree(src / 'combined-y', dst)


def replace(text, before, after):
    if text.count(before) != 1:
        raise ValueError('Unexpected archived assembly anchor: ' + before)
    return text.replace(before, after)


runner = (dst / 'run.sh').read_text()
for before, after in (
    ('79f37d891ed7c32f38cc23c8c6d9ab491355b624', 'c667f5c71a0717357b6b184f54e62ec75342eaa8'),
    ('33da6df96c296d7a09faebc2c789daad3374a3f0', '00fa7f7bded41d366ab68b82a3326cd6e1127a30'),
):
    if runner.count(before) < 1:
        raise ValueError(before)
    runner = runner.replace(before, after)
runner = replace(runner, 'cp "$here"/{owner,trace}.cjs .',
                 'cp "$here"/{owner,trace,witness,queries}.cjs .')
runner = replace(runner, 'if ((rc));then grep -A10', 'cp log "$out/full.tap"\nif ((rc));then grep -A10')
runner = replace(runner, 'cp "$here"/{owner,trace,witness,queries}.cjs .',
                 'cp "$here"/{owner,trace,witness,queries}.cjs .; printf "%s\\n%s\\n" "$PF_007F_ID" "$PF_007F_DRIVER" > binding')

(dst / 'run.sh').write_text(runner)
origin = src / 'original-y/browser.cjs'
if driver == 'original':
    shutil.copyfile(origin, dst / 'browser.cjs')
journey = (dst / 'journey.cjs').read_text()
# Keep selectable strategic objects without adding active objectives to
# the spatial priority inputs. The frozen controls retain their original seed.
journey = replace(journey, "'Goal '||i,'Offline study','active'",
                  "'Goal '||i,'Offline study','completed'")
journey = replace(journey, 'const {read,owner,runtime,config,policy}=z;', '''
 const {read,owner,runtime,config,policy}=z;
 const witness=await require('./witness.cjs')(z);
 witness.log({kind:'begin'});''')
journey = replace(journey, ' const before=await fingerprint()', '''
 await witness.cold();
 const before=await fingerprint()''')
journey = replace(journey, " config.NODE_OPTIONS='--require='+__dirname+'/trace.cjs'",
                  " config.NODE_OPTIONS='--require='+__dirname+'/trace.cjs --require='+__dirname+'/queries.cjs';\n Object.assign(config,witness.env)")
journey = replace(journey,
    "const restart=async()=>{if(app)await stop();app=await start(config);log({started:true});return 'http://127.0.0.1:'+app.port}",
    """const restart=async()=>{if(app)await stop();app=await start(config);
    await witness.health(app);log({started:true});return 'http://127.0.0.1:'+app.port}""")
journey = replace(journey, "  await require('./browser.cjs')({dir,page,log,restart,records,checkpoint,password:config.SESSION_SECRET})",
    """  witness.observe(page);
  const driver=witness.driver==='original'?
   require('./browser.cjs'):require(root+'/test/helpers/commandDeckHydration006w.cjs');
  await driver({dir,page,log:entry=>{ log(entry); witness.log({kind:'driver',entry}); },
    restart,records,checkpoint,password:config.SESSION_SECRET});
  await witness.capture('browser-complete');""")
# A separate positive candidate evaluates the footprint with its own exact
# attribution validator. Retain the browser driver's own checks and emit
# every historical diagnostic without reclassifying the frozen controls.
start = journey.index("  if(changed.some(")
end = journey.index('\n assert.deepEqual(faults,[])', start)
journey = journey[:start] + '''
  const events=fs.readFileSync(dir+'events.jsonl','utf8').trim().split('\\n').map(JSON.parse);
  for(const e of events)if(e.failed||e.restartMissing||e.initialMissing)faults.push(e.failed||'missing canvas')
  log({faults});
  await witness.finish();
 }''' + journey[end:]
(dst / 'journey.cjs').write_text(journey)
for name in ('witness.cjs', 'queries.cjs'):
    shutil.copyfile(helper / name, dst / name)
