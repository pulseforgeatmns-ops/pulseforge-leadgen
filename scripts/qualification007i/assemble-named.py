"""Adapt the archived fixture outside Git and check every driver substitution."""
from hashlib import sha256
import json
from pathlib import Path
import shutil
import subprocess
import sys

from evidence import H, TREE, need

archive, adapter, output = map(Path, sys.argv[1:4])
invocation, token, driver = sys.argv[4:]
here = Path(__file__).resolve().parent
subprocess.run(['python3', str(adapter/'assemble.py'), str(archive), str(output),
                str(adapter), driver], check=True)
source_driver = archive/'original-y/browser.cjs'
original_digest = 'ef8403389057daea3c0db5ab4b9d21307a43c853a4c0f3c6f257e6af28269905'
need(sha256(source_driver.read_bytes()).hexdigest() == original_digest, 'archived driver changed')


def replace(text, old, new):
    need(text.count(old) == 1, 'source anchor mismatch: '+old)
    return text.replace(old, new)


judge = output/'journey.cjs'
original_journey = judge.read_text()
if driver == 'original':
    rewritten = source_driver.read_text()
    anchors = (
        ('records,password})', 'records,password,checkCompany})'),
        ("    assert.match(await page.$eval('.lw-detail',e=>e.innerText),/Related record unavailable/i)\n"
         "    assert.equal(await page.$('.lw-related-link'),null)", "    await checkCompany(10, 'keyboard '+width)"),
        ("  assert.equal(await page.$('.lw-related-link'),null)\n  await attempt('compare other'",
         "  await checkCompany(1, 'switch')\n  await attempt('compare other'"),
        ("   assert.equal(await page.$('.lw-related-link'),null)\n"
         "   assert.equal(await page.$('.lw-object[data-object-id^=\"10:\"]'),null)",
         "   await checkCompany(1, 'response hold')\n"
         "   assert.equal(await page.$('.lw-object[data-object-id^=\"10:\"]'),null)"),
    )
    for old,new in anchors:
        rewritten = replace(rewritten, old, new)
    need(rewritten.encode() == (here/'original-named.cjs').read_bytes(), 'versioned driver contains other edits')
    (output/'browser.cjs').write_text(rewritten)
    shutil.copyfile(here/'named-navigation.cjs', output/'named-navigation.cjs')
    driver_file = output/'browser.cjs'
else:
    driver_file = archive/'combined-y/browser.cjs'

binding = {'sha':H,'tree':TREE,'invocation':invocation,'token':token,'driver':driver,'fixture':'F-positively-named',
           'digest':sha256(driver_file.read_bytes()).hexdigest()}
(output/'named-binding.json').write_text(json.dumps(binding,sort_keys=True)+'\n')
patch = "  witness.log({kind:'named-invocation', binding:require('./named-binding.json')});"
if driver == 'original':
    patch += """
  const checkCompany=await require('./named-navigation.cjs')({page,read,witness,binding:require('./named-binding.json')});
"""
    original = 'restart,records,checkpoint,password:config.SESSION_SECRET'
    runner_args = replace(original_journey,original,original+',checkCompany')
else:
    runner_args = original_journey
judge.write_text(replace(runner_args,'  witness.observe(page);','  witness.observe(page);\n'+patch))
runner = output/'run.sh'
extras = 'cp "$here/named-binding.json" .'
if driver == 'original':
    extras += '; cp "$here/named-navigation.cjs" .'
runner.write_text(replace(runner.read_text(), 'witness,queries}.cjs .',
                          'witness,queries}.cjs .; '+extras))
(output/'f-journey.cjs').write_text(original_journey)
