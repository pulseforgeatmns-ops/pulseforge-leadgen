#!/usr/bin/env python3
"""Check the saved complete runner results without rerunning any test."""
import collections
import json
from pathlib import Path
import re
import sys

root = Path(sys.argv[1])
expected = {'living': 140, 'affected': 32, 'restricted': 4}
summary = {}
for lane, count in expected.items():
    tap = root / f'{lane}.tap'
    if not tap.exists():
        continue
    if (root / f'{lane}.exit').read_text().strip() != '0':
        raise ValueError(f'{lane}: nonzero original exit')
    text = tap.read_text()
    def total(key):
        values = re.findall(rf'^# {key} (\d+)\s*$', text, re.MULTILINE)
        if len(values) != 1:
            raise ValueError(f'{lane}: missing or repeated {key}')
        return int(values[0])
    totals = {key: total(key) for key in ['tests', 'pass', 'fail', 'skipped', 'cancelled', 'todo']}
    if totals != {'tests': count, 'pass': count, 'fail': 0, 'skipped': 0, 'cancelled': 0, 'todo': 0}:
        raise ValueError(f'{lane}: unexpected totals {totals}')
    if re.search(r'^\s*not ok\b|^Bail out!', text, re.MULTILINE):
        raise ValueError(f'{lane}: failure or bailout in TAP')
    stack = []
    names = collections.Counter()
    for line in text.splitlines():
        match = re.match(r'^( *)# Subtest: (.+)$', line)
        if not match:
            continue
        depth = len(match[1]) // 4
        stack = stack[:depth] + [match[2]]
        names[' > '.join(stack)] += 1
    (root / f'{lane}.names.json').write_text(json.dumps(dict(sorted(names.items())), indent=2) + '\n')
    summary[lane] = totals
if not summary:
    raise ValueError('No complete lanes')
if 'restricted' in summary:
    identity = json.loads((root / 'restricted-identity.json').read_text())
    result = json.loads((root / 'restricted-result.json').read_text())
    cleanup = json.loads((root / 'cleanup.json').read_text())
    if identity['identity'] != {'role': 'pulseforge_runtime', 'login': 'pulseforge_runtime', 'can_create': False}:
        raise ValueError('Unexpected runtime identity')
    if len(identity['protectedTables']) != 10 or result['protectedDenialsBefore'] != 10 or result['protectedDenialsAfter'] != 10:
        raise ValueError('Incomplete protected denials')
    queries = [json.loads(line) for line in (root / 'runtime-queries.jsonl').read_text().splitlines()]
    if not queries or any(row['ddl'] for row in queries) or result['runtimeDdl'] != 0 or result['statements'] != len(queries):
        raise ValueError('Runtime SQL observation incomplete or contains DDL')
    if cleanup != {'appStopped': True, 'runtimePoolClosed': True, 'ownerPoolClosed': True, 'postgresActive': False}:
        raise ValueError('Cleanup incomplete')
    summary['restrictedDetails'] = result
summary['verdict'] = 'scoped qualification GO'
print(json.dumps(summary, indent=2))
