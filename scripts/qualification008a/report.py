"""Compare results externally. Keep query logs, screenshots and session data private."""
import collections
import json
from pathlib import Path
import re
import sys

root = Path(sys.argv[1])
reference = json.loads(Path(__file__).with_name('evidence').joinpath('inventory.json').read_text())
results = {}
activity = {}


def require(test, message):
    if not test:
        raise ValueError(str(message))


def check_tap(path, count, reference_path=None):
    log = path.read_text()
    for tag, value in [('tests', count), ('pass', count), ('skipped', 0), ('cancelled', 0), ('fail', 0), ('todo', 0)]:
        require(re.findall(r'^# ' + tag + r' (\d+)$', log, re.M) == [str(value)], (path, tag))
    stack = []
    names = collections.Counter()
    for match in re.finditer(r'^( *)# Subtest: (.+)$', log, re.M):
        level = len(match[1]) // 4
        require(level <= len(stack), path)
        stack = stack[:level] + [match[2]]
        names[' > '.join(stack)] += 1
    require(sum(names.values()) >= count, path)
    if reference_path:
        require(names == reference[reference_path], (path, 'hierarchical inventory differs'))
    results[str(path.relative_to(root))] = dict(passed=count, paths=names)


def audit(path):
    folder = path.parent
    counts = collections.Counter()
    writes = collections.Counter()
    statements = 0
    for line in path.read_text().splitlines():
        row = json.loads(line)
        require(not row.get('ddl'), (path, 'runtime DDL'))
        statements += int('digest' in row)
        if row.get('sqlstate'):
            key = [row['route'], row['sqlstate'], ','.join(row['tables']), row.get('object') or '-']
            counts[' | '.join(key)] += 1
        if row.get('command') in ('INSERT', 'UPDATE', 'DELETE', 'MERGE', 'COPY'):
            key = [row['route'], row['command'], ','.join(row['targets'])]
            writes[' | '.join(key)] += row.get('affected') or 0
    require(statements > 0, path)
    cleanup = json.loads((folder / 'cleanup.json').read_text())
    if 'postgresActive' in cleanup:
        require(cleanup['appStopped'] and not cleanup['postgresActive'] and
                cleanup['runtimePoolClosed'] and cleanup['ownerPoolClosed'], path)
    else:
        require(cleanup['ownerClosed'] and cleanup['runtimeClosed'] and cleanup['clusterRemoved']
                and cleanup['lockReleased'] and not cleanup['postmasterActive'] and not cleanup['errors'], path)
    checks = folder / 'checks.json'
    n = 0
    if checks.exists():
        for check in json.loads(checks.read_text()):
            require(check['check']['transports'] == 0 and len(check['denials']) == 10 and
                    set(check['denials'].values()) == {'42501'}, checks)
            n += 10
    activity[str(folder.relative_to(root))] = dict(statements=statements, errors=counts,
        affectedRows=writes, checkedDenials=n, cleanup=cleanup)


for label, size in [('external/affected.log', 226), ('tenants.log', 35), ('knowledge.log', 2),
                    ('acceptance.log', 8), ('external/control/restricted.tap', 4),
                    ('external/w1440.log', 1), ('external/w900.log', 1),
                    ('operator.log', 15), ('related.log', 27)]:
    check_tap(root / ('unit' if label in ('operator.log', 'related.log') else 'restricted') / label, size, label)
for lane, size in [('sources', 12), ('desktop', 6), ('tablet', 6)]:
    check_tap(root / 'briefing' / (lane + '.log'), size)
    lane_path = root / 'briefing' / lane
    comp = json.loads((lane_path / 'comparison.json').read_text())
    require(not comp['delta'] and comp['seq'] == comp['after'], lane)
    require((root / 'briefing' / (lane + '.exit')).read_text().strip() == '0', lane)
expanded = root / 'context'
require(json.loads((expanded / 'independent.json').read_text())['databases'] == 10, 'expanded database count')
for lane, result in json.loads((expanded / 'exits.json').read_text()).items():
    require(result['exit'] == 0, lane)
    check_tap(expanded / lane / 'tap.log', 1)
for suite in ['context', 'briefing', 'restricted']:
    for path in sorted((root / suite).rglob('runtime-queries.jsonl')):
        audit(path)
identity = (root / 'briefing' / 'before').read_text().strip()
target = json.loads((expanded / 'inputs.json').read_text())['target']
require(identity == target['commit'] + ' ' + target['tree'], 'different context target')
require(identity == (root / 'restricted' / 'launcher').read_text().strip(), 'different restricted target')
require(identity == (root / 'unit' / 'pin').read_text().strip(), 'different operator target')
(root / 'summary.json').write_text(json.dumps(dict(identity=identity, results=results, activity=activity),
                                              ensure_ascii=False, indent=2, sort_keys=True) + '\n')
print(identity, 'PASS', {name: run['passed'] for name, run in results.items()})
