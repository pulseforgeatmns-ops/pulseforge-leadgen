"""Compare saved, private 007Y evidence. Never connects to an application or DB."""
from collections import Counter
from pathlib import Path
import json
import re
import sys


def check(ok, message):
    if not ok:
        raise ValueError(message)


def load(path):
    return json.loads(path.read_text())


def trace(path):
    return [json.loads(line) for line in (path / 'runtime-queries.jsonl').read_text().splitlines()]


def tap(folder, lane, total, failed=0):
    raw = (folder / (lane + '.log')).read_text()
    check(int((folder / (lane + '.exit')).read_text()) == int(failed > 0), lane + ' exit')
    check(not (folder / (lane + '.residual')).read_text(), lane + ' residual locks')
    for key, count in [('tests', total), ('pass', total - failed), ('fail', failed),
                       ('skipped', 0), ('cancelled', 0), ('todo', 0)]:
        check(re.findall(r'^# ' + key + r' (\d+)$', raw, re.M) == [str(count)], lane + ' ' + key)
    paths, stack = Counter(), []
    for match in re.finditer(r'^( *)# Subtest: (.+)$', raw, re.M):
        depth = len(match[1]) // 4
        check(depth <= len(stack), 'missing TAP parent')
        stack = stack[:depth] + [match[2]]
        paths[' > '.join(stack)] += 1
    return paths


def audit(path):
    items = trace(path)
    cleanup = load(path / 'cleanup.json')
    check(cleanup['clusterRemoved'] and cleanup['lockReleased'] and not cleanup['postmasterActive']
          and cleanup['ownerClosed'] and cleanup['runtimeClosed'] and not cleanup['errors'], 'cleanup')
    check(not any(q.get('ddl') for q in items), 'DDL')
    states, writes = Counter(), Counter()
    for q in items:
        if 'sqlstate' in q:
            states[' | '.join((q['route'], q['sqlstate'], ','.join(q['tables']), q.get('object', '')))] += 1
        if q.get('command') in ('INSERT', 'UPDATE', 'DELETE') and q['affected']:
            key = 'session' if q['targets'] == ['session'] else q['route'] + ' | ' + ','.join(q['targets'])
            writes[key] += q['affected']
    return dict(statements=sum('digest' in i for i in items), errors=states, affected=writes, cleanup=cleanup)


def main(control, red, candidate):
    w, y = control / 'external', candidate / 'external'
    for folder in [control, candidate]:
        check((folder / 'external.exit').read_text().strip() == '0', 'external exit')
        check((folder / 'external/validation.exit').read_text().strip() == '0', 'X validator')
        check((folder / 'launcher').read_bytes() == (folder / 'launcher.after').read_bytes(), 'launcher')
    check((w / 'before').read_text().splitlines()[1].split()[0] ==
          '7ed192125a6c878a4f9fd431b6c53229bf823ee0', 'W control')
    ident = (candidate / 'launcher').read_text().strip()
    check((y / 'before').read_text().splitlines()[1] == ident, 'Y checkout')
    check((red / 'knowledge.before').read_text().strip() == (w / 'before').read_text().splitlines()[1], 'red pin')
    for lane in ['tenants', 'knowledge', 'acceptance']:
        check((candidate / (lane + '.before')).read_text().strip() == ident, 'focused checkout')
    check(tap(w, 'affected', 226) == tap(y, 'affected', 226), 'affected names')
    check(tap(control, 'tenants', 35) == tap(candidate, 'tenants', 35), 'tenant names')
    check(tap(red, 'knowledge', 2, 2) == tap(candidate, 'knowledge', 2), 'reproduction names')
    tap(candidate, 'acceptance', 8)
    before, after = [load(folder / 'knowledge/comparison.json') for folder in [red, candidate]]
    check(before['sql'] == after['sql'] and before['sql']['10'] == 2, 'independent counts')
    check(len(before['errors']) == 7 and all(q['sqlstate'] == '42703' and q['object'] == 'column "client_id"'
          for q in before['errors']), 'W graph SQLSTATE')
    check(all(v == 0 for v in before['reasoning'].values()) and
          all(v == 2 for v in after['reasoning'].values()), 'reasoning mismatch')
    check(before['summaries']['ask']['count'] == 994 and all(v['count'] == 0
          for k, v in before['summaries'].items() if k != 'ask'), 'W responses')
    check(not after['errors'] and all(v['count'] == 2 for v in after['summaries'].values()), 'Y responses')
    results = dict(candidate=ident, wResponses=before['summaries'], yResponses=after['summaries'],
                   visits=load(candidate / 'acceptance/visits.json'), blocked=load(candidate / 'acceptance/blocked.json'),
                   denied=load(candidate / 'acceptance/negative.json'), acceptance=audit(candidate / 'acceptance'))
    for label, base, result in [('graph', red / 'knowledge', candidate / 'knowledge'),
                                ('desktop', w / 'w1440', y / 'w1440'), ('tablet', w / 'w900', y / 'w900')]:
        old, new = audit(base), audit(result)
        expected = {k: v for k, v in old['errors'].items() if 'knowledge_nodes' not in k}
        check(expected == new['errors'], label + ' unexpected SQLSTATE change')
        check({k: v for k, v in old['affected'].items() if k != 'session'} ==
              {k: v for k, v in new['affected'].items() if k != 'session'}, label + ' business write change')
        results[label] = {'W': old, 'Y': new}
    print(json.dumps(results, indent=2))


if __name__ == '__main__':
    main(*map(Path, sys.argv[1:]))
