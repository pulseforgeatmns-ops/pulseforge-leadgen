"""Validate the separate company traversal evidence across two fresh databases."""
from collections import Counter
import json
from pathlib import Path
import sys

sys.dont_write_bytecode = True
out = Path(sys.argv[1])
sys.path.insert(0, str(out/'adapter'))
from validate import content, footprint, load, need, priorities, tag, writes_for  # noqa: E402


def tables(frame):
    return {row['name']: row for row in frame['state']['tables']}


runs = set()
for round in ('one', 'two'):
    label = 'traversal-' + round
    root = out/('visit-' + round)
    need((out/(label+'.rc')).read_text().strip() == '0', label+' failed')
    need('# pass 11' in (root/'summary').read_text().splitlines(), 'incomplete fixture')
    need((root/'drain').read_text().startswith('Drained '), 'missing teardown evidence')
    rows, events = map(load, (root/'witness.jsonl', root/'queries.jsonl'))
    runs.add(tag(rows+events, label, 'original')[2])
    frames = [x for x in rows if x['kind'] == 'snapshot']
    initial = tables(frames[0])
    need(len(initial) == 181, 'incomplete table inventory')
    need(frames[0]['state'] == frames[1]['state'] == frames[2]['state'],
         'cold projection or startup changed data')
    for frame in frames:
        need(set(tables(frame)) == set(initial), 'table inventory drift')
        need(frame['state']['sequences'] == frames[0]['state']['sequences'], 'sequence drift')
    before = [x for x in frames if x['stage'] == 'before-traversal']
    after = [x for x in frames if x['stage'] == 'after-traversal']
    need(len(before) == len(after) == 6, 'missing traversal checkpoints')
    for first, last in zip(before, after):
        need(first['state'] == last['state'], 'traversal changed persisted data or row versions')
        need(first['sqlCount'] == last['sqlCount'], 'traversal made an application request or SQL operation')
    checks = {x['stage']: x for x in frames}
    fault_before = tables(checks['before-fixture-faults'])
    fault_after = tables(checks['after-fixture-faults'])
    need([name for name in fault_before if fault_before[name] != fault_after[name]
          and name != 'session'] == ['prospects'], 'unexpected fixture-fault delta')
    need(fault_before['prospects']['digest'] == fault_after['prospects']['digest'],
         'fixture fault did not restore prospect data')
    final = frames[-1]['state']
    need(frames[-2]['state'] == final and frames[-1]['sqlCount'] == len(events), 'incomplete final trace')
    may_change = {'session', 'users', 'command_deck_domain_priority', 'discovery_profiles', 'prospects'}
    need(all(row == initial[name] for name,row in tables(frames[-1]).items() if name not in may_change),
         'unattributed table or physical row change')
    need(initial['prospects']['digest'] == tables(frames[-1])['prospects']['digest'],
         'prospect data changed')
    need([(u['id'], u['other']) for u in final['users']] ==
         [(u['id'], u['other']) for u in frames[0]['state']['users']], 'non-login user change')
    for name in ('acquisition_outbound_items', 'acquisition_outbound_events'):
        need(tables(frames[-1])[name]['n'] == 0, 'outbound created')
    statements = [x for x in events if x['kind'] == 'sql']
    footprint(statements)
    need(not any(x['rows'] and x['relation'] not in {'session','users','command_deck_domain_priority','discovery_profiles'}
                 for x in writes_for(statements)), 'unattributed runtime write')
    definitions = json.loads((root/'seeds.json').read_text())['definitions']
    content(final['discovery'], definitions, rows[0]['time'], rows[-1]['time'])
    priorities(final['priority'], rows[0]['time'], rows[-1]['time'])
    evidence = load(root/'events.jsonl')
    need(sum(row.get('traversal') == 'complete' for row in evidence) == 1, 'missing completion')
    visits = Counter((row['width'], row['tenant'], row['visited'],row['input'],row['requests'])
                     for row in evidence if 'visited' in row)
    need(visits == Counter((width, tenant, mode, method, 0)
                           for width in (1180,1024,900) for tenant in (1,10)
                           for mode,method in [('explore','pointer'),('focus','Enter'),('spatial','Space')]),
         'missing viewport, tenant, mode or input combination')
    need(Counter(row['stale'] for row in evidence if 'stale' in row) ==
         {'delivered':1,'net::ERR_FAILED':1}, 'stale traces')
    need({row['invalidRelationship']:row['status'] for row in evidence if 'invalidRelationship' in row} ==
         {'missing':403,'foreign':403}, 'relationship refusals')
    need(len(next(row['denied'] for row in evidence if 'denied' in row)) == 10, 'protected denials')
    end = rows[-1]
    need(end['kind'] == 'end' and end['history'] and len(end['rollback']) == 4
         and end['audit'] == {'matched':15, 'human':1, 'exact':1}, 'protected lineage')
    print(label, '18 traversals, 181 tables, unchanged sequence and physical state per traversal')
need(len(runs) == 2, 'rounds share a database')
