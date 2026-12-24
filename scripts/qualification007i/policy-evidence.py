"""Validate G's individual policy children and compare full TAP identities."""
from collections import Counter
import json
from pathlib import Path
import re
import sys

import yaml

from evidence import G, H, R17, frozen, need

STAGES = {
    'global': (11,), 'signal-v1': (329,3), 'paige-social': (244,),
    'anchor-outbound': (62,968,301), 'decision-shadow': (115,1),
    'revenue-postgres': (22,1,33,1,27,72), 'max': (3250,87,40,587,5,33),
    'studio-substral': (46,),
}
ANCHOR_ADDITIONS = {
    ('promotion schema lifecycle on disposable native PostgreSQL',
     'legacy caller owns both the schema and company transaction'),
    ('Scout fixed queue recovery under the production restrictions',
     'terminal failure and final evidence revocation roll back only the promotion transaction'),
    ('006U restores three byte ranges only under the full synthetic capture digest',),
    ('006U verifies every capture identity field before decoding the body',),
    ('006U ordinary offline review requires exact bytes even at the three offsets',),
}
TODO = ('Max semantic generalization evaluation',
        'acceptance target: every graded turn passes all applicable dimensions (P0 semantic generalization repair — '
        'see docs/P0-MAX-SEMANTIC-GENERALIZATION-AUDIT.md) # TODO')
SUMMARY = re.compile(r'^# (tests|suites|pass|fail|cancelled|skipped|todo|duration_ms) ([0-9]+(?:\.[0-9]+)?)$',re.M)


def commands(target):
    jobs = yaml.safe_load((target/'.github/workflows/full-regression.yml').read_text())['jobs']
    matrix = jobs['regression-matrix']
    rows = matrix['strategy']['matrix']['include']
    need(len(rows) == len(STAGES) and {r['id'] for r in rows} == STAGES.keys(), 'unexpected workflow inventory')
    tablet = next(step['run'] for step in matrix['steps'] if 'Native Anchor' in step.get('name',''))
    policy = {}
    for row in rows:
        command = row['run'].replace('/usr/bin/google-chrome','/usr/bin/chromium')
        if row['id'] == 'anchor-outbound':
            command = tablet+' && '+command
        policy[row['id']] = command, int(matrix['timeout-minutes'])*60
    amo = jobs['amo-ratchet']
    policy['amo'] = amo['steps'][-1]['run'], int(amo['timeout-minutes'])*60
    need(policy['max'][1] == 1800, 'Max deadline changed')
    return policy


def tap_inventory(text, expected, todo_expected=False):
    groups = re.split(r'^TAP version 13$',text,flags=re.M)[1:]
    need(len(groups) == len(expected), 'missing or duplicate TAP stage')
    inventory = Counter()
    totals = []
    fields = ['tests','suites','pass','fail','cancelled','skipped','todo','duration_ms']
    for index,(group,test_count) in enumerate(zip(groups,expected)):
        results = SUMMARY.findall(group)
        need([field for field,_ in results] == fields, f'stage {index+1} has incomplete or duplicate summary')
        summary = {key:int(value) for key,value in results if key != 'duration_ms'}
        todos = int(todo_expected and index == 0)
        need(summary['tests'] == test_count and summary['pass'] == test_count-todos and summary['todo'] == todos
             and not any(summary[key] for key in ('fail','cancelled','skipped')), f'failed stage {index+1}')
        plan = re.findall(r'^1[.][.](\d+)$',group,re.M)
        top_cases = [int(n) for n in re.findall(r'^(?:not ok|ok) (\d+) - ',group,re.M)]
        need(len(plan) == 1 and top_cases == list(range(1,int(plan[0])+1)), 'incomplete TAP plan')
        end = list(SUMMARY.finditer(group))[-1].end()
        trailers = [line for line in group[end:].splitlines() if line.strip()]
        need(not trailers or (index+1 < len(groups)
             and all(line.startswith(('npm warn ', '> ')) for line in trailers)), 'trailing TAP output')
        parents = {}
        for line in group.splitlines():
            match = re.fullmatch(r'( *)# Subtest: (.+)',line)
            if match:
                depth = len(match[1])
                parents = {k:v for k,v in parents.items() if k < depth}
                parents[depth] = match[2]
            match = re.fullmatch(r'( *)(not ok|ok) \d+ - (.+)',line)
            if match:
                name = tuple(v for k,v in parents.items() if k < len(match[1]))+(match[3],)
                todo = ' # TODO' in match[3]
                need(' # SKIP' not in match[3] and (match[2]=='ok' or todo) and (not todo or name == TODO),
                     f'nonpassing TAP result: {name}')
                inventory[index,name]+=1
        totals.append(summary)
    need(sum(n for (_,name),n in inventory.items() if name[-1].endswith(' # TODO')) == int(todo_expected),
         'missing or duplicate established TODO')
    return inventory,totals


def max_crashes(text):
    def collect(output):
        return [json.loads(line) for line in re.findall(r'^# R1K_SUMMARY (\{.+\})$',output,re.M)]
    observed = collect(text)
    need(len(observed) == len({(x['scenario'],x['mode']) for x in observed}) == 24, 'incomplete Max crash sets')
    need(sum(x['boundaries'] for x in observed) == 1370, 'Max interruption inventory changed')
    reference = json.loads(Path(__file__).with_name('max-crashes.json').read_text())
    need(observed == reference, 'Max crash statement counts or boundaries changed')
    need(re.search(r'^ok \d+ - K-fence a SIGKILLed owner is fenced out after its lease expires and the task is reclaimed$',text,re.M), 'missing Max fencing evidence')


def receipts(directory, log, launch_rc, started, expected):
    need(launch_rc.read_text().strip() == '0', 'policy launcher failed')
    start = started.stat().st_mtime_ns
    ends = log.stat().st_mtime_ns
    need(ends >= start and launch_rc.stat().st_mtime_ns >= ends, 'stale launcher evidence')
    entries = {}
    for line in log.read_text().splitlines():
        match = re.fullmatch(r'([a-z0-9-]+) (-?\d+) (\d+(?:[.]\d+)?)',line)
        need(match is not None, 'unrecognized policy timing line')
        lane, code, elapsed = match.groups()
        need(lane not in entries and lane in expected, f'duplicate or unknown lane {lane}')
        need(code == '0' and 0 < float(elapsed) < expected[lane][1], f'failed or timed-out lane {lane}')
        entries[lane] = float(elapsed)
    need(entries.keys() == expected.keys(), 'missing policy result')
    need({p.name for p in directory.iterdir()} ==
         {f'{lane}.{suffix}' for lane in expected for suffix in ('command','tap','rc')}, 'missing or duplicate job artifacts')
    with_times = []
    for lane,(command,_) in expected.items():
        cmd,tap,rc = [directory/f'{lane}.{suffix}' for suffix in ('command','tap','rc')]
        times = [p.stat().st_mtime_ns for p in (cmd,tap,rc)]
        need(start <= times[0] <= times[1] <= times[2] <= ends, f'stale or misordered evidence {lane}')
        need(cmd.read_text() == command+'\n', f'wrong workflow command {lane}')
        need(rc.read_text().strip() == '0', f'failed child {lane} despite launcher exit zero')
        need(tap.stat().st_size > 0, f'empty output {lane}')
        with_times.append((times[0],times[2],lane))
    ordered = sorted(with_times)
    need([item[2] for item in ordered] == list(entries), 'timing order does not match launcher')
    for previous,following in zip(ordered,ordered[1:]):
        need(previous[1] <= following[0], 'policy lanes overlap')
    return entries


def main(target, release, g, root):
    frozen(target,H)
    frozen(release,R17)
    frozen(g,G)
    workflow = Path('.github/workflows/full-regression.yml')
    baseline = Path('test/baselines/amo-known-failures.json')
    for rel in (workflow,baseline):
        need((target/rel).read_bytes() == (g/rel).read_bytes() == (release/rel).read_bytes(), f'policy changed: {rel}')
    expected = commands(target)
    h_dir = root/'policy-h'
    r_dir = root/'policy-r17'
    timings = receipts(h_dir, root/'policy-h.log', root/'policy-h.launcher.rc', root/'start', expected)
    r_expected = {'anchor-outbound':commands(release)['anchor-outbound']}
    r_time = receipts(r_dir, root/'policy-r17.log', root/'policy-r17.launcher.rc', root/'start', r_expected)
    need((h_dir/'amo.tap').read_text().strip().endswith('No failures outside the reviewed baseline.'),
         'incomplete AMO ratchet')
    amo = re.search(r'^files: (\d+); failing: (\d+); baseline: (\d+)$',(h_dir/'amo.tap').read_text(),re.M)
    need(amo is not None and int(amo[1])==60 and int(amo[2])<=int(amo[3])==72, 'bad AMO ratchet inventory')
    print('AMO',amo[0])
    for lane,stages in STAGES.items():
        output=(h_dir/f'{lane}.tap').read_text()
        actual,totals=tap_inventory(output,stages,lane=='max')
        if lane == 'max':
            max_crashes(output)
        if lane == 'anchor-outbound':
            r17,_ = tap_inventory((r_dir/'anchor-outbound.tap').read_text(),(62,963,301))
            additions = Counter({(1,name):1 for name in ANCHOR_ADDITIONS})
            need(actual-r17 == additions and not r17-actual, 'Anchor complete name/multiplicity delta changed')
            for (_,name),count in sorted(additions.items()):
                print('Anchor H-only',count,' / '.join(name))
        print(lane, timings[lane], 's', [x['pass'] for x in totals], 'pass per stage')
    print('R17 Anchor control', r_time['anchor-outbound'], 's')
    print('9/9 complete individual policy jobs')


if __name__ == '__main__':
    main(*map(Path,sys.argv[1:]))
