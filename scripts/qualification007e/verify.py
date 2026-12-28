"""Validate recorded statuses, phase boundaries and TAP inventories."""
from collections import Counter
import json
from pathlib import Path
import re
import sys

mode, output = sys.argv[1:]
out = Path(output)
phases = [
    'ensureClientArchitecture', 'ensureEmmettAutosendSchema', 'enforceMiraClientState',
    'ensureAoFieldSchema', 'ensureAoProspectRoutingSchema', 'ensureAoCrmSchema',
]


def status(label, expected):
    assert int((out / f'{label}.rc').read_text()) == expected, label


def events(label):
    return [json.loads(line) for line in (out / f'{label}.jsonl').read_text().splitlines()]


def failure(label, phase_index, sqlstate, sql_matches, http_status=503):
    status(label, int(http_status != 200))
    trace = events(label)
    observed = [(row['phase'], row['outcome']) for row in trace if 'phase' in row]
    expected = [(phase, 'succeeded') for phase in phases[:phase_index]]
    assert observed == [*expected, (phases[phase_index], 'failed')], (label, observed)
    assert [row['startup'] for row in trace if 'startup' in row] == [False], label
    statement = next(row for row in trace if 'failedStatement' in row)
    assert statement['sqlstate'] == sqlstate and sql_matches in statement['failedStatement'], label
    checks = [(row['status'], row['body']) for row in trace if 'status' in row]
    if http_status == 503:
        assert len(checks) > 1 and set(checks) == {(503, 'startup unavailable')}, label
        assert not any(row.get('healthQuery') for row in trace), label
    else:
        assert checks == [(200, 'ok')], label
    print(label, sqlstate, len(checks), 'HTTP probes')


def success(label):
    status(label, 0)
    trace = events(label)
    assert [(row['phase'], row['outcome']) for row in trace if 'phase' in row] == [
        (phase, 'succeeded') for phase in [*phases, 'complete']
    ], label
    assert [row['startup'] for row in trace if 'startup' in row] == [True], label
    assert [row['enabledAgentsType'] for row in trace if 'enabledAgentsType' in row] == ['text[]']
    assert [(row['status'], row['body']) for row in trace if 'status' in row][-1] == (200, 'ok')
    assert sum(bool(row.get('healthQuery')) for row in trace) == 1


def tap(label, n):
    status(label, 0)
    body = (out / f'{label}.tap').read_text()
    for stat, count in [('tests', n), ('pass', n), ('fail', 0), ('skipped', 0), ('cancelled', 0)]:
        assert re.search(rf'^# {stat} {count}$', body, re.M), (label, stat)
    return Counter(re.findall(r'^( *)# Subtest: (.*)$', body, re.M))


if mode == 'fixture':
    for name in ['original-c', 'original-d', 'negative-jsonb']:
        failure(name, 0, '42883', 'CARDINALITY(enabled_agents)', 200 if name == 'original-c' else 503)
        assert events(name)[0]['enabledAgentsType'] == 'jsonb'
    failure('negative-sequence', 0, '23502', 'INSERT INTO clients')
    failure('negative-roster', 3, '42703', 'idx_prospects_ao_review_bucket')
    for name in ['corrected-d', 'corrected-e', 'negative-scoped-tables']:
        success(name)
    missing = [(row['table'], row['sqlstate']) for row in events('negative-scoped-tables') if 'table' in row]
    assert missing == [(table, '42P01') for table in
                       ['agent_actions', 'pending_comments', 'post_analytics', 'activity_log']]
elif mode == 'regression':
    tap('standalone', 1)
    assert tap('living-first', 140) == tap('living-second', 140)
elif mode == 'staged':
    for name in ['boot', 'stages', 'verifier', 'browser', 'process']:
        status(name, 0)
    status('replay', 1)
    for name in ['original', 'combined']:
        assert (out / 'replay' / f'replay-{name}.rc').read_text().strip() == '1'
        summary = (out / 'replay' / f'replay-{name}' / 'summary').read_text().splitlines()
        assert '# pass 10' in summary and '# fail 1' in summary
else:
    raise ValueError(mode)
