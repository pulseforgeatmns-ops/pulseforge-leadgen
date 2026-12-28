"""Separate the expected archived conflict from a candidate test failure."""
from pathlib import Path
import sys

from evidence import need, read_jsonl


def rc(path, expected):
    need(path.read_text().strip() == str(expected), f'unexpected raw exit: {path}')


def main(root):
    red = root/'red/control'
    rc(root/'red.rc',0)
    rc(root/'red/red.rc',1)
    records = read_jsonl(red/'events.jsonl')
    cases = [x for x in records if 'related' in x and 'targets' in x]
    need(len(cases)==1 and cases[0]['targets']==[] and cases[0]['tenant']==10
         and cases[0]['companyId'].startswith('10:company:') and cases[0]['storedName']=='Fiction ten'
         and 'Related record unavailable' in cases[0]['related'], 'missing exact absent-target reproduction')
    need(any(x.get('response')=='/api/v1/command-deck' and x.get('status')==200 for x in records),
         'missing real authenticated red response')
    rc(root/'archived.rc',1)
    for name in ('one','two'):
        label=root/'archived'/f'driver-{name}'
        rc(label/'original.rc',1)
        rc(label/'supplemental.rc',0)
        rows=read_jsonl(label/'original/events.jsonl')
        failures=[x for x in rows if 'failed' in x]
        need([x['failed'] for x in failures] == [f'keyboard {w}' for w in (1180,1024,900)]
             + ['switch','response hold'], 'additional or missing named archived error')
        need(all('Related record unavailable' in x['why'] for x in failures[:3]), 'wrong unavailable-text failure')
        need('CdpElementHandle' in failures[3]['why'] and "'1' !== '10'" in failures[4]['why'],
             'wrong link-existence or consequential tenant-hold failure')
        need([x['faults'] for x in rows if 'faults' in x] == [[x['failed'] for x in failures]], 'unaccounted original fault')
        need('# pass 10' in (label/'original/summary').read_text().splitlines(), 'incomplete original fixture')
        print(name, 'archived named fixture 10/11 with known navigation assertion conflict and its tenant-hold consequence')
    rc(root/'acceptance.rc',0)
    rc(root/'acceptance/legacy-pair.rc',0)
    rc(root/'acceptance/traversal-pair.rc',0)
    for name in ('one','two'):
        round_ = root/'acceptance'/f'driver-{name}'
        fixture_diff=(round_/'original-fixture.diff').read_text()
        expected_additions=[
            ' const unavailable = await owner.query(`',
            "   UPDATE companies c SET name=' '",
            "    WHERE c.name IN ('Fiction one','Fiction ten')",
            '      AND EXISTS (SELECT 1 FROM prospects p',
            '        WHERE p.company_id=c.id AND p.client_id=c.client_id',
            "          AND p.first_name='Person' AND p.last_name=c.client_id::text)`);",
            ' assert.equal(unavailable.rowCount,2);',
        ]
        need([x[1:] for x in fixture_diff.splitlines() if x.startswith('+') and not x.startswith('+++')]
             == expected_additions and not any(x.startswith('-') and not x.startswith('---')
                                                for x in fixture_diff.splitlines()), 'unnamed fixture changed more than names')
        for driver in ('original','supplemental'):
            rc(round_/(driver+'.rc'),0)
            need('# pass 11' in (round_/driver/'summary').read_text().splitlines(), 'incomplete unchanged driver')
    print('G reproduction confirmed, original unavailable company case retained, 36/36 traversal')


if __name__=='__main__':
    main(Path(sys.argv[1]))
